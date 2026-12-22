//! A hub (DESIGN.md, Hub): one address on the internet where nodes that cannot reach each other meet. Each connects
//! out to it; it joins two connections and copies bytes. What they carry is encrypted end to end, so a hub sees who
//! meets whom and how much, and can read or forge nothing.
//!
//! The client half is [`wait`] and [`number`] for a node that wants to be found, and [`ask`] for one that looks for
//! it. The server half is [`serve`]: no identity, no config, nothing on disk.

use crate::source;
use anyhow::{Context, Result, bail};
use sc_proto::sign::{HubKey, hub_verify};
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tracing::debug;

/// The port when an address names none.
pub const PORT: u16 = 7811;
const MAGIC: [u8; 4] = *b"SCH1";
const CONTEXT: &[u8] = b"shared-compute hub v1";
const WAIT: u8 = 1;
const NUMBER: u8 = 2;
const TO_ID: u8 = 3;
const TO_NUMBER: u8 = 4;
const YES: u8 = 0;
const NOBODY: u8 = 1;
const NOT_ALLOWED: u8 = 2;
const NO_ROOM: u8 = 3;
const PING: u8 = 0;
const JOINED: u8 = 1;

/// How often the hub pings a connection that waits, and how long the answer may take.
const PING_EVERY: Duration = Duration::from_secs(25);
const PONG_WAIT: Duration = Duration::from_secs(10);
/// Without a ping for this long a waiting node connects again: one ping and time for a bad line to deliver it.
const SILENCE: Duration = Duration::from_secs(40);
/// How long a waiting node may take to say it is still there when somebody asks for it.
const JOIN_WAIT: Duration = Duration::from_secs(5);
/// How long somebody who asks waits for the node to come back.
const ASK_WAIT: Duration = Duration::from_secs(10);
/// How long after one address of a hub the next one is tried too, and how many are.
const NEXT_ADDRESS: Duration = Duration::from_millis(300);
const MAX_ADDRESSES: u32 = 8;
/// How long a client has to say what it wants, and a hub to answer.
const HELLO_WAIT: Duration = Duration::from_secs(10);
/// A joined pair without a byte one way for this long is closed (links ping every 15 s).
const IDLE: Duration = Duration::from_secs(120);
const MINUTE: Duration = Duration::from_secs(60);
/// Connections in all: below the usual limit of 1024 open files.
const MAX_OPEN: usize = 900;
/// Connections of one source: a whole venue may share one address.
const MAX_PER_SOURCE: u32 = 256;
/// Requests to be joined with somebody, per source and minute.
const ASKS_PER_MINUTE: u32 = 120;
/// Waiting connections per id, and pairs joined with it.
const MAX_WAITING: usize = 4;
const MAX_PAIRS: u32 = 64;
/// Lowest invite number: a node's own local ones are below 100.
const FIRST_NUMBER: u16 = 1000;

type Id = [u8; 32];

/// `HOST:PORT` of a hub in one spelling: lower case, with [`PORT`] when `s` names none. IPv6 goes in brackets.
pub fn address(s: &str) -> Result<String> {
	let s = s.trim().to_ascii_lowercase();
	let (host, port) = match s.rsplit_once(':') {
		Some((h, p)) if !h.contains(':') || h.ends_with(']') => (h, p.parse().ok().filter(|p| *p != 0)),
		Some(_) if !s.ends_with(']') => (s.as_str(), None),
		_ => (s.as_str(), Some(PORT)),
	};
	let v6 = |h: &str| {
		h.strip_prefix('[')
			.and_then(|h| h.strip_suffix(']'))
			.is_some_and(|h| h.parse::<std::net::Ipv6Addr>().is_ok())
	};
	let name =
		// Shorter than DNS allows: a card that names it must fit into one message of a join.
		|h: &str| !h.is_empty() && h.len() <= 200 && h.bytes().all(|b| b.is_ascii_alphanumeric() || b"-.".contains(&b));
	match port {
		Some(port) if v6(host) || name(host) => Ok(format!("{host}:{port}")),
		_ => bail!("{s:?} is not a hub like hub.example.org or 203.0.113.7:7811"),
	}
}

/// A node at a hub: `HOST:PORT/ID`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubAddr {
	/// `HOST:PORT` as [`address`] spells it.
	pub at: String,
	/// Its id there.
	pub id: Id,
}

impl std::fmt::Display for HubAddr {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{}/{}", self.at, hex::encode(self.id))
	}
}

impl std::str::FromStr for HubAddr {
	type Err = anyhow::Error;

	fn from_str(s: &str) -> Result<Self> {
		let (at, id) = s.split_once('/').context("a node at a hub is HOST:PORT/ID")?;
		Ok(Self {
			at: address(at)?,
			id: parse_id(id)?,
		})
	}
}

/// An id in hex.
pub fn parse_id(s: &str) -> Result<Id> {
	let id = hex::decode(s.trim()).ok().and_then(|v| v.try_into().ok());
	id.with_context(|| format!("{s:?} is not a hub id (64 hex digits)"))
}

/// Why a hub did not do what was asked.
#[derive(Debug, thiserror::Error)]
pub enum HubError {
	/// No answer, or the connection broke.
	#[error("no answer from the hub {0}: {1}")]
	Unreachable(String, String),
	/// Nobody waits under that id or number.
	#[error("nobody there at the hub {0}")]
	Nobody(String),
	/// The hub's owner lets only some ids wait.
	#[error("the hub {0} does not let this node wait there: its owner must start it with `--allow {1}`")]
	NotAllowed(String, String),
	/// The hub is full, or the number wanted is taken.
	#[error("the hub {0} has no room, or the invite's number is taken there")]
	NoRoom(String),
}

/// Whom to be joined with.
#[derive(Clone, Copy, Debug)]
pub enum To {
	/// The node that waits under this id.
	Id(Id),
	/// The node that holds this invite number.
	Number(u16),
}

fn gone(at: &str) -> impl Fn(std::io::Error) -> HubError {
	move |e| HubError::Unreachable(at.into(), e.to_string())
}

async fn in_time<T>(at: &str, wait: Duration, f: impl Future<Output = Result<T, HubError>>) -> Result<T, HubError> {
	timeout(wait, f)
		.await
		.unwrap_or_else(|_| Err(HubError::Unreachable(at.into(), "timed out".into())))
}

/// Connect to the address of `at` that answers first. A name often has an IPv6 address too, on a network that drops
/// IPv6 without a word: the next address does not wait for it.
async fn connect(at: &str) -> std::io::Result<TcpStream> {
	let mut tries = JoinSet::new();
	for (i, a) in (0..MAX_ADDRESSES).zip(tokio::net::lookup_host(at).await?) {
		tries.spawn(async move {
			sleep(NEXT_ADDRESS * i).await;
			TcpStream::connect(a).await
		});
	}
	let mut why = std::io::Error::new(std::io::ErrorKind::NotFound, "no address");
	while let Some(done) = tries.join_next().await {
		match done {
			Ok(Ok(s)) => return Ok(s),
			Ok(Err(e)) => why = e,
			Err(_) => {}
		}
	}
	Err(why)
}

/// Connect and say what this side wants.
async fn open(at: &str, op: u8, what: &[u8]) -> Result<TcpStream, HubError> {
	let mut s = connect(at).await.map_err(gone(at))?;
	let _ = s.set_nodelay(true);
	s.write_all(&[&MAGIC[..], &[op], what].concat())
		.await
		.map_err(gone(at))?;
	Ok(s)
}

async fn verdict(at: &str, s: &mut TcpStream, id: &str) -> Result<(), HubError> {
	match s.read_u8().await.map_err(gone(at))? {
		YES => Ok(()),
		NOBODY => Err(HubError::Nobody(at.into())),
		NOT_ALLOWED => Err(HubError::NotAllowed(at.into(), id.into())),
		NO_ROOM => Err(HubError::NoRoom(at.into())),
		_ => Err(HubError::Unreachable(at.into(), "it is no hub, or a newer one".into())),
	}
}

fn signed(op: u8, wanted: u16, nonce: &[u8; 32]) -> Vec<u8> {
	[CONTEXT, &[op], &wanted.to_be_bytes(), nonce].concat()
}

/// Ask for something in the name of `key`'s id, proving it.
async fn prove(at: &str, key: &HubKey, op: u8, wanted: u16) -> Result<TcpStream, HubError> {
	let id = key.id();
	let what = if op == NUMBER {
		[&id[..], &wanted.to_be_bytes()].concat()
	} else {
		id.to_vec()
	};
	let mut s = open(at, op, &what).await?;
	let mut nonce = [0; 32];
	s.read_exact(&mut nonce).await.map_err(gone(at))?;
	let sig = key.sign(&signed(op, wanted, &nonce));
	s.write_all(&sig).await.map_err(gone(at))?;
	verdict(at, &mut s, &hex::encode(id)).await?;
	Ok(s)
}

/// Be joined with `to` at the hub `at`. The stream is then the one of a direct connection.
pub async fn ask(at: &str, to: To) -> Result<TcpStream, HubError> {
	in_time(at, HELLO_WAIT + ASK_WAIT, async {
		let mut s = match to {
			To::Id(id) => open(at, TO_ID, &id).await?,
			To::Number(n) => open(at, TO_NUMBER, &n.to_be_bytes()).await?,
		};
		verdict(at, &mut s, "").await?;
		Ok(s)
	})
	.await
}

/// A connection the hub keeps for this node.
pub struct Held {
	at: String,
	s: TcpStream,
}

impl Held {
	/// Answer the hub's pings until it joins this connection with somebody, and return it then.
	pub async fn joined(mut self) -> Result<TcpStream, HubError> {
		loop {
			// No ping came: the connection is dead, whatever this side's system thinks.
			let b = in_time(&self.at, SILENCE, async {
				self.s.read_u8().await.map_err(gone(&self.at))
			})
			.await?;
			self.s.write_u8(b).await.map_err(gone(&self.at))?;
			if b == JOINED {
				return Ok(self.s);
			}
		}
	}
}

/// Wait at the hub `at` under `key`'s id for whoever asks for it.
pub async fn wait(at: &str, key: &HubKey) -> Result<Held, HubError> {
	let s = in_time(at, HELLO_WAIT, prove(at, key, WAIT, 0)).await?;
	Ok(Held { at: at.into(), s })
}

/// Hold an invite number for `key`'s id at the hub `at`: `wanted`, or any for 0. It lasts as long as the connection.
pub async fn number(at: &str, key: &HubKey, wanted: u16) -> Result<(u16, Held), HubError> {
	in_time(at, HELLO_WAIT, async {
		let mut s = prove(at, key, NUMBER, wanted).await?;
		let n = s.read_u16().await.map_err(gone(at))?;
		Ok((n, Held { at: at.into(), s }))
	})
	.await
}

/// A waiting connection as those who ask see it: it hands itself over on request.
type Waiting = mpsc::Sender<oneshot::Sender<TcpStream>>;

/// Bytes a second that several streams share.
struct Rate {
	per_s: f64,
	next: Mutex<Instant>,
}

impl Rate {
	fn new(mbit: f64) -> Self {
		Self {
			per_s: mbit * 125_000.0,
			next: Mutex::new(Instant::now()),
		}
	}

	/// Wait until `n` more bytes fit.
	async fn take(&self, n: usize) {
		let at = {
			let mut next = lock(&self.next);
			let at = (*next).max(Instant::now());
			*next = at + Duration::from_secs_f64(n as f64 / self.per_s);
			at
		};
		sleep_until(at).await;
	}
}

#[derive(Default)]
struct Source {
	open: u32,
	asks: Option<(Instant, u32)>,
}

struct Pairs {
	open: u32,
	rate: Arc<Rate>,
}

struct Hub {
	allow: Vec<Id>,
	mbit: f64,
	rate: Rate,
	next: AtomicU64,
	waiting: Mutex<HashMap<Id, Vec<(u64, Waiting)>>>,
	/// Who holds each invite number, and on which connection.
	numbers: Mutex<HashMap<u16, (Id, u64)>>,
	sources: Mutex<HashMap<IpAddr, Source>>,
	pairs: Mutex<HashMap<Id, Pairs>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
	m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Runs when dropped: what a connection held is given back however it ends.
struct After<F: FnMut()>(F);

impl<F: FnMut()> Drop for After<F> {
	fn drop(&mut self) {
		(self.0)();
	}
}

/// Run a hub on `listeners` until the process ends. Only the ids in `allow` may wait there, or anyone when it is
/// empty. All pairs together carry `mbit` Mbit/s, both ways added.
pub async fn serve(listeners: Vec<TcpListener>, allow: Vec<Id>, mbit: u32) {
	let mbit = f64::from(mbit.max(1));
	let hub = Arc::new(Hub {
		allow,
		mbit,
		rate: Rate::new(mbit),
		next: AtomicU64::new(0),
		waiting: Mutex::default(),
		numbers: Mutex::default(),
		sources: Mutex::default(),
		pairs: Mutex::default(),
	});
	let mut all = JoinSet::new();
	for l in listeners {
		all.spawn(accept(hub.clone(), l));
	}
	all.join_all().await;
}

async fn accept(hub: Arc<Hub>, l: TcpListener) {
	loop {
		let (s, from) = match l.accept().await {
			Ok(x) => x,
			Err(e) => {
				debug!("accepting a connection: {e}");
				sleep(Duration::from_millis(200)).await;
				continue;
			}
		};
		let from = source(from.ip());
		{
			let mut all = lock(&hub.sources);
			let open: usize = all.values().map(|s| s.open as usize).sum();
			let one = all.entry(from).or_default();
			if open >= MAX_OPEN || one.open >= MAX_PER_SOURCE {
				continue;
			}
			one.open += 1;
		}
		let _ = s.set_nodelay(true);
		let hub = hub.clone();
		tokio::spawn(async move {
			let _open = After(|| hub.left(from));
			if let Err(e) = hub.client(s, from).await {
				debug!("a connection ended: {e:#}");
			}
		});
	}
}

impl Hub {
	fn left(&self, from: IpAddr) {
		let mut all = lock(&self.sources);
		if let Entry::Occupied(mut s) = all.entry(from) {
			s.get_mut().open -= 1;
			// Its count of requests stays for its minute.
			let quiet = s.get().asks.is_none_or(|(t, _)| t.elapsed() >= MINUTE);
			if s.get().open == 0 && quiet {
				s.remove();
			}
		}
		if all.len() > 4096 {
			all.retain(|_, s| s.open > 0 || s.asks.is_some_and(|(t, _)| t.elapsed() < MINUTE));
		}
	}

	/// Count a request to be joined; false when `from` used up its minute.
	fn may_ask(&self, from: IpAddr) -> bool {
		let mut all = lock(&self.sources);
		let asks = &mut all.entry(from).or_default().asks;
		let (since, n) = asks
			.filter(|(t, _)| t.elapsed() < MINUTE)
			.unwrap_or((Instant::now(), 0));
		*asks = Some((since, n + 1));
		n < ASKS_PER_MINUTE
	}

	async fn client(&self, mut s: TcpStream, from: IpAddr) -> Result<()> {
		let (op, id, n) = timeout(HELLO_WAIT, async {
			let mut head = [0; 5];
			s.read_exact(&mut head).await?;
			let (mut id, mut n) = ([0; 32], 0);
			let op = head[4];
			if head[..4] != MAGIC || !(WAIT..=TO_NUMBER).contains(&op) {
				bail!("not a hub's client")
			}
			if op != TO_NUMBER {
				s.read_exact(&mut id).await?;
			}
			if op == NUMBER || op == TO_NUMBER {
				n = s.read_u16().await?;
			}
			if op == WAIT || op == NUMBER {
				let mut nonce = [0; 32];
				getrandom::getrandom(&mut nonce).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
				s.write_all(&nonce).await?;
				let mut sig = [0; 64];
				s.read_exact(&mut sig).await?;
				if !hub_verify(&id, &signed(op, n, &nonce), &sig) {
					bail!("a bad signature")
				}
			}
			Ok((op, id, n))
		})
		.await??;
		if op == WAIT || op == NUMBER {
			if !self.allow.is_empty() && !self.allow.contains(&id) {
				s.write_u8(NOT_ALLOWED).await?;
				bail!("an id that is not allowed")
			}
			return if op == WAIT {
				self.keep(s, id).await
			} else {
				self.hold(s, id, n).await
			};
		}
		if !self.may_ask(from) {
			s.write_u8(NO_ROOM).await?;
			bail!("too many requests in a minute")
		}
		self.join(s, if op == TO_ID { To::Id(id) } else { To::Number(n) }).await
	}

	/// Keep a node's connection until somebody asks for it.
	async fn keep(&self, mut s: TcpStream, id: Id) -> Result<()> {
		let (tx, mut asked) = mpsc::channel(1);
		let me = self.next.fetch_add(1, Ordering::Relaxed);
		s.write_u8(YES).await?;
		{
			let mut all = lock(&self.waiting);
			let mine = all.entry(id).or_default();
			// The oldest is the likeliest to be dead: its task ends when its sender drops.
			if mine.len() >= MAX_WAITING {
				mine.remove(0);
			}
			mine.push((me, tx));
		}
		let _waiting = After(|| {
			let mut all = lock(&self.waiting);
			if let Some(mine) = all.get_mut(&id) {
				mine.retain(|(n, _)| *n != me);
				if mine.is_empty() {
					all.remove(&id);
				}
			}
		});
		loop {
			tokio::select! {
				ask = asked.recv() => {
					let Some(to) = ask else { bail!("a newer connection took its place") };
					echo(&mut s, JOINED, JOIN_WAIT).await?;
					let _ = to.send(s);
					return Ok(());
				}
				r = s.read_u8() => bail!("a waiting node closed or spoke: {r:?}"),
				() = sleep(PING_EVERY) => echo(&mut s, PING, PONG_WAIT).await?,
			}
		}
	}

	/// Hold an invite number for a node as long as its connection lasts.
	async fn hold(&self, mut s: TcpStream, id: Id, wanted: u16) -> Result<()> {
		let mut random = [0; 128];
		getrandom::getrandom(&mut random).map_err(|e| anyhow::anyhow!("no randomness: {e}"))?;
		let any = random.chunks(2).map(|b| u16::from_be_bytes([b[0], b[1]]));
		let tries: Vec<u16> = if wanted == 0 { any.collect() } else { vec![wanted] };
		let me = self.next.fetch_add(1, Ordering::Relaxed);
		let got = {
			let mut all = lock(&self.numbers);
			// A node that changed networks takes its number over from its own dead connection.
			let free = |n: &u16| match all.get(n) {
				Some((holder, _)) => wanted != 0 && *holder == id,
				None => true,
			};
			let n = tries.into_iter().find(|n| *n >= FIRST_NUMBER && free(n));
			if let Some(n) = n {
				all.insert(n, (id, me));
			}
			n
		};
		let Some(n) = got else {
			s.write_u8(NO_ROOM).await?;
			bail!("no such number is free")
		};
		let _held = After(|| {
			let mut all = lock(&self.numbers);
			if all.get(&n).is_some_and(|(_, on)| *on == me) {
				all.remove(&n);
			}
		});
		s.write_u8(YES).await?;
		s.write_u16(n).await?;
		loop {
			tokio::select! {
				r = s.read_u8() => bail!("a node that held a number closed or spoke: {r:?}"),
				() = sleep(PING_EVERY) => echo(&mut s, PING, PONG_WAIT).await?,
			}
		}
	}

	/// Join `s` with a connection of `to` that waits, or comes back in time.
	async fn join(&self, mut s: TcpStream, to: To) -> Result<()> {
		let found = match to {
			To::Id(id) => Some(id),
			To::Number(n) => lock(&self.numbers).get(&n).map(|(id, _)| *id),
		};
		let Some(id) = found else {
			s.write_u8(NOBODY).await?;
			bail!("nobody holds that number")
		};
		let end = Instant::now() + ASK_WAIT;
		let other = loop {
			let newest = lock(&self.waiting).get_mut(&id).and_then(Vec::pop);
			match newest {
				Some((_, node)) => {
					let (tx, rx) = oneshot::channel();
					if node.send(tx).await.is_ok()
						&& let Ok(other) = rx.await
					{
						break other;
					}
				}
				None if Instant::now() < end => sleep(Duration::from_millis(100)).await,
				None => {
					s.write_u8(NOBODY).await?;
					bail!("nobody waits under that id")
				}
			}
		};
		let rate = {
			let mut all = lock(&self.pairs);
			let one = all.entry(id).or_insert_with(|| Pairs {
				open: 0,
				// An open hub is for everybody: nobody gets all of it.
				rate: Arc::new(Rate::new(if self.allow.is_empty() {
					self.mbit / 4.0
				} else {
					self.mbit
				})),
			});
			one.open += 1;
			(one.open <= MAX_PAIRS).then(|| one.rate.clone())
		};
		let _pair = After(|| {
			let mut all = lock(&self.pairs);
			if let Some(one) = all.get_mut(&id) {
				one.open -= 1;
				if one.open == 0 {
					all.remove(&id);
				}
			}
		});
		let Some(rate) = rate else {
			s.write_u8(NO_ROOM).await?;
			bail!("too many pairs with one id")
		};
		s.write_u8(YES).await?;
		let ((ar, aw), (br, bw)) = (s.into_split(), other.into_split());
		tokio::try_join!(self.copy(ar, bw, &rate), self.copy(br, aw, &rate))?;
		Ok(())
	}

	/// Copy one way until its end, which the other side then sees.
	async fn copy(&self, mut from: OwnedReadHalf, mut to: OwnedWriteHalf, id: &Rate) -> Result<()> {
		let mut buf = vec![0; 32 << 10];
		loop {
			let n = timeout(IDLE, from.read(&mut buf)).await.context("idle")??;
			if n == 0 {
				return Ok(to.shutdown().await?);
			}
			id.take(n).await;
			self.rate.take(n).await;
			timeout(IDLE, to.write_all(&buf[..n])).await.context("stuck")??;
		}
	}
}

/// Send `b` and wait for the client to return it.
async fn echo(s: &mut TcpStream, b: u8, wait: Duration) -> Result<()> {
	let back = timeout(wait, async {
		s.write_u8(b).await?;
		s.read_u8().await
	})
	.await??;
	if back != b {
		bail!("an answer that is none")
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_proto::Identity;

	/// A hub on loopback.
	async fn hub(allow: Vec<Id>, mbit: u32) -> String {
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let at = l.local_addr().unwrap().to_string();
		tokio::spawn(serve(vec![l], allow, mbit));
		at
	}

	/// Wait under `key` and return the first word of whoever comes.
	fn hear(at: &str, key: HubKey) -> tokio::task::JoinHandle<Result<Vec<u8>, HubError>> {
		let at = at.to_string();
		tokio::spawn(async move {
			let mut s = wait(&at, &key).await?.joined().await?;
			let mut b = vec![0; 5];
			s.read_exact(&mut b).await.map_err(gone(&at))?;
			s.write_all(b"back").await.map_err(gone(&at))?;
			Ok(b)
		})
	}

	#[test]
	fn addresses_have_one_spelling() {
		for (s, want) in [
			("Hub.Example.org", "hub.example.org:7811"),
			(" hub.example.org:443 ", "hub.example.org:443"),
			("203.0.113.7", "203.0.113.7:7811"),
			("[2001:db8::1]", "[2001:db8::1]:7811"),
			("[2001:DB8::1]:443", "[2001:db8::1]:443"),
		] {
			assert_eq!(address(s).unwrap(), want, "{s}");
		}
		for s in [
			"",
			":7811",
			"hub:0",
			"hub:x",
			"2001:db8::1",
			"a b",
			"hub/x",
			"u@hub",
			"[hub]:1",
			"hub:7811:1",
		] {
			assert!(address(s).is_err(), "{s:?}");
		}
		let id = Identity::generate("a").hub_key("hub:1").id();
		let a = HubAddr {
			at: "hub:7811".into(),
			id,
		};
		assert_eq!(a.to_string().parse::<HubAddr>().unwrap(), a);
		assert!("hub:7811/12".parse::<HubAddr>().is_err() && "hub:7811".parse::<HubAddr>().is_err());
	}

	#[tokio::test]
	async fn joins_by_id_and_by_number() {
		let at = hub(vec![], 100).await;
		let me = Identity::generate("a");
		assert_ne!(
			me.hub_key(&at).id(),
			me.hub_key("other:1").id(),
			"another id at another hub"
		);
		let id = me.hub_key(&at).id();
		let (n, _held) = number(&at, &me.hub_key(&at), 0).await.unwrap();
		assert!(n >= FIRST_NUMBER);
		for to in [To::Id(id), To::Number(n)] {
			let there = hear(&at, me.hub_key(&at));
			// It need not wait yet: the hub gives it time.
			let mut s = ask(&at, to).await.unwrap();
			s.write_all(b"hello").await.unwrap();
			let mut b = Vec::new();
			s.read_to_end(&mut b).await.unwrap();
			assert_eq!(
				(there.await.unwrap().unwrap(), b),
				(b"hello".to_vec(), b"back".to_vec())
			);
		}
		// The number is this id's until its connection ends; then anybody may have it. The id itself may take it over
		// from a connection that died unseen, whose end then changes nothing.
		let (again, held) = number(&at, &me.hub_key(&at), n).await.unwrap();
		assert_eq!(again, n);
		drop(_held);
		sleep(Duration::from_millis(100)).await;
		let other = Identity::generate("b").hub_key(&at);
		assert!(matches!(number(&at, &other, n).await, Err(HubError::NoRoom(_))));
		drop(held);
		let mut again = number(&at, &other, n).await;
		for _ in 0..50 {
			if again.is_ok() {
				break;
			}
			sleep(Duration::from_millis(20)).await;
			again = number(&at, &other, n).await;
		}
		assert_eq!(again.map(|(n, _)| n).ok(), Some(n));
		assert!(matches!(ask(&at, To::Number(1)).await, Err(HubError::Nobody(_))));
	}

	/// The newest connection is dead without the hub knowing: whoever asks gets the one that lives.
	#[tokio::test]
	async fn a_dead_connection_costs_no_attempt() {
		let at = hub(vec![], 100).await;
		let key = || Identity::from_seed_hex("a", &"07".repeat(32)).unwrap().hub_key(&at);
		let there = hear(&at, key());
		sleep(Duration::from_millis(200)).await;
		let _silent = wait(&at, &key()).await.unwrap();
		let mut s = ask(&at, To::Id(key().id())).await.unwrap();
		s.write_all(b"hello").await.unwrap();
		assert_eq!(there.await.unwrap().unwrap(), b"hello");
	}

	#[tokio::test]
	async fn only_those_who_prove_an_allowed_id_wait() {
		let me = Identity::generate("a");
		let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let at = l.local_addr().unwrap().to_string();
		tokio::spawn(serve(vec![l], vec![me.hub_key(&at).id()], 100));
		assert!(wait(&at, &me.hub_key(&at)).await.is_ok());
		let other = Identity::generate("b").hub_key(&at);
		assert!(matches!(wait(&at, &other).await, Err(HubError::NotAllowed(..))));
		// Somebody who names an allowed id without its key.
		let mut s = open(&at, WAIT, &me.hub_key(&at).id()).await.unwrap();
		let mut nonce = [0; 32];
		s.read_exact(&mut nonce).await.unwrap();
		s.write_all(&other.sign(&signed(WAIT, 0, &nonce))).await.unwrap();
		assert!(s.read_u8().await.is_err(), "hung up on");
	}

	#[tokio::test]
	async fn pairs_share_the_rate() {
		// 8 Mbit/s is 1 MB/s; an open hub gives one id a quarter.
		let at = hub(vec![], 8).await;
		let key = Identity::generate("a").hub_key(&at);
		let id = key.id();
		let waiting = wait(&at, &key).await.unwrap();
		let sink = tokio::spawn(async move {
			let mut s = waiting.joined().await.unwrap();
			tokio::io::copy(&mut s, &mut tokio::io::sink()).await.unwrap()
		});
		let mut s = ask(&at, To::Id(id)).await.unwrap();
		let t = Instant::now();
		s.write_all(&vec![7; 256 << 10]).await.unwrap();
		s.shutdown().await.unwrap();
		assert_eq!(sink.await.unwrap(), 256 << 10);
		assert!(t.elapsed() > Duration::from_millis(700), "{:?}", t.elapsed());
	}
}
