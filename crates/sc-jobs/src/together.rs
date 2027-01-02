//! One job on several machines (DESIGN.md, Jobs, Several machines): the barrier its origin holds the members at, and
//! what each member's node does for it: the port of rank 0, the way to it, and the variables.

use crate::executor::Refusal;
use crate::sandbox::{Backend, Mode};
use sc_config::{CapabilityConfig, Config, is_name};
use sc_proto::{JobId, MACHINES, Together};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::net::{Ipv4Addr, TcpListener, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Bounds of `gather_s`.
const GATHER_S: (u64, u64) = (if cfg!(test) { 1 } else { 10 }, 3600);
/// How often a member says again that it is ready: its word or the answer may be lost on the way.
pub(crate) const SAY_AGAIN: Duration = Duration::from_secs(5);
/// What a member said holds this long: its node may have gone since.
const SAID_HOLDS: Duration = Duration::from_secs(3 * SAY_AGAIN.as_secs());
/// A member waits this much longer than the origin does, which then tells it.
pub(crate) const MARGIN: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });

/// Held while a job has its port open or its way to rank 0; dropping it closes them.
pub type Held = Box<dyn Send + Sync>;

/// Carries connections between the members of one job. The daemon's tunnels do it.
pub trait Ways: Send + Sync {
	/// Let the nodes `members` connect to `port` of this machine's loopback as to job `first`.
	fn open(&self, first: JobId, port: u16, members: &[String]) -> Held;
	/// Listen on `port` of the loopback (0: any free one) and carry each connection to the port that `node` opened for
	/// job `first`. The port it listens on.
	fn reach(&self, first: JobId, node: &str, port: u16) -> std::io::Result<(u16, Held)>;
	/// Whether `node` can be reached now.
	fn reachable(&self, node: &str) -> bool;
}

/// The address of a member that is ready, and when its node said so; `None`: this node, which need not say it again.
type Said = (String, Option<Instant>);

/// Whether it still holds.
fn holds(s: &Said) -> bool {
	s.1.is_none_or(|t| t.elapsed() < SAID_HOLDS)
}

/// Where the members of one job stand, at its origin.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Stand {
	/// The members that are ready, by rank.
	Waits(Vec<Option<Said>>),
	/// All started, with the addresses.
	Gone(Vec<String>),
}

/// The barrier that the members of one try of a job wait at ([`crate::Extra::together`]). The daemon lets them go.
pub struct Gather {
	first: JobId,
	members: Vec<String>,
	gather_s: u64,
	st: watch::Sender<Stand>,
}

impl Gather {
	/// For a new try on `members`, by rank; `first` is the job of rank 0.
	pub fn new(first: JobId, members: Vec<String>, gather_s: u64) -> Self {
		let st = watch::channel(Stand::Waits(vec![None; members.len()])).0;
		Self {
			first,
			members,
			gather_s,
			st,
		}
	}

	/// One whose members an earlier daemon let go, with their addresses.
	pub fn gone(first: JobId, members: Vec<String>, hosts: Vec<String>) -> Self {
		let st = watch::channel(Stand::Gone(hosts)).0;
		Self {
			first,
			members,
			gather_s: 0,
			st,
		}
	}

	pub(crate) fn of(&self, rank: u32) -> Together {
		Together {
			first: Some(self.first),
			rank,
			members: self.members.clone(),
			gather_s: self.gather_s,
		}
	}

	/// The node of each member, by rank.
	pub fn members(&self) -> &[String] {
		&self.members
	}

	/// How many members are ready.
	pub fn count(&self) -> usize {
		match &*self.st.borrow() {
			Stand::Waits(r) => r.iter().flatten().filter(|s| holds(s)).count(),
			Stand::Gone(h) => h.len(),
		}
	}

	/// Member `rank` is ready, and its node said so at `at` (`None`: it is this one).
	pub(crate) fn ready(&self, rank: u32, host: String, at: Option<Instant>) {
		self.st.send_if_modified(|s| match s {
			Stand::Waits(r) => r.get_mut(rank as usize).map(|r| *r = Some((host, at))).is_some(),
			Stand::Gone(_) => false,
		});
	}

	/// The addresses, once every member is ready.
	pub async fn all_ready(&self) -> Vec<String> {
		let mut st = self.st.subscribe();
		loop {
			if let Stand::Waits(r) = &*st.borrow_and_update()
				&& let Some(all) = r.iter().map(|s| s.clone().filter(holds).map(|s| s.0)).collect()
			{
				return all;
			}
			// The sender lives in `self`.
			let _ = st.changed().await;
		}
	}

	/// Let all go.
	pub fn go(&self, hosts: Vec<String>) {
		self.st.send_replace(Stand::Gone(hosts));
	}

	/// Whether they were let go.
	pub fn went(&self) -> bool {
		matches!(*self.st.borrow(), Stand::Gone(_))
	}

	/// The addresses, once the members may start.
	pub(crate) async fn started(&self) -> Vec<String> {
		let mut st = self.st.subscribe();
		loop {
			if let Stand::Gone(h) = &*st.borrow_and_update() {
				return h.clone();
			}
			let _ = st.changed().await;
		}
	}
}

/// What a member has on its node until its command ended: the port of rank 0 as its program sees it, and what keeps it
/// reachable.
pub(crate) struct Way {
	pub port: u16,
	_held: Option<Held>,
}

/// What a later daemon needs to open a [`Way`] again.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct WayAt {
	together: Together,
	port: u16,
}

impl WayAt {
	/// Open it again. What was under way through it broke with the daemon before this one.
	pub(crate) fn again(&self, ways: Option<&Arc<dyn Ways>>) -> Option<Way> {
		open(ways, &self.together, self.port)
			.inspect_err(|e| tracing::warn!("the way to rank 0 of a job stays closed: {}", e.why))
			.ok()
	}
}

/// Why this node cannot run a member: the job must be whole, and its command must see the loopback of this machine.
pub(crate) fn check(t: &Together, cfg: &Config, mode: &Mode, runner: Option<&CapabilityConfig>) -> Result<(), String> {
	let n = t.members.len();
	if t.first.is_none()
		|| !(MACHINES.0..=MACHINES.1).contains(&n)
		|| !t.members.iter().all(|m| is_name(m))
		|| t.members.get(t.rank as usize) != Some(&cfg.name)
		|| !(GATHER_S.0..=GATHER_S.1).contains(&t.gather_s)
	{
		return Err("its place among its machines does not read".into());
	}
	if let Some(r) = runner {
		return Err(format!(
			"{}'s runner has a network of its own, where rank 0 cannot be reached",
			r.id
		));
	}
	match mode {
		Mode::Sandbox(_) if !cfg.sandbox.network => {
			Err("a sandboxed job has no network here ([sandbox] network), so rank 0 cannot be reached".into())
		}
		Mode::Sandbox(Backend::Podman(_)) => {
			Err("a podman sandbox has a network of its own, where rank 0 cannot be reached".into())
		}
		_ => Ok(()),
	}
}

/// Open the port of rank 0, or the way to it. `port`: the one it had, or 0.
pub(crate) fn open(ways: Option<&Arc<dyn Ways>>, t: &Together, port: u16) -> Result<Way, Refusal> {
	let (Some(first), Some(head)) = (t.first, t.members.first()) else {
		return Err("its place among its machines does not read".into());
	};
	let failed = |e: std::io::Error| Refusal::later(format!("no port for rank 0: {e}"));
	if t.rank == 0 {
		// shortcut: another program may take the port before rank 0 listens on it; hand the socket over when one does.
		let port = match port {
			0 => TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
				.and_then(|l| l.local_addr())
				.map_err(failed)?
				.port(),
			p => p,
		};
		let _held = ways.map(|w| w.open(first, port, &t.members));
		return Ok(Way { port, _held });
	}
	let Some(w) = ways else {
		return Err("this node carries no connections to other machines".into());
	};
	if port == 0 && !w.reachable(head) {
		return Err(format!("has no way to {head}, which has rank 0").into());
	}
	let (port, held) = w.reach(first, head, port).map_err(failed)?;
	Ok(Way {
		port,
		_held: Some(held),
	})
}

impl Way {
	pub(crate) fn at(&self, t: &Together) -> WayAt {
		WayAt {
			together: t.clone(),
			port: self.port,
		}
	}

	/// `env` with the place of the job among its machines. `hosts` come from the other nodes.
	pub(crate) fn env(
		&self,
		t: &Together,
		hosts: &[String],
		mut env: BTreeMap<String, String>,
	) -> BTreeMap<String, String> {
		let host = |h: Option<&String>| h.filter(|h| h.parse::<std::net::IpAddr>().is_ok()).cloned();
		let hosts: Vec<String> = (0..t.members.len())
			.map(|i| host(hosts.get(i)).unwrap_or_default())
			.collect();
		env.extend(
			[
				("SC_RANK", t.rank.to_string()),
				("SC_MACHINES", t.members.len().to_string()),
				("SC_NODES", t.members.join(",")),
				("SC_HOSTS", hosts.join(",")),
				("SC_MASTER_ADDR", Ipv4Addr::LOCALHOST.to_string()),
				("SC_MASTER_PORT", self.port.to_string()),
			]
			.map(|(k, v)| (k.to_string(), v)),
		);
		env
	}
}

/// The address this machine leaves by; empty: none. Nothing is sent: a UDP `connect` only picks the route.
pub(crate) fn host() -> String {
	let at = || -> std::io::Result<std::net::IpAddr> {
		let s = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?;
		s.connect((Ipv4Addr::new(192, 0, 2, 1), 9))?;
		Ok(s.local_addr()?.ip())
	};
	at().ok()
		.filter(|a| !a.is_unspecified() && !a.is_loopback())
		.map(|a| a.to_string())
		.unwrap_or_default()
}

#[cfg(test)]
mod tests {
	use super::*;

	/// The value of `f` if it has one without waiting.
	async fn soon<T>(f: impl Future<Output = T>) -> Option<T> {
		tokio::time::timeout(Duration::ZERO, f).await.ok()
	}

	#[tokio::test]
	async fn no_member_starts_before_all_are_ready_and_let_go() {
		let g = Gather::new(JobId([1; 16]), vec!["desktop".into(), "laptop".into()], 10);
		let now = Some(Instant::now());
		g.ready(1, "192.168.1.2".into(), now);
		// By a rank that is none.
		g.ready(2, String::new(), now);
		assert_eq!(
			(g.count(), soon(g.all_ready()).await, soon(g.started()).await),
			(1, None, None)
		);
		g.ready(0, String::new(), None);
		let hosts = soon(g.all_ready()).await.expect("both are ready");
		assert_eq!(hosts, ["", "192.168.1.2"]);
		assert!(
			soon(g.started()).await.is_none() && !g.went(),
			"the daemon writes it down first"
		);
		g.go(hosts.clone());
		assert_eq!(soon(g.started()).await, Some(hosts));
	}

	#[tokio::test]
	async fn a_member_that_stopped_saying_it_is_ready_is_not() {
		let g = Gather::new(JobId([1; 16]), vec!["desktop".into(), "laptop".into()], 10);
		let Some(old) = Instant::now().checked_sub(SAID_HOLDS) else {
			return eprintln!("skipped: this machine started just now");
		};
		g.ready(1, String::new(), Some(old));
		g.ready(0, String::new(), None);
		assert_eq!((g.count(), soon(g.all_ready()).await), (1, None));
		g.ready(1, String::new(), Some(Instant::now()));
		assert!(soon(g.all_ready()).await.is_some());
	}
}
