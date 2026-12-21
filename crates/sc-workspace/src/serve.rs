//! The far side of a pass: open the folder for a peer with the right, send its manifest and files, and write
//! what the peer sends only where the target still holds what the peer expects.

use crate::disk::{self, Bin, TMP};
use crate::{GET_MAX, Hold, SERVED_MAX, Workspaces, lock, root, stamp, store};
use anyhow::{Result, bail};
use sc_config::{Config, Paths};
use sc_jobs::fsx::{self, Incoming};
use sc_proto::{BLOB_CHUNK, FileEntry, Have, MsgId, WsMsg};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::path::PathBuf;
use std::time::Instant;
use tracing::{debug, info};

/// Files on their way in one served pass at once; a pass sends them one after the other.
const PUTS_MAX: usize = 64;

/// What a `Put` asks for once its file arrived.
struct Put {
	have: Have,
	expect: Option<Have>,
	keep_as: Option<String>,
}

/// A pass this node serves.
pub(crate) struct Served {
	peer: String,
	root: PathBuf,
	incoming: Incoming,
	puts: HashMap<String, Put>,
	bin: Bin,
	/// The paths of the manifest this pass sent: the only ones it reads, removes or replaces.
	listed: HashSet<String>,
	/// Files and bytes the peer put in this pass.
	put_files: u64,
	put_bytes: u64,
	pub(crate) last: Instant,
	/// What this pass wrote (`None`: removed), for this node's own base of the `pair`.
	news: BTreeMap<String, Option<Have>>,
	pair: String,
	paths: Paths,
	_hold: Hold,
}

impl Drop for Served {
	fn drop(&mut self) {
		if let Err(e) = store::served(&self.paths, &self.peer, &self.pair, &self.news) {
			debug!("the base of a served pass: {e:#}");
		}
	}
}

impl Workspaces {
	/// A request from `from` for pass `pass`.
	pub(crate) fn serve(&self, cfg: &Config, from: &str, pass: MsgId, msg: WsMsg, may: bool) {
		if !may && !matches!(&msg, WsMsg::Close) {
			lock(&self.served).retain(|_, s| s.peer != from);
			let reason = if matches!(&msg, WsMsg::Open { .. }) && !self.take_open(from) {
				self.open_limit(from)
			} else {
				self.workspace_refusal(from)
			};
			self.send_blocking(from, pass, WsMsg::Refused { reason });
			return;
		}
		match msg {
			WsMsg::Open {
				key, path, from_path, ..
			} => {
				if let Err(e) = self.open_far(cfg, from, pass, &key, (&path, &from_path)) {
					info!(from = %from, "refused a workspace pass: {e:#}");
					self.send_blocking(
						from,
						pass,
						WsMsg::Refused {
							reason: format!("{e:#}"),
						},
					);
				}
			}
			WsMsg::Close => {
				lock(&self.served).retain(|id, s| *id != pass || s.peer != from);
			}
			msg => {
				let mut served = lock(&self.served);
				let Some(s) = served.get_mut(&pass).filter(|s| s.peer == from) else {
					return debug!(from = %from, "a workspace frame for no pass it holds here");
				};
				// A folder that a reload took off the list ends its open passes, as a lost right does.
				let listed = self
					.home()
					.and_then(|h| root::listed(&s.root, &h, &cfg.workspace.folders, &self.me));
				if let Err(e) = listed {
					served.remove(&pass);
					let reason = format!("{e:#}");
					return self.send_blocking(from, pass, WsMsg::Refused { reason });
				}
				for (path, error) in s.step(cfg, msg, &|m| self.send_blocking(from, pass, m)) {
					self.send_blocking(from, pass, WsMsg::Done { path, error });
				}
				// After the step: sending a big file can take longer than the idle time.
				s.last = Instant::now();
			}
		}
	}

	/// Open the folder at `path` for `from`, whose own folder is at `from_path`.
	fn open_far(
		&self,
		cfg: &Config,
		from: &str,
		pass: MsgId,
		key: &str,
		(path, from_path): (&str, &str),
	) -> Result<()> {
		// Counted first, so a node without the right cannot have this one answer it without bound either.
		if !self.take_open(from) {
			bail!("{}", self.open_limit(from))
		}
		self.tidy();
		if lock(&self.served).len() >= SERVED_MAX {
			bail!("{} serves {SERVED_MAX} passes already: try again later", self.me)
		}
		let home = self.home()?;
		let real = root::far(path, key, &home, &root::own_dirs(&self.paths, cfg))?;
		root::listed(&real, &home, &cfg.workspace.folders, &self.me)?;
		// The peer holds its folder for a pass, so an older pass of its on this folder is dead there (it restarted).
		lock(&self.served).retain(|_, s| s.peer != from || s.root != real);
		let hold = self.hold(&real)?;
		let whose = format!("{}'s", self.me);
		let (files, skipped) = disk::scan(&real, &self.paths.hash_cache(), &cfg.workspace, &whose)?;
		let head = root::head(&real);
		let listed = files.keys().cloned().collect();
		let mut parts = sc_proto::split_list(files.into_values().collect());
		let first = parts.remove(0);
		lock(&self.served).insert(
			pass,
			Served {
				peer: from.into(),
				bin: Bin::new(
					&self.paths.workspace_bin(),
					from,
					key,
					&format!("{}-{pass}", stamp()),
					cfg.workspace.bin_mb,
				),
				pair: store::pair(key, &real, from_path),
				paths: self.paths.clone(),
				news: BTreeMap::new(),
				root: real,
				incoming: Incoming::with_prefix(TMP),
				puts: HashMap::new(),
				listed,
				put_files: 0,
				put_bytes: 0,
				last: Instant::now(),
				_hold: hold,
			},
		);
		self.send_blocking(
			from,
			pass,
			WsMsg::Files {
				files: first,
				parts: parts.len() as u32,
				skipped,
				head,
			},
		);
		for files in parts {
			self.send_blocking(from, pass, WsMsg::FilesPart { files });
		}
		Ok(())
	}

	fn open_limit(&self, from: &str) -> String {
		format!(
			"{from} asked {} for too many passes this minute: try again later",
			self.me
		)
	}

	fn workspace_refusal(&self, from: &str) -> String {
		format!(
			"{me} does not share workspaces with {from}: on {me} run: shared-compute peer allow {from} +workspace",
			me = self.me
		)
	}
}

impl Served {
	/// One request; returns the `Done`s to send, `(path, error)`.
	fn step(&mut self, cfg: &Config, msg: WsMsg, send: &dyn Fn(WsMsg)) -> Vec<(String, Option<String>)> {
		let err = |e: anyhow::Error| Some(format!("{e:#}"));
		match msg {
			WsMsg::Get { paths } => paths
				.into_iter()
				.take(GET_MAX)
				.filter_map(|p| self.send_file(&p, send).err().map(|e| (p, err(e))))
				.collect(),
			WsMsg::Put {
				entry,
				expect,
				keep_as,
				// What is here is kept whatever the peer's base says: a wrong base must not lose it.
				bin: _,
			} => {
				let path = entry.path.clone();
				let have = Have::of(&entry);
				match self.put(cfg, entry, Put { have, expect, keep_as }) {
					Ok(true) => vec![(path, None)],
					Ok(false) => Vec::new(),
					Err(e) => vec![(path, err(e))],
				}
			}
			WsMsg::Blob {
				path,
				offset,
				data,
				last,
			} => match self.incoming.blob(&self.root, &path, offset, &data, last) {
				Ok(None) => Vec::new(),
				Ok(Some(a)) => {
					let r = match self.puts.remove(&path) {
						Some(p) => self.land(&path, &p, |_| disk::place_file(a)),
						None => Err(anyhow::anyhow!("no Put for {path}")),
					};
					vec![(path, r.err().and_then(err))]
				}
				Err(e) => {
					self.puts.remove(&path);
					vec![(path, err(e))]
				}
			},
			WsMsg::Remove { path, expect } => {
				let r = self
					.covered(&path)
					.and_then(|()| disk::remove(&self.root, &path, &expect, &mut self.bin));
				if r.is_ok() {
					self.news.insert(path.clone(), None);
				}
				vec![(path, r.err().and_then(err))]
			}
			_ => Vec::new(),
		}
	}

	/// Take a `Put`: a link lands at once (true); a file waits for its blobs (false).
	fn put(&mut self, cfg: &Config, e: FileEntry, p: Put) -> Result<bool> {
		fsx::check_rel(&e.path)?;
		if let Some(k) = &p.keep_as {
			fsx::check_rel(k)?;
		}
		if self.is_tmp(&e.path) || p.keep_as.as_deref().is_some_and(|k| self.is_tmp(k)) {
			bail!("refused path {:?}", e.path)
		}
		// Replacing takes only a file of the manifest; a new file may go anywhere the job rules allow.
		if p.expect.is_some() {
			self.covered(&e.path)?;
		}
		let w = &cfg.workspace;
		self.put_files += 1;
		self.put_bytes = self.put_bytes.saturating_add(e.size);
		if self.put_files > w.max_files || self.put_bytes > w.max_total_mb.saturating_mul(1 << 20) {
			bail!("more than this folder's caps in one pass ([workspace] max_files, max_total_mb)")
		}
		if e.size > w.max_file_mb.saturating_mul(1 << 20) {
			bail!("over [workspace] max_file_mb")
		}
		if let Some(t) = &e.link {
			fsx::check_link(&e.path, t)?;
			if !sc_config::os::SYMLINKS {
				bail!("links are not written on this OS")
			}
			let t = t.clone();
			self.land(&e.path, &p, |abs| disk::place_link(abs, &t))?;
			return Ok(true);
		}
		if e.hash.len() != 32 {
			bail!("{}: not a file entry", e.path)
		}
		if self.puts.len() >= PUTS_MAX {
			bail!("more than {PUTS_MAX} files on their way at once")
		}
		self.puts.insert(e.path.clone(), p);
		self.incoming.expect(e);
		Ok(false)
	}

	fn land(&mut self, path: &str, p: &Put, place: impl FnOnce(&std::path::Path) -> Result<()>) -> Result<()> {
		disk::land(
			&self.root,
			path,
			p.expect.as_ref(),
			p.keep_as.as_deref(),
			&mut self.bin,
			place,
		)?;
		self.news.insert(path.into(), Some(p.have.clone()));
		if let Some(k) = &p.keep_as {
			self.news.insert(k.clone(), p.expect.clone());
		}
		Ok(())
	}

	/// Refused unless `path` is in the manifest this pass sent (never `.git`, an ignored file or a skipped one).
	fn covered(&self, path: &str) -> Result<()> {
		if !self.listed.contains(path) {
			bail!("{path:?} is not a file this pass covers")
		}
		Ok(())
	}

	fn is_tmp(&self, path: &str) -> bool {
		path.rsplit('/').next().is_some_and(|f| f.starts_with(TMP))
	}

	/// Send file `path` as it is now, in blobs.
	fn send_file(&self, path: &str, send: &dyn Fn(WsMsg)) -> Result<()> {
		self.covered(path)?;
		let abs = fsx::existing(&self.root, path).ok_or_else(|| anyhow::anyhow!("no such file"))?;
		let mut f = fsx::open_nofollow(&abs)?;
		if !f.metadata()?.is_file() {
			bail!("not a file")
		}
		let mut offset = 0u64;
		loop {
			let mut data = Vec::with_capacity(BLOB_CHUNK);
			(&mut f).take(BLOB_CHUNK as u64).read_to_end(&mut data)?;
			let n = data.len() as u64;
			let last = n < BLOB_CHUNK as u64;
			send(WsMsg::Blob {
				path: path.into(),
				offset,
				data,
				last,
			});
			offset += n;
			if last {
				return Ok(());
			}
		}
	}
}
