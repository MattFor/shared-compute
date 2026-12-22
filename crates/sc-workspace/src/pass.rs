//! The side that opens a pass: scan here, take the far manifest, plan, and carry the plan out. Every answer comes
//! only from the node this side opened the pass with.

use crate::disk::{self, Bin, TMP};
use crate::engine::{Op, Plan, base_after, cap, conflict_name, is_conflict_copy, plan};
use crate::{AnswerRx, Folder, Workspaces, answers, lock, root, stamp, store};
use anyhow::{Context, Result, anyhow, bail};
use sc_config::Config;
use sc_jobs::fsx::{self, Incoming};
use sc_proto::{BLOB_CHUNK, FileEntry, Have, MAX_LIST_PARTS, MsgId, WorkspaceFrame, WsMsg, WsReport};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;
use tokio::io::AsyncReadExt;

/// Files and removals sent to the far node before this side waits for their answers.
const WINDOW: usize = 32;

/// What a pass does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
	/// Say how the folders differ.
	Status,
	/// Say what a pass would do.
	DryRun,
	/// Bring them in step.
	Pass,
}

/// One pass with one peer.
#[derive(Clone, Debug)]
pub struct Request {
	/// The far node.
	pub peer: String,
	/// The folder here.
	pub folder: Folder,
	/// The far folder (`~/rel`).
	pub far: String,
	/// The far folder follows this one.
	pub one_way: bool,
	/// What it does.
	pub mode: Mode,
}

/// A pass this node opened: unknown again, and the far node told, when it ends or is dropped.
struct Opened<'a> {
	ws: &'a Workspaces,
	id: MsgId,
	peer: String,
}

impl Drop for Opened<'_> {
	fn drop(&mut self) {
		lock(&self.ws.opened).remove(&self.id);
		let msg = WsMsg::Close;
		let _ = self
			.ws
			.tx
			.try_send((self.peer.clone(), WorkspaceFrame { pass: self.id, msg }));
	}
}

/// Text from the far node, as one short line.
fn clean(s: &str) -> String {
	sc_config::text::one_line(s, 300)
}

/// Bytes of the files one `Get` asks for, besides the first: a bigger file goes alone.
const BATCH_BYTES: u64 = crate::ANSWER_BYTES as u64 / 4;

/// The files to ask for, in batches of at most [`WINDOW`] files and [`BATCH_BYTES`].
fn batches(want: &HashMap<String, (FileEntry, Option<Have>, bool)>) -> Vec<Vec<String>> {
	let (mut out, mut size): (Vec<Vec<String>>, u64) = (Vec::new(), 0);
	for (p, w) in want {
		match out.last_mut() {
			Some(b) if b.len() < WINDOW && size.saturating_add(w.0.size) <= BATCH_BYTES => b.push(p.clone()),
			_ => {
				out.push(vec![p.clone()]);
				size = 0;
			}
		}
		size = size.saturating_add(w.0.size);
	}
	out
}

/// Take one answer for the files and removals in `pending`; false once the pass ended.
async fn settle(
	rx: &mut AnswerRx,
	pending: &mut HashSet<String>,
	done: &mut BTreeSet<String>,
	failed: &mut Vec<String>,
) -> bool {
	match rx.recv().await {
		Ok(WsMsg::Done { path, error }) if pending.remove(&path) => {
			match error {
				None => drop(done.insert(path)),
				Some(e) => failed.push(format!("{path}: the far node reported an error: {:?}", clean(&e))),
			}
			true
		}
		Ok(WsMsg::Refused { reason }) => {
			failed.push(format!("the far node refused: {:?}", clean(&reason)));
			false
		}
		Ok(_) => true,
		Err(e) => {
			failed.push(format!("{e:#}"));
			false
		}
	}
}

impl Workspaces {
	/// Run `req` to the end; the report's `error` says why it could not.
	pub async fn pass(&self, cfg: &Config, req: &Request) -> WsReport {
		let mut rep = WsReport {
			node: req.peer.clone(),
			project: req.folder.key.clone(),
			root: req.folder.root.display().to_string(),
			far: req.far.clone(),
			one_way: req.one_way,
			..Default::default()
		};
		if let Err(e) = self.run(cfg, req, &mut rep).await {
			rep.error = Some(format!("{e:#}"));
		}
		rep
	}

	async fn send(&self, to: &str, pass: MsgId, msg: WsMsg) {
		let _ = self.tx.send((to.to_string(), WorkspaceFrame { pass, msg })).await;
	}

	async fn run(&self, cfg: &Config, req: &Request, rep: &mut WsReport) -> Result<()> {
		let root = &req.folder.root;
		let _hold = self.hold(root)?;
		let (tx, mut rx) = answers();
		let id = MsgId::random();
		lock(&self.opened).insert(id, (req.peer.clone(), tx));
		let _opened = Opened {
			ws: self,
			id,
			peer: req.peer.clone(),
		};
		let (r, cache, w) = (root.clone(), self.paths.hash_cache(), cfg.workspace.clone());
		let (here, here_skipped) = tokio::task::spawn_blocking(move || disk::scan(&r, &cache, &w, "this")).await??;
		rep.here_head = root::head(root);
		let open = WsMsg::Open {
			key: req.folder.key.clone(),
			path: req.far.clone(),
			one_way: req.one_way,
			from_path: req.folder.rel.clone(),
		};
		self.send(&req.peer, id, open).await;
		let (files, far_skipped, head) = far_files(&mut rx).await?;
		rep.far_head = head.filter(|h| root::is_commit(h));
		let (files, unlinked) = check_far(files)?;
		let (there, big) = cap(files, &cfg.workspace, &format!("{}'s", req.peer))?;
		let skip: BTreeSet<String> = here_skipped
			.into_iter()
			.chain(big)
			.chain(unlinked)
			.chain(far_skipped.into_iter().filter(|p| fsx::check_rel(p).is_ok()))
			.collect();
		let pair = store::pair(&req.folder.key, root, &req.far);
		let base = store::base(&self.paths, &req.peer, &pair);
		let stamp = stamp();
		let name = |p: &str| conflict_name(p, &req.peer, &stamp);
		let mut p = plan(
			&base,
			&here,
			&there,
			&skip,
			req.one_way,
			cfg.workspace.conflicts_max as usize,
			&name,
		);
		leave_ignored(&mut p, root);
		report(rep, &p, &skip);
		rep.copies = here.keys().filter(|k| is_conflict_copy(k)).cloned().collect();
		if req.mode == Mode::Status {
			return Ok(());
		}
		// A clone still on its way or a disk that is not mounted looks like a folder whose files were all deleted.
		let removes = |o: &Op| matches!(o, Op::RemoveHere { .. } | Op::RemoveThere { .. });
		if (here.is_empty() || there.is_empty()) && p.ops.iter().any(removes) {
			let (empty, other) = match here.is_empty() {
				true => ("the folder here", format!("{}'s", req.peer)),
				false => ("the far folder", "the one here".to_string()),
			};
			bail!("{empty} is empty, so a pass would empty {other} too: nothing moved. If you want that, empty both")
		}
		if req.mode != Mode::Pass {
			return Ok(());
		}
		let mut bin = Bin::new(
			&self.paths.workspace_bin(),
			&req.peer,
			&req.folder.key,
			&format!("{stamp}-{id}"),
			cfg.workspace.bin_mb,
		);
		let done = self.apply(req, id, &mut rx, &p.ops, rep, &mut bin).await;
		for op in &p.ops {
			if let Op::Conflict { here, name, .. } = op
				&& done.contains(&here.path)
			{
				rep.copies.push(name.clone());
				rep.kept += 1;
			}
		}
		let after = base_after(&base, &here, &there, &skip, &p.ops, &done);
		store::save_base(&self.paths, &req.peer, &pair, &after)?;
		rep.done = true;
		Ok(())
	}

	/// Carry `ops` out: removals here, then files from the far node, then files to it and its removals. Returns the
	/// paths whose operation completed; every other one is in `rep.failed`.
	async fn apply(
		&self,
		req: &Request,
		id: MsgId,
		rx: &mut AnswerRx,
		ops: &[Op],
		rep: &mut WsReport,
		bin: &mut Bin,
	) -> BTreeSet<String> {
		let (root, peer) = (req.folder.root.as_path(), req.peer.as_str());
		let mut done = BTreeSet::new();
		let mut failed = Vec::new();
		// What comes here: a conflict's far version lands under its copy's name; `landed` holds those conflicts.
		let mut want: HashMap<String, (FileEntry, Option<Have>, bool)> = HashMap::new();
		let mut landed = HashSet::new();
		let mut incoming = Incoming::with_prefix(TMP);
		for op in ops {
			let (target, expect, conflict) = match op {
				Op::RemoveHere { path, expect } => {
					match disk::remove(root, path, expect, bin) {
						Ok(()) => drop(done.insert(path.clone())),
						Err(e) => failed.push(format!("{path}: {e:#}")),
					}
					continue;
				}
				Op::Pull { entry, expect } => (entry.clone(), expect.clone(), false),
				Op::Conflict { there, name, .. } => (
					FileEntry {
						path: name.clone(),
						..there.clone()
					},
					None,
					true,
				),
				_ => continue,
			};
			let src = op.path().to_string();
			if let Some(t) = &target.link {
				let r = fsx::check_link(&target.path, t).and_then(|()| {
					disk::land(root, &target.path, expect.as_ref(), None, bin, |a| {
						disk::place_link(a, t)
					})
				});
				match r {
					Ok(()) if conflict => drop(landed.insert(src)),
					Ok(()) => drop(done.insert(src)),
					Err(e) => failed.push(format!("{src}: {e:#}")),
				}
				continue;
			}
			incoming.expect(target.clone());
			want.insert(src, (target, expect, conflict));
		}
		// One batch at a time, so the far node never sends more than this node asked for and can take.
		let mut open = true;
		for batch in batches(&want) {
			if !open {
				break;
			}
			rx.asked(batch.iter().filter_map(|p| want.get(p)).map(|w| w.0.size).sum());
			self.send(peer, id, WsMsg::Get { paths: batch.clone() }).await;
			while open && batch.iter().any(|p| want.contains_key(p)) {
				let msg = match rx.recv().await {
					Ok(m) => m,
					Err(e) => {
						failed.push(format!("{e:#}"));
						open = false;
						break;
					}
				};
				match msg {
					WsMsg::Blob {
						path,
						offset,
						data,
						last,
					} => {
						let Some(target) = want.get(&path).map(|w| w.0.path.clone()) else {
							continue;
						};
						let r = match incoming.blob(root, &target, offset, &data, last) {
							Ok(None) => continue,
							Ok(Some(a)) => {
								let expect = want.get(&path).and_then(|w| w.1.clone());
								disk::land(root, &target, expect.as_ref(), None, bin, |_| disk::place_file(a))
							}
							Err(e) => Err(e),
						};
						let conflict = want.remove(&path).is_some_and(|w| w.2);
						match r {
							Ok(()) if conflict => drop(landed.insert(path)),
							Ok(()) => drop(done.insert(path)),
							Err(e) => failed.push(format!("{path}: {e:#}")),
						}
					}
					WsMsg::Done { path, error } if want.remove(&path).is_some() => {
						failed.push(format!(
							"{path}: the far node reported an error: {:?}",
							clean(error.as_deref().unwrap_or("not sent"))
						));
					}
					WsMsg::Refused { reason } => {
						failed.push(format!("the far node refused: {:?}", clean(&reason)));
						open = false;
					}
					_ => {}
				}
			}
		}
		rx.asked(0);
		failed.extend(want.into_keys().map(|p| format!("{p}: no answer from {peer}")));
		// What goes there: files, the near version of each conflict whose far version landed here, removals.
		let mut pending = HashSet::new();
		for op in ops {
			while open && pending.len() >= WINDOW {
				open = settle(rx, &mut pending, &mut done, &mut failed).await;
			}
			if !open {
				break;
			}
			let (entry, msg) = match op {
				Op::Push { entry, expect } => (
					entry,
					WsMsg::Put {
						entry: entry.clone(),
						expect: expect.clone(),
						keep_as: None,
						bin: true,
					},
				),
				Op::Conflict { here, there, name } if landed.contains(&here.path) => (
					here,
					WsMsg::Put {
						entry: here.clone(),
						expect: Some(Have::of(there)),
						keep_as: Some(name.clone()),
						bin: false,
					},
				),
				Op::RemoveThere { path, expect } => {
					pending.insert(path.clone());
					let msg = WsMsg::Remove {
						path: path.clone(),
						expect: expect.clone(),
					};
					self.send(peer, id, msg).await;
					continue;
				}
				_ => continue,
			};
			pending.insert(entry.path.clone());
			self.send(peer, id, msg).await;
			if entry.link.is_none() {
				self.send_file(peer, id, root, &entry.path).await;
			}
		}
		while open && !pending.is_empty() {
			open = settle(rx, &mut pending, &mut done, &mut failed).await;
		}
		failed.extend(pending.into_iter().map(|p| format!("{p}: no answer from {peer}")));
		// The far node still holds its version of a conflict that did not complete: without this, a conflict that
		// fails at every pass would leave one more copy each time.
		for op in ops {
			if let Op::Conflict { here, there, name } = op
				&& !done.contains(&here.path)
				&& disk::now(root, name).is_ok_and(|h| h.as_ref() == Some(&Have::of(there)))
				&& let Some(copy) = fsx::existing(root, name)
			{
				let _ = std::fs::remove_file(copy);
			}
		}
		failed.sort();
		rep.failed = failed;
		done
	}

	/// Send file `rel` as it is now, in blobs; one that cannot be read ends with an empty last blob, which the far
	/// node's hash check refuses.
	async fn send_file(&self, peer: &str, id: MsgId, root: &Path, rel: &str) {
		let mut offset = 0u64;
		let r: Result<()> = async {
			let abs = fsx::existing(root, rel).context("a folder on the way is gone")?;
			let mut f = tokio::fs::File::from_std(fsx::open_nofollow(&abs)?);
			loop {
				let mut data = Vec::with_capacity(BLOB_CHUNK);
				(&mut f).take(BLOB_CHUNK as u64).read_to_end(&mut data).await?;
				let n = data.len() as u64;
				let last = n < BLOB_CHUNK as u64;
				let msg = WsMsg::Blob {
					path: rel.into(),
					offset,
					data,
					last,
				};
				self.send(peer, id, msg).await;
				offset += n;
				if last {
					return Ok(());
				}
			}
		}
		.await;
		if r.is_err() {
			let msg = WsMsg::Blob {
				path: rel.into(),
				offset,
				data: Vec::new(),
				last: true,
			};
			self.send(peer, id, msg).await;
		}
	}
}

/// The far manifest: `Files` and its parts.
async fn far_files(rx: &mut AnswerRx) -> Result<(Vec<FileEntry>, Vec<String>, Option<String>)> {
	let (mut files, parts, skipped, head) = match rx.recv().await? {
		WsMsg::Files {
			files,
			parts,
			skipped,
			head,
		} => (files, parts, skipped, head),
		WsMsg::Refused { reason } => bail!("the far node refused: {:?}", clean(&reason)),
		_ => bail!("the far node answered out of turn"),
	};
	if parts > MAX_LIST_PARTS {
		bail!("the far manifest comes in {parts} parts, over {MAX_LIST_PARTS}")
	}
	for _ in 0..parts {
		match rx.recv().await? {
			WsMsg::FilesPart { files: more } => files.extend(more),
			WsMsg::Refused { reason } => bail!("the far node refused: {:?}", clean(&reason)),
			_ => bail!("the far node answered out of turn"),
		}
	}
	Ok((files, skipped, head))
}

/// The far entries this node takes, and the paths of links this OS cannot write (left alone on both sides). A path
/// or link the job rules refuse refuses the whole manifest.
fn check_far(files: Vec<FileEntry>) -> Result<(Vec<FileEntry>, Vec<String>)> {
	let (mut ok, mut unlinked) = (Vec::with_capacity(files.len()), Vec::new());
	for f in files {
		fsx::check_rel(&f.path).map_err(|_| anyhow!("the far manifest holds the refused path {:?}", f.path))?;
		if f.path.rsplit('/').next().is_some_and(|n| n.starts_with(TMP)) {
			continue;
		}
		match &f.link {
			Some(t) => {
				fsx::check_link(&f.path, t)?;
				if !sc_config::os::SYMLINKS {
					unlinked.push(f.path);
					continue;
				}
			}
			None if f.hash.len() != 32 => bail!("the far manifest holds a file without a hash: {:?}", f.path),
			None => {}
		}
		ok.push(f);
	}
	Ok((ok, unlinked))
}

/// Take out of `p` each far removal whose file is still here: an ignore rule hides it, nobody deleted it.
fn leave_ignored(p: &mut Plan, root: &Path) {
	let Plan { ops, skipped } = p;
	ops.retain(|op| match op {
		Op::RemoveThere { path, .. } if disk::holds(root, path) => {
			skipped.push(format!("{path}: ignored here, left alone there"));
			false
		}
		_ => true,
	});
}

/// What a plan does, by kind, and what it leaves alone.
fn report(rep: &mut WsReport, p: &Plan, skip: &BTreeSet<String>) {
	for op in &p.ops {
		let path = op.path().to_string();
		match op {
			Op::Pull { .. } => rep.pull.push(path),
			Op::Push { .. } => rep.push.push(path),
			Op::RemoveHere { .. } => rep.remove_here.push(path),
			Op::RemoveThere { .. } => rep.remove_there.push(path),
			Op::Conflict { .. } => rep.conflicts.push(path),
		}
	}
	rep.skipped = skip
		.iter()
		.map(|s| format!("{s}: left alone on both sides (over max_file_mb on one, or a link this OS skips)"))
		.chain(p.skipped.iter().cloned())
		.collect();
}
