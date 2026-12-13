//! Workspaces between two real nodes (DESIGN.md, Workspaces): status, passes, conflicts, the bin, a pass killed half
//! way, an edit during a pass, and the refusals.

use super::*;

/// a and b, a dialing b, each allowing the other what `a_allows` and `b_allows` say; not started.
fn pair(root: &Path, a_allows: &str, b_allows: &str) -> (Node, Node) {
	pair_with(root, a_allows, b_allows, |_, _| {})
}

/// [`pair`], with `tweak` changing each node's config.
fn pair_with(root: &Path, a_allows: &str, b_allows: &str, tweak: impl Fn(&str, &mut Config)) -> (Node, Node) {
	let node = |name| Node {
		name,
		home: root.join(name),
	};
	let (a, b) = (node("a"), node("b"));
	let mut keys = Vec::new();
	for n in [&a, &b] {
		std::fs::create_dir(&n.home).unwrap();
		n.ok(&["init", "--name", n.name]);
		let p = Paths::from_home(&n.home);
		let mut c = Config::load(&p).unwrap();
		c.mesh.gossip_s = 1;
		c.env.path = std::env::var("PATH").unwrap_or_default();
		c.jobs.probe_tools.clear();
		c.presence.source = "none".into();
		c.hints.pressure = false;
		c.workspace.folders = vec!["~".into()];
		tweak(n.name, &mut c);
		c.save(&p).unwrap();
		let line = n.ok(&["join-line"]).stdout;
		keys.push(line.split_whitespace().nth(4).unwrap().to_string());
	}
	let link = link_command(&b);
	a.ok(&["peer", "add", "b", &keys[1], "--allow", a_allows, "--exec", &link]);
	b.ok(&["peer", "add", "a", &keys[0], "--allow", b_allows]);
	(a, b)
}

/// Until `n` sees `other` online and, when `shares`, serving workspaces to `n`.
fn sees(n: &Node, other: &str, shares: bool) {
	until(&format!("{} to see {other}", n.name), || {
		n.json(&["nodes"]).as_array().unwrap().iter().any(|x| {
			x["info"]["name"] == other
				&& !x["hops"].is_null()
				&& x["online"] == true
				&& x["info"]["workspace_from"]
					.as_array()
					.is_some_and(|f| f.iter().any(|y| y == n.name))
					== shares
		})
	});
}

fn put(dir: &Path, rel: &str, data: impl AsRef<[u8]>) {
	let p = dir.join(rel);
	std::fs::create_dir_all(p.parent().unwrap()).unwrap();
	std::fs::write(p, data).unwrap();
}

fn get(dir: &Path, rel: &str) -> Option<Vec<u8>> {
	std::fs::read(dir.join(rel)).ok()
}

fn text(dir: &Path, rel: &str) -> Option<String> {
	std::fs::read_to_string(dir.join(rel)).ok()
}

/// Files under `dir` whose name starts with `prefix`.
fn named(dir: &Path, prefix: &str) -> Vec<PathBuf> {
	let mut out = Vec::new();
	for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
		let p = e.path();
		if e.file_type().is_ok_and(|t| t.is_dir()) {
			out.extend(named(&p, prefix));
		} else if e.file_name().to_string_lossy().starts_with(prefix) {
			out.push(p);
		}
	}
	out
}

/// Until a pass writes a temporary file under `dir`; false when `cmd` ended first.
fn writing(dir: &Path, cmd: &mut Bg) -> bool {
	let end = Instant::now() + WAIT;
	while Instant::now() < end {
		if !named(dir, ".sc-ws-tmp-").is_empty() {
			return true;
		}
		if cmd.0.try_wait().unwrap().is_some() {
			return false;
		}
		std::thread::sleep(Duration::from_millis(5));
	}
	false
}

const BIG: usize = 48 << 20;

#[test]
fn a_workspace_pass_keeps_every_version_and_resumes_after_a_kill() {
	let root = scratch();
	let (a, b) = pair(root.path(), "message,workspace", "message,workspace");
	let _stop = Stopping(vec![&a, &b]);
	b.start();
	a.start();
	sees(&a, "b", true);
	let (pa, pb) = (a.path("work/app"), b.path("work/app"));
	for (d, who) in [(&pa, "a"), (&pb, "b")] {
		put(d, "same", "s");
		put(d, "gone", "g");
		put(d, "both.txt", format!("{who}'s"));
		put(d, ".gitignore", "target/\n");
		put(d, "target/out", format!("{who}'s build"));
	}
	put(&pa, "src/only-a.rs", "a");
	put(&pb, "only-b", "b");

	let o = a.sc_in(&pa, &["workspace", "status", "b"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	for want in [
		"b (~/work/app): to do",
		"from b",
		"only-b",
		"to b",
		"src/only-a.rs",
		"changed on both, both kept",
		"both.txt",
	] {
		assert!(o.stdout.contains(want), "{want:?} missing: {}", o.stdout);
	}
	let dry = a.sc_in(&pa, &["--json", "workspace", "sync", "b", "--dry-run"]).json();
	assert_eq!((&dry[0]["done"], &dry[0]["pull"]), (&json!(false), &json!(["only-b"])));
	assert_eq!(get(&pb, "src/only-a.rs"), None, "a dry run moves nothing");

	let o = a.sc_in(&pa, &["--json", "workspace", "sync", "b"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	let r = &o.json()[0];
	assert_eq!((&r["done"], &r["failed"]), (&json!(true), &json!([])), "{r}");
	assert_eq!(text(&pb, "src/only-a.rs").as_deref(), Some("a"));
	assert_eq!(text(&pa, "only-b").as_deref(), Some("b"));
	assert_eq!(
		text(&pb, "target/out").as_deref(),
		Some("b's build"),
		"ignored files stay"
	);
	// Changed on both: a's version keeps the name on both sides, b's is kept beside it on both.
	let copy = r["copies"][0].as_str().unwrap().to_string();
	assert!(copy.starts_with("both.conflict-b-") && copy.ends_with(".txt"), "{copy}");
	for d in [&pa, &pb] {
		assert_eq!(text(d, "both.txt").as_deref(), Some("a's"));
		assert_eq!(text(d, &copy).as_deref(), Some("b's"));
	}
	assert_eq!(a.sc_in(&pa, &["workspace", "conflicts"]).stdout.trim(), copy);

	// Deleted here and unchanged there: into b's bin. Deleted there and changed here: back on b.
	std::fs::remove_file(pa.join("gone")).unwrap();
	std::fs::remove_file(pb.join("src/only-a.rs")).unwrap();
	put(&pa, "src/only-a.rs", "a, edited");
	let r = &a.sc_in(&pa, &["--json", "workspace", "sync", "b"]).json()[0];
	assert_eq!(
		(&r["remove_there"], &r["push"]),
		(&json!(["gone"]), &json!(["src/only-a.rs"])),
		"{r}"
	);
	assert_eq!(get(&pb, "gone"), None);
	assert_eq!(text(&pb, "src/only-a.rs").as_deref(), Some("a, edited"));
	let binned = named(&b.path("cache/workspace-bin"), "gone");
	assert_eq!(binned.len(), 1, "b's bin keeps it");
	assert_eq!(std::fs::read_to_string(&binned[0]).unwrap(), "g");
	assert!(
		a.sc_in(&pa, &["workspace", "status", "b"])
			.stdout
			.contains("b: in step at ~/work/app")
	);

	// Killed half way through a big file: nothing half written stays, and the next pass ends the work.
	put(&pb, "big", vec![b'1'; BIG]);
	let mut pass = Bg(a
		.command(&["workspace", "sync", "b"], false)
		.current_dir(&pa)
		.spawn()
		.unwrap());
	assert!(writing(&pa, &mut pass), "the pass wrote no temporary file");
	a.kill();
	assert_eq!(get(&pa, "big"), None);
	a.start();
	sees(&a, "b", true);
	let o = a.sc_in(&pa, &["--json", "workspace", "sync", "b"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert_eq!(get(&pa, "big").map(|d| d.len()), Some(BIG));
	assert!(named(&pa, ".sc-ws-tmp-").is_empty() && named(&pb, ".sc-ws-tmp-").is_empty());

	// Edited here while the pass brings b's new version: the edit stays, and the next pass keeps both.
	put(&pb, "big", vec![b'2'; BIG]);
	let mut pass = Bg(a
		.command(&["workspace", "sync", "b"], false)
		.current_dir(&pa)
		.spawn()
		.unwrap());
	assert!(writing(&pa, &mut pass), "the pass wrote no temporary file");
	put(&pa, "big", "edited here");
	let out = ended(&mut pass);
	assert!(out.contains("big") && out.contains("changed during the pass"), "{out}");
	assert_eq!(text(&pa, "big").as_deref(), Some("edited here"));
	let r = &a.sc_in(&pa, &["--json", "workspace", "sync", "b"]).json()[0];
	let copy = r["copies"]
		.as_array()
		.unwrap()
		.iter()
		.find(|c| c.as_str().unwrap().starts_with("big.conflict-b-"));
	let copy = copy.unwrap().as_str().unwrap();
	for d in [&pa, &pb] {
		assert_eq!(text(d, "big").as_deref(), Some("edited here"));
		assert_eq!(get(d, copy).map(|v| v[0]), Some(b'2'));
	}
	assert!(named(&pa, ".sc-ws-tmp-").is_empty() && named(&pb, ".sc-ws-tmp-").is_empty());
}

/// Its stdout and stderr, once it ended.
fn ended(b: &mut Bg) -> String {
	let mut s = String::new();
	b.0.stdout.take().unwrap().read_to_string(&mut s).unwrap();
	b.0.stderr.take().unwrap().read_to_string(&mut s).unwrap();
	b.0.wait().unwrap();
	s
}

#[test]
fn a_workspace_pass_is_refused_without_the_right_both_ways_and_for_other_folders() {
	let root = scratch();
	// b does not grant a `workspace`: a sees it and sends nothing.
	let (a, b) = pair(root.path(), "message,workspace", "message");
	let _stop = Stopping(vec![&a, &b]);
	b.start();
	a.start();
	sees(&a, "b", false);
	let (pa, pb) = (a.path("work/app"), b.path("work/app"));
	put(&pa, "f", "a");
	put(&pb, "f", "b");
	let o = a.sc_in(&pa, &["workspace", "sync", "b"]);
	assert!(
		o.code != Some(0)
			&& o.stderr
				.contains("b does not share workspaces with a: on b run: shared-compute peer allow a +workspace"),
		"{}",
		o.stderr
	);
	// Granted, but b's entry for a turns sandboxed: b stops serving a.
	let key = a
		.ok(&["join-line"])
		.stdout
		.split_whitespace()
		.nth(4)
		.unwrap()
		.to_string();
	let o = b.sc(&["peer", "add", "a", &key, "--allow", "message,workspace", "--sandbox"]);
	assert!(
		o.code != Some(0) && o.stderr.contains("refused for a sandboxed peer"),
		"{}",
		o.stderr
	);
	let p = Paths::from_home(&b.home);
	let mut c = Config::load(&p).unwrap();
	c.peers[0].allow.push(Permission::Workspace);
	c.peers[0].sandbox = true;
	c.save(&p).unwrap();
	b.ok(&["daemon", "--stop"]);
	b.start();
	sees(&a, "b", false);
	let o = a.sc_in(&pa, &["workspace", "status", "b"]);
	assert!(
		o.code != Some(0) && o.stderr.contains("does not share workspaces"),
		"{}",
		o.stderr
	);
	// A group member never gets it.
	b.ok(&["group", "create", "team"]);
	let o = b.sc(&[
		"peer",
		"add",
		"guest",
		&key,
		"--group",
		"team",
		"--allow",
		"message,workspace",
	]);
	assert!(
		o.code != Some(0) && o.stderr.contains("only for own peers outside groups"),
		"{}",
		o.stderr
	);

	// Granted both ways: other folders are refused on either side.
	b.ok(&["peer", "add", "a", &key, "--allow", "message,workspace"]);
	sees(&a, "b", true);
	for (d, url) in [(&pa, "alice/app"), (&pb, "alice/other")] {
		put(
			d,
			".git/config",
			format!("[remote \"origin\"]\n\turl = https://example.org/{url}.git\n"),
		);
	}
	let o = a.sc_in(&pa, &["workspace", "sync", "b"]);
	assert!(
		o.stdout.contains("holds another project (example.org/alice/other)"),
		"{}",
		o.stdout
	);
	assert_eq!(text(&pb, "f").as_deref(), Some("b"));
	put(&a.path("work/new"), "f", "a");
	let o = a.sc_in(&a.path("work/new"), &["workspace", "status", "b"]);
	assert!(
		o.stdout.contains("there is no folder ~/work/new here: make it first"),
		"{}",
		o.stdout
	);
	put(&a.path(".hidden/app"), "f", "a");
	let o = a.sc_in(&a.path(".hidden/app"), &["workspace", "status", "b"]);
	assert!(o.code != Some(0) && o.stderr.contains("hidden folder"), "{}", o.stderr);
	let o = a.sc_in(&a.home, &["workspace", "status", "b"]);
	assert!(
		o.code != Some(0) && o.stderr.contains("the home folder itself is no workspace"),
		"{}",
		o.stderr
	);
	let o = a.sc_in(&a.path("state"), &["workspace", "status", "b"]);
	assert!(
		o.code != Some(0) && o.stderr.contains("shared-compute's folder"),
		"{}",
		o.stderr
	);
}

/// A clone of one repository at `commit`.
fn clone(dir: &Path, commit: &str) {
	put(
		dir,
		".git/config",
		"[remote \"origin\"]\n\turl = https://example.org/alice/app.git\n",
	);
	put(dir, ".git/HEAD", "ref: refs/heads/main\n");
	put(dir, ".git/refs/heads/main", format!("{commit}\n"));
}

#[test]
fn the_hook_says_once_when_another_machine_holds_other_work() {
	let root = scratch();
	let (a, b) = pair(root.path(), "message,workspace", "message,workspace");
	let _stop = Stopping(vec![&a, &b]);
	b.start();
	a.start();
	sees(&a, "b", true);
	let (pa, pb) = (a.path("work/app"), b.path("work/app"));
	for d in [&pa, &pb] {
		clone(d, &"1".repeat(40));
		put(d, "src/main.rs", "fn main() {}");
	}
	let hook = |id: &str, event: &str| {
		let input = json!({"session_id": id, "cwd": pa.join("src"), "hook_event_name": event, "source": "startup"});
		let o = finish(a.command(&["hook", "claude", event], false), &input.to_string(), WAIT);
		assert_eq!(o.code, Some(0), "{}", o.stderr);
		o.stdout
	};
	// The line shows once: at the first event, or when the answer comes late, at the next.
	let lines = |id: &str| {
		let events = ["SessionStart", "UserPromptSubmit", "UserPromptSubmit"];
		let out: Vec<String> = events.iter().map(|e| hook(id, e)).collect();
		let shown: Vec<usize> = (0..3)
			.filter(|&i| out[i].contains("[shared-compute] b holds"))
			.collect();
		(shown, out.concat())
	};
	let (shown, out) = lines("equal");
	assert!(shown.is_empty(), "the same work on both: {out}");

	clone(&pb, &"2".repeat(40));
	put(&pb, "src/main.rs", "fn main() { b() }");
	put(&pb, "src/b.rs", "fn b() {}");
	let (shown, out) = lines("differs");
	assert!(shown.len() == 1 && shown[0] < 2, "{shown:?}: {out}");
	let want = json!(
		"[shared-compute] b holds other work for this project: 1 file changed there, 0 here, 1 on both (b at commit \
		 2222222, here 1111111). \"shared-compute workspace status b\" lists them; \"shared-compute workspace sync \
		 b\" brings both in step."
	)
	.to_string();
	assert!(out.contains(&want[1..want.len() - 1]), "{out}");
	assert_eq!(text(&pa, "src/b.rs"), None, "a hint moves nothing");
}

#[cfg(unix)]
#[test]
fn a_mirror_carries_edits_while_both_are_online_until_it_is_removed() {
	let root = scratch();
	let notices = root.path().join("notices.txt");
	let file = q(&notices.display().to_string());
	let (a, b) = pair_with(root.path(), "message,workspace", "message,workspace", |name, c| {
		c.workspace.interval_s = 1;
		if name == "a" {
			c.presence.source = "command".into();
			c.presence.idle_command = "echo 1000".into();
			c.notify.command = format!("printf '%s\\n' \"$SC_BODY\" >> {file}");
		}
	});
	let _stop = Stopping(vec![&a, &b]);
	b.start();
	a.start();
	sees(&a, "b", true);
	let (pa, pb) = (a.path("work/app"), b.path("work/app"));
	for (d, who) in [(&pa, "a"), (&pb, "b")] {
		put(d, "f", "one");
		put(d, "c.txt", format!("{who}'s"));
	}
	put(&pa, "src/x", "x");
	// A mirror whose first pass fails is not kept.
	put(&a.path("work/none"), "f", "a");
	let o = a.sc_in(&a.path("work/none"), &["workspace", "mirror", "b"]);
	assert!(o.stdout.contains("there is no folder ~/work/none here"), "{}", o.stdout);
	assert!(a.json(&["workspace", "ls"]).as_array().unwrap().is_empty());

	let o = a.sc_in(&pa, &["workspace", "mirror", "b"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert_eq!(text(&pb, "src/x").as_deref(), Some("x"));
	until("the notice of the conflict", || {
		std::fs::read_to_string(&notices).is_ok_and(|n| n.contains("1 file kept twice"))
	});
	let ls = a.ok(&["workspace", "ls"]).stdout;
	assert!(ls.contains(&format!("{} with b at ~/work/app: ", pa.display())), "{ls}");
	let doctor = a.sc(&["doctor"]).stdout;
	assert!(
		doctor.lines().any(|l| l.starts_with("ok") && l.contains("mirror")),
		"{doctor}"
	);

	// Edits go both ways within a few intervals.
	put(&pb, "f", "two");
	until("a to get b's edit", || text(&pa, "f").as_deref() == Some("two"));
	put(&pa, "g", "new");
	until("b to get a's new file", || text(&pb, "g").as_deref() == Some("new"));

	// One way: b's folder follows a's, b's own edit goes to its bin.
	a.ok(&["workspace", "ls"]);
	let o = a.sc_in(&pa, &["workspace", "mirror", "b", "--one-way"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	assert!(a.ok(&["workspace", "ls"]).stdout.contains("one way to b"));
	put(&pb, "f", "b's own");
	until("a's version back on b", || text(&pb, "f").as_deref() == Some("two"));
	let binned = named(&b.path("cache/workspace-bin"), "f");
	assert!(
		binned.iter().any(|p| std::fs::read_to_string(p).unwrap() == "b's own"),
		"{binned:?}"
	);
	assert_eq!(text(&pa, "f").as_deref(), Some("two"));

	// Removed: nothing moves any more.
	a.sc_in(&pa, &["workspace", "unmirror", "b"]);
	assert!(a.json(&["workspace", "ls"]).as_array().unwrap().is_empty());
	put(&pa, "h", "later");
	std::thread::sleep(Duration::from_secs(3));
	assert_eq!(text(&pb, "h"), None);
}

/// Sets node `n`'s shared folders and has its daemon re-read the config, with no restart.
fn share(n: &Node, other: &str, key: &str, folders: &[&str]) {
	let p = Paths::from_home(&n.home);
	let mut c = Config::load(&p).unwrap();
	c.workspace.folders = folders.iter().map(|f| f.to_string()).collect();
	c.save(&p).unwrap();
	n.ok(&["peer", "add", other, key, "--allow", "message,workspace"]);
}

#[test]
fn only_folders_in_the_list_take_part_and_a_reload_applies_a_change() {
	let root = scratch();
	let (a, b) = pair_with(root.path(), "message,workspace", "message,workspace", |name, c| {
		c.workspace.interval_s = 1;
		// a shares nothing at first; b shares only ~/other.
		c.workspace.folders = if name == "a" { vec![] } else { vec!["~/other".into()] };
	});
	let _stop = Stopping(vec![&a, &b]);
	b.start();
	a.start();
	sees(&a, "b", true);
	let key = |n: &Node| {
		n.ok(&["join-line"])
			.stdout
			.split_whitespace()
			.nth(4)
			.unwrap()
			.to_string()
	};
	let (ka, kb) = (key(&a), key(&b));
	let (pa, pb) = (a.path("work/app"), b.path("work/app"));
	put(&pa, "f", "a");
	put(&pb, "f", "b");

	// The starting side refuses, and says which command to run.
	let o = a.sc_in(&pa, &["workspace", "status", "b"]);
	assert!(
		o.code != Some(0)
			&& o.stderr.contains("workspace folders (none)")
			&& o.stderr.contains("shared-compute config set workspace.folders"),
		"{}",
		o.stderr
	);
	assert!(a.ok(&["doctor"]).stdout.contains("workspaces"), "doctor shows the list");
	assert!(a.ok(&["workspace", "ls"]).stderr.contains("shared folders: none"));

	// The serving side refuses, and a shows its text as one line.
	share(&a, "b", &kb, &["~"]);
	let o = a.sc_in(&pa, &["workspace", "status", "b"]);
	assert!(
		o.stdout
			.contains("~/work/app is not in this node's workspace folders (~/other)"),
		"{}{}",
		o.stdout,
		o.stderr
	);
	assert_eq!(text(&pb, "f").as_deref(), Some("b"));
	assert!(a.ok(&["workspace", "ls"]).stderr.contains("shared folders: ~"));

	// A hidden folder stays refused, whatever the list says.
	share(&b, "a", &ka, &["~"]);
	put(&a.path(".hidden/app"), "f", "a");
	let o = a.sc_in(&a.path(".hidden/app"), &["workspace", "status", "b"]);
	assert!(o.code != Some(0) && o.stderr.contains("hidden folder"), "{}", o.stderr);

	// A mirror runs, then stops when its folder leaves the list on either side, and runs again when it is back.
	let o = a.sc_in(&pa, &["workspace", "mirror", "b"]);
	assert_eq!(o.code, Some(0), "{}{}", o.stdout, o.stderr);
	put(&pa, "g", "one");
	until("b to get g", || text(&pb, "g").as_deref() == Some("one"));
	let mut kept = "one".to_string();
	for (n, other, key, who) in [(&b, "a", &ka, "b"), (&a, "b", &kb, "a")] {
		share(n, other, key, &["~/other"]);
		until(&format!("the mirror to stop after {who} dropped it"), || {
			a.ok(&["workspace", "ls"])
				.stdout
				.contains("workspace folders (~/other)")
		});
		put(&pa, "g", format!("changed after {who}"));
		std::thread::sleep(Duration::from_secs(3));
		assert_eq!(text(&pb, "g"), Some(kept), "nothing moves after {who} dropped it");
		kept = format!("changed after {who}");
		share(n, other, key, &["~"]);
		until(&format!("the mirror to run again after {who} added it"), || {
			text(&pb, "g").as_deref() == Some(&kept)
		});
	}
}
