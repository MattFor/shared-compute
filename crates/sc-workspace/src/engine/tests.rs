use super::*;

/// A file whose content is `n` (0: absent).
fn entry(path: &str, n: u8) -> Option<FileEntry> {
	(n > 0).then(|| FileEntry {
		path: path.into(),
		hash: vec![n; 32],
		size: u64::from(n),
		mode: 0o644,
		link: None,
	})
}

fn files(path: &str, n: u8) -> Files {
	entry(path, n).map(|e| (path.to_string(), e)).into_iter().collect()
}

fn base(path: &str, n: u8) -> Base {
	entry(path, n)
		.map(|e| (path.to_string(), Have::of(&e)))
		.into_iter()
		.collect()
}

fn name(p: &str) -> String {
	conflict_name(p, "far", "20261212-120000")
}

fn plan_one(b: u8, l: u8, r: u8, one_way: bool) -> Plan {
	plan(
		&base("f", b),
		&files("f", l),
		&files("f", r),
		&BTreeSet::new(),
		one_way,
		100,
		&name,
	)
}

/// Every row of DESIGN.md's table (Workspaces, The engine): base, here, there (0: absent), then what two ways and
/// one way do.
#[test]
fn every_row_of_the_table() {
	let h = |n: u8| entry("f", n).map(|e| Have::of(&e));
	let pull = |n: u8, expect: u8| Op::Pull {
		entry: entry("f", n).unwrap(),
		expect: h(expect),
	};
	let push = |n: u8, expect: u8, bin: bool| Op::Push {
		entry: entry("f", n).unwrap(),
		expect: h(expect),
		bin,
	};
	let rm_here = |n: u8| Op::RemoveHere {
		path: "f".into(),
		expect: h(n).unwrap(),
	};
	let rm_there = |n: u8| Op::RemoveThere {
		path: "f".into(),
		expect: h(n).unwrap(),
	};
	let conflict = |l: u8, r: u8| Op::Conflict {
		here: entry("f", l).unwrap(),
		there: entry("f", r).unwrap(),
		name: name("f"),
	};
	type Row = (&'static str, (u8, u8, u8), Option<Op>, Option<Op>);
	let rows: Vec<Row> = vec![
		("in step", (1, 1, 1), None, None),
		("equal on both, whatever the base", (1, 2, 2), None, None),
		("new on both, equal", (0, 2, 2), None, None),
		("deleted on both", (1, 0, 0), None, None),
		(
			"changed here only",
			(1, 2, 1),
			Some(push(2, 1, false)),
			Some(push(2, 1, false)),
		),
		(
			"changed there only",
			(1, 1, 2),
			Some(pull(2, 1)),
			Some(push(1, 2, true)),
		),
		("new here", (0, 2, 0), Some(push(2, 0, false)), Some(push(2, 0, false))),
		("new there", (0, 0, 2), Some(pull(2, 0)), Some(rm_there(2))),
		(
			"deleted here, unchanged there",
			(1, 0, 1),
			Some(rm_there(1)),
			Some(rm_there(1)),
		),
		(
			"deleted there, unchanged here",
			(1, 1, 0),
			Some(rm_here(1)),
			Some(push(1, 0, false)),
		),
		(
			"deleted here, changed there",
			(1, 0, 2),
			Some(pull(2, 0)),
			Some(rm_there(2)),
		),
		(
			"changed here, deleted there",
			(1, 2, 0),
			Some(push(2, 0, false)),
			Some(push(2, 0, false)),
		),
		(
			"changed on both",
			(1, 2, 3),
			Some(conflict(2, 3)),
			Some(push(2, 3, true)),
		),
		(
			"new on both, different",
			(0, 2, 3),
			Some(conflict(2, 3)),
			Some(push(2, 3, true)),
		),
	];
	for (what, (b, l, r), two, one) in rows {
		assert_eq!(
			plan_one(b, l, r, false).ops,
			two.into_iter().collect::<Vec<_>>(),
			"two ways: {what}"
		);
		assert_eq!(
			plan_one(b, l, r, true).ops,
			one.into_iter().collect::<Vec<_>>(),
			"one way: {what}"
		);
	}
}

#[test]
fn a_link_is_its_target() {
	let link = |t: &str| FileEntry {
		path: "l".into(),
		hash: vec![0; 32],
		link: Some(t.into()),
		..Default::default()
	};
	let one = |e: FileEntry| -> Files { [("l".to_string(), e)].into() };
	let b: Base = [("l".to_string(), Have::of(&link("a")))].into();
	let p = plan(&b, &one(link("a")), &one(link("b")), &BTreeSet::new(), false, 9, &name);
	assert_eq!(
		p.ops,
		vec![Op::Pull {
			entry: link("b"),
			expect: Some(Have::of(&link("a")))
		}]
	);
}

#[test]
fn a_skipped_path_is_never_touched() {
	// Over a cap here: it looks deleted here, but the far copy must stay.
	let skip: BTreeSet<String> = ["f".to_string()].into();
	let p = plan(&base("f", 1), &files("f", 0), &files("f", 1), &skip, false, 9, &name);
	assert!(p.ops.is_empty(), "{p:?}");
	let after = base_after(
		&base("f", 1),
		&files("f", 0),
		&files("f", 1),
		&skip,
		&[],
		&BTreeSet::new(),
	);
	assert_eq!(after, base("f", 1), "a skipped path keeps its base");
}

#[test]
fn conflicts_are_capped_and_never_overwrite_a_copy() {
	let mut here = Files::new();
	let mut there = Files::new();
	for p in ["a", "b", "c"] {
		here.extend(files(p, 2));
		there.extend(files(p, 3));
	}
	let p = plan(&Base::new(), &here, &there, &BTreeSet::new(), false, 2, &name);
	assert_eq!(p.ops.len(), 2);
	assert_eq!(p.skipped, vec!["c: more than 2 conflicts in one pass".to_string()]);

	there.extend(files(&name("a"), 4));
	let p = plan(&Base::new(), &here, &there, &BTreeSet::new(), false, 9, &name);
	assert!(p.skipped[0].starts_with("a: its conflict copy"), "{p:?}");
	assert!(
		p.ops
			.iter()
			.any(|o| matches!(o, Op::Pull { entry, .. } if entry.path == name("a")))
	);
}

#[test]
fn conflict_names_keep_the_extension() {
	assert_eq!(conflict_name("a/b.txt", "laptop", "S"), "a/b.conflict-laptop-S.txt");
	assert_eq!(conflict_name("Makefile", "laptop", "S"), "Makefile.conflict-laptop-S");
	assert_eq!(conflict_name("d/.env", "laptop", "S"), "d/.env.conflict-laptop-S");
	assert!(is_conflict_copy("a/b.conflict-laptop-S.txt") && !is_conflict_copy("a.conflict-x/b"));
}

#[test]
fn caps_skip_big_files_and_refuse_big_folders() {
	let cfg = WorkspaceConfig {
		max_file_mb: 1,
		max_files: 3,
		max_total_mb: 2,
		..Default::default()
	};
	let f = |p: &str, mb: u64| FileEntry {
		path: p.into(),
		size: mb << 20,
		..Default::default()
	};
	let (kept, skipped) = cap(vec![f("a", 1), f("big", 2)], &cfg, "this").unwrap();
	assert_eq!((kept.len(), skipped), (1, vec!["big".to_string()]));
	let e = cap(vec![f("a", 0), f("b", 0), f("c", 0), f("d", 0)], &cfg, "this").unwrap_err();
	assert!(e.to_string().contains("max_files"), "{e}");
	let e = cap(vec![f("a", 1), f("b", 1), f("c", 1)], &cfg, "laptop's").unwrap_err();
	assert!(e.to_string().contains("laptop's folder holds 3 MB"), "{e}");
}

/// Both sides and their bins as a pass changes them: an operation applies only where its target still holds
/// `expect`, as the real writes do.
#[derive(Clone, Debug, Default)]
struct World {
	here: BTreeMap<String, Have>,
	there: BTreeMap<String, Have>,
	bins: Vec<Have>,
}

impl World {
	fn files(m: &BTreeMap<String, Have>) -> Files {
		m.iter()
			.map(|(p, h)| {
				(
					p.clone(),
					FileEntry {
						path: p.clone(),
						hash: h.hash.clone(),
						size: 1,
						mode: 0o644,
						link: h.link.clone(),
					},
				)
			})
			.collect()
	}

	/// Apply `op`; false when a target no longer holds what it expects.
	fn apply(&mut self, op: &Op) -> bool {
		fn put(
			m: &mut BTreeMap<String, Have>,
			p: &str,
			expect: &Option<Have>,
			h: Have,
			bins: &mut Vec<Have>,
			bin: bool,
		) -> bool {
			if m.get(p) != expect.as_ref() {
				return false;
			}
			if let Some(old) = m.insert(p.into(), h).filter(|_| bin) {
				bins.push(old);
			}
			true
		}
		// A copy reads its source again and sends it only while it holds what the plan saw.
		match op {
			Op::Pull { entry, expect } => {
				self.there.get(&entry.path) == Some(&Have::of(entry))
					&& put(
						&mut self.here,
						&entry.path,
						expect,
						Have::of(entry),
						&mut self.bins,
						false,
					)
			}
			Op::Push { entry, expect, bin } => {
				self.here.get(&entry.path) == Some(&Have::of(entry))
					&& put(
						&mut self.there,
						&entry.path,
						expect,
						Have::of(entry),
						&mut self.bins,
						*bin,
					)
			}
			Op::RemoveHere { path, expect } | Op::RemoveThere { path, expect } => {
				let m = if matches!(op, Op::RemoveHere { .. }) {
					&mut self.here
				} else {
					&mut self.there
				};
				if m.get(path) != Some(expect) {
					return false;
				}
				self.bins.extend(m.remove(path));
				true
			}
			Op::Conflict { here, there, name } => {
				let (h, t) = (Have::of(here), Have::of(there));
				if self.here.get(&here.path) != Some(&h)
					|| self.there.get(&here.path) != Some(&t)
					|| self.here.contains_key(name)
					|| self.there.contains_key(name)
				{
					return false;
				}
				self.here.insert(name.clone(), t.clone());
				self.there.insert(name.clone(), t);
				self.there.insert(here.path.clone(), h);
				true
			}
		}
	}

	/// One pass; `stop` operations are lost (a kill), and `edit` runs after the plan, before the writes.
	fn pass(&mut self, base: &Base, one_way: bool, stop: usize, edit: &dyn Fn(&mut Self)) -> Base {
		let (l, r) = (Self::files(&self.here), Self::files(&self.there));
		let p = plan(base, &l, &r, &BTreeSet::new(), one_way, 100, &name);
		edit(self);
		let mut done = BTreeSet::new();
		for op in p.ops.iter().skip(stop) {
			if self.apply(op) {
				done.insert(op.path().to_string());
			}
		}
		base_after(base, &l, &r, &BTreeSet::new(), &p.ops, &done)
	}

	fn has(&self, h: &Have) -> bool {
		self.here
			.values()
			.chain(self.there.values())
			.chain(&self.bins)
			.any(|x| x == h)
	}
}

fn have(n: u8) -> Have {
	Have {
		hash: vec![n; 32],
		link: None,
	}
}

/// Every combination of base, here and there for two paths, with a pass that stops before its first operation
/// or after it, and an edit made during it: work is never lost (every version that is not its path's base
/// survives on a side or in a bin), and further passes bring both sides in step.
#[test]
fn a_pass_never_loses_work_and_resumes() {
	let states = [0u8, 1, 2, 3];
	let mut runs = 0;
	for one_way in [false, true] {
		for code in 0..states.len().pow(6) {
			let mut c = code;
			let mut digit = || {
				let d = states[c % 4];
				c /= 4;
				d
			};
			let mut w = World::default();
			let mut b = Base::new();
			for path in ["x", "y"] {
				let (bv, lv, rv) = (digit(), digit(), digit());
				if bv > 0 {
					b.insert(path.into(), have(bv));
				}
				if lv > 0 {
					w.here.insert(path.into(), have(lv));
				}
				if rv > 0 {
					w.there.insert(path.into(), have(rv));
				}
			}
			for (stop, edit) in [(0, false), (1, false), (0, true)] {
				let mut w = w.clone();
				let edited = have(9);
				let touch = |w: &mut World| {
					if edit {
						w.here.insert("x".into(), edited.clone());
					}
				};
				// What the sides hold once the person's edit replaced its old version, less what both sides
				// held in common when the pass began (its base, or a version on both).
				let mut seen = w.clone();
				touch(&mut seen);
				let common = |p: &String, h: &Have| {
					b.get(p) == Some(h) || (w.here.get(p) == Some(h) && w.there.get(p) == Some(h))
				};
				let mut keep: Vec<Have> = Vec::new();
				for m in [&seen.here, &seen.there] {
					keep.extend(m.iter().filter(|(p, h)| !common(p, h)).map(|(_, h)| h.clone()));
				}
				let mut base = w.pass(&b, one_way, stop, &touch);
				for _ in 0..3 {
					base = w.pass(&base, one_way, 0, &|_| {});
				}
				assert_eq!(
					w.here, w.there,
					"one way {one_way}, case {code}, stop {stop}, edit {edit}: {w:?}"
				);
				for h in &keep {
					assert!(
						w.has(h),
						"one way {one_way}, case {code}, stop {stop}, edit {edit}: lost {h:?}: {w:?}"
					);
				}
				assert!(
					w.pass(&base, one_way, 0, &|_| {}) == base,
					"one way {one_way}, case {code}: a pass after the last finds nothing new"
				);
				runs += 1;
			}
		}
	}
	assert_eq!(runs, 2 * 4096 * 3);
}
