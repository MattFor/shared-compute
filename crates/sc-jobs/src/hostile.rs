use crate::KeptRules;
use crate::fsx::{HashCache, check_link, check_rel};
use crate::manifest;
use sc_proto::FileEntry;
use std::panic::{AssertUnwindSafe, catch_unwind};

struct Rng(u64);

impl Rng {
	fn next(&mut self) -> u64 {
		let mut x = self.0;
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		self.0 = x;
		x
	}

	fn word(&mut self) -> String {
		(0..32)
			.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
			.collect()
	}

	fn cases(&mut self, seed: &str) -> Vec<String> {
		let mut out = vec![self.word(), String::new(), "a/../b".into(), "x".repeat(4097)];
		for _ in 0..64 {
			let mut s = seed.to_string();
			match self.next() % 4 {
				0 => s.push_str(&self.word()),
				1 if !s.is_empty() => s.truncate(self.next() as usize % s.len()),
				2 => s.push('\0'),
				_ => s.extend(std::iter::repeat_n('/', (self.next() % 16) as usize)),
			}
			out.push(s);
		}
		out
	}
}

fn no_panic<T>(f: impl FnOnce() -> T) -> T {
	catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| panic!("job input parser panicked"))
}

#[test]
fn manifest_paths_links_and_artefact_names_reject_or_preserve_hostile_values() {
	let mut rng = Rng(0x1319_8a2e_0370_7344);
	let rules = KeptRules {
		outputs: vec!["**".into()],
		return_changed: true,
		no_inputs: true,
	};
	let root = tempfile::tempdir().unwrap();
	let globs = rules.globs().unwrap();
	for path in rng.cases("src/file.txt") {
		let _ = no_panic(|| check_rel(&path));
		let _ = no_panic(|| check_link(&path, "../target"));
		let entry = FileEntry {
			path,
			hash: vec![0; 32],
			size: 1,
			mode: u32::MAX,
			link: None,
		};
		let _ = no_panic(|| rules.check(&globs, root.path(), &entry, true));
	}
	for target in rng.cases("folder/target") {
		let _ = no_panic(|| check_link("folder/link", &target));
	}
}

#[test]
fn ignore_rules_parse_mutated_patterns_without_panicking() {
	let mut rng = Rng(0xa409_3822_299f_31d0);
	let d = tempfile::tempdir().unwrap();
	std::fs::write(d.path().join("entry"), "data").unwrap();
	let mut cache = HashCache::memory();
	for pattern in rng.cases("*.tmp") {
		std::fs::write(d.path().join(".gitignore"), pattern).unwrap();
		let result = no_panic(|| manifest::walk(d.path(), true, &|_| true, &mut cache));
		assert!(result.is_ok());
	}
	let huge_pattern = format!("{}[", "x".repeat(1 << 20));
	std::fs::write(d.path().join(".shared-compute-ignore"), huge_pattern).unwrap();
	assert!(no_panic(|| manifest::build(d.path(), &d.path().join("hashes.jsonl"))).is_ok());
}
