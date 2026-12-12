use super::{Config, Paths, is_name};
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

	fn unicode(&mut self) -> String {
		(0..64)
			.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
			.collect()
	}

	fn mutations(&mut self, seed: &str) -> Vec<String> {
		let mut out = vec![self.unicode(), String::new()];
		for _ in 0..24 {
			let mut value = seed.to_string();
			match self.next() % 3 {
				0 if !value.is_empty() => {
					let at = self.next() as usize % value.chars().count();
					let start = value.char_indices().nth(at).unwrap().0;
					let end = value.char_indices().nth(at + 1).map_or(value.len(), |(i, _)| i);
					value.replace_range(start..end, "x");
				}
				1 => {
					let at = self.next() as usize % (value.chars().count() + 1);
					value.truncate(value.char_indices().nth(at).map_or(value.len(), |(i, _)| i));
				}
				_ => value.push_str(&self.unicode()),
			}
			out.push(value);
		}
		out
	}
}

fn no_panic<T>(f: impl FnOnce() -> T) -> T {
	catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| panic!("config reader panicked"))
}

#[test]
fn toml_parse_validate_names_and_text_cleaners_handle_hostile_unicode() {
	let mut rng = Rng(0xa076_1d64_78bd_642f);
	let seed = r#"
name = "node"
[[peer]]
name = "peer"
key = "mldsa87-ed448:AA=="
[[group]]
name = "team"
[jobs]
max_jobs = 2
"#;
	for text in rng.mutations(seed) {
		if let Ok(c) = no_panic(|| Config::parse(&text)) {
			assert!(is_name(&c.name));
			assert!(no_panic(|| c.validate()).is_ok());
		}
	}
	for _ in 0..128 {
		let name = rng.unicode();
		let _ = no_panic(|| is_name(&name));
		let _ = no_panic(|| {
			Config {
				name,
				..Config::default()
			}
			.validate()
		});
		let text = rng.unicode();
		let one = no_panic(|| super::text::one_line(&text, 32));
		assert!(one.chars().count() <= 32);
		assert!(!one.chars().any(super::text::is_hidden));
		let lines = no_panic(|| super::text::plain_lines(&text));
		assert!(
			!lines
				.chars()
				.any(|c| super::text::is_hidden(c) && !matches!(c, '\n' | '\t'))
		);
		let _ = no_panic(|| text.chars().any(super::text::is_hidden));
	}
}

#[test]
fn peer_table_edits_refuse_or_safely_process_hostile_toml() {
	let mut rng = Rng(0xe703_7ed1_a0b4_28db);
	let seed = "name = \"node\"\n[[peer]]\nname = \"peer\"\nkey = \"bad\"\n";
	for text in rng.mutations(seed) {
		let d = tempfile::tempdir().unwrap();
		let paths = Paths::from_home(d.path());
		std::fs::create_dir_all(&paths.config_dir).unwrap();
		std::fs::write(paths.config_file(), &text).unwrap();
		let _ = no_panic(|| Config::remove_peer(&paths, "peer"));
	}
}
