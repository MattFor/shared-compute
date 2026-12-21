use super::{
	Files, ProcInfo, adapters, antigravity_session, claude_session, codex_session, copilot_session, cursor_session,
	vibe_session,
};
use sc_proto::api::Pane;
use serde_json::{Value, json};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;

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

	fn bytes(&mut self, n: usize) -> Vec<u8> {
		(0..n).map(|_| self.next() as u8).collect()
	}

	fn text(&mut self, n: usize) -> String {
		(0..n)
			.map(|_| char::from_u32((self.next() % 0x11_0000) as u32).unwrap_or('\u{fffd}'))
			.collect()
	}

	fn mutate(&mut self, seed: &[u8]) -> Vec<Vec<u8>> {
		let len = (self.next() as usize) % 512;
		let mut out = vec![self.bytes(len)];
		for _ in 0..8 {
			let mut b = seed.to_vec();
			if b.is_empty() {
				out.push(b);
				continue;
			}
			match self.next() % 3 {
				0 => {
					let at = self.next() as usize % b.len();
					let bit = self.next() % 8;
					b[at] ^= 1 << bit;
				}
				1 => b.truncate(self.next() as usize % b.len()),
				_ => b.extend_from_within(..),
			}
			out.push(b);
		}
		out
	}
}

fn no_panic<T>(f: impl FnOnce() -> T) -> T {
	catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| panic!("agent input parser panicked"))
}

#[test]
fn all_agent_hook_json_decoders_handle_random_and_mutated_inputs() {
	let mut rng = Rng(0x3c6e_f372_fe94_f82b);
	for adapter in adapters() {
		for _ in 0..32 {
			let cwd_len = (rng.next() % 64) as usize;
			let value = json!({
				"session_id":"session",
				"conversationId":"conversation",
				"sessionId":"session",
				"id":"id",
				"cwd":rng.text(cwd_len),
				"workspace_roots":[rng.text(16)],
				"workspacePaths":[rng.text(16)]
			});
			let bytes = serde_json::to_vec(&value).unwrap();
			for sample in rng.mutate(&bytes) {
				let parsed = serde_json::from_slice::<Value>(&sample).unwrap_or(Value::Null);
				if let Some(session) = no_panic(|| adapter.hook_session("SessionStart", &parsed)) {
					assert_eq!(session.agent, adapter.name());
					assert!(!session.id.is_empty());
				}
			}
			let _ = no_panic(|| adapter.hook_session("UserPromptSubmit", &Value::String(rng.text(128))));
		}
	}
}

#[test]
fn session_records_yaml_and_rollout_first_lines_handle_hostile_content() {
	let mut rng = Rng(0xbb67_ae85_84ca_a73b);
	let home_dir = tempfile::tempdir().unwrap();
	let home = home_dir.path();
	let proc = ProcInfo {
		pid: 42,
		cmdline: "codex".into(),
		cwd: PathBuf::from("/work/project"),
		..Default::default()
	};
	let claude_file = home.join(".claude/sessions/42.json");
	let codex_file = home.join(".codex/sessions/2026/12/12/rollout-hostile.jsonl");
	let copilot_file = home.join(".copilot/session-state/s/workspace.yaml");
	let cursor_file = home.join(".cursor/chats/hash/chat/meta.json");
	let vibe_active = home.join(".vibe/logs/session/active/lease.lock.json");
	let vibe_meta = home.join(".vibe/logs/session/unified/session/meta.json");
	let antigravity = home.join(".gemini/antigravity-cli/history.jsonl");
	for p in [
		&claude_file,
		&codex_file,
		&copilot_file,
		&cursor_file,
		&vibe_active,
		&vibe_meta,
		&antigravity,
	] {
		std::fs::create_dir_all(p.parent().unwrap()).unwrap();
	}
	let examples = [
		(
			&claude_file,
			br#"{"sessionId":"s","cwd":"/work/project","startedAt":1}"#.as_slice(),
		),
		(
			&codex_file,
			br#"{"type":"session_meta","payload":{"id":"s","cwd":"/work/project"}}"#.as_slice(),
		),
		(&copilot_file, b"id: s\ncwd: /work/project\n".as_slice()),
		(&cursor_file, br#"{"cwd":"/work/project","updatedAtMs":1}"#.as_slice()),
		(&vibe_active, br#"{"process_id":42,"session_id":"session"}"#.as_slice()),
		(
			&vibe_meta,
			br#"{"environment":{"working_directory":"/work/project"}}"#.as_slice(),
		),
		(
			&antigravity,
			br#"{"conversationId":"s","workspace":"/work/project"}"#.as_slice(),
		),
	];
	for (path, valid) in examples {
		for bytes in rng.mutate(valid) {
			let text = String::from_utf8_lossy(&bytes);
			std::fs::write(path, text.as_bytes()).unwrap();
			let _ = no_panic(|| claude_session(&Files::new(home), &proc));
			let _ = no_panic(|| codex_session(&Files::new(home), &proc));
			let _ = no_panic(|| copilot_session(&Files::new(home), &proc));
			let _ = no_panic(|| cursor_session(&Files::new(home), &proc));
			let _ = no_panic(|| vibe_session(&Files::new(home), &proc));
			let _ = no_panic(|| antigravity_session(&Files::new(home), &proc));
			let _ = no_panic(|| super::yaml_str(&text, "id"));
		}
	}
	let oversized_line = format!(
		"{{\"type\":\"session_meta\",\"payload\":{{\"id\":\"x\",\"cwd\":\"{}\"}}}}\n",
		"x".repeat(8 << 20)
	);
	std::fs::write(&codex_file, oversized_line).unwrap();
	assert!(no_panic(|| codex_session(&Files::new(home), &proc)).is_none());
}

#[test]
fn pane_environment_parser_handles_hostile_unicode() {
	let mut rng = Rng(0x5be0_cd19_137e_2179);
	for _ in 0..256 {
		let tmux_len = (rng.next() % 4200) as usize;
		let pane_len = (rng.next() % 32) as usize;
		let tmux = rng.text(tmux_len);
		let pane = rng.text(pane_len);
		if let Some(parsed) = no_panic(|| Pane::from_env(&tmux, &pane)) {
			assert!(parsed.socket.starts_with('/') && parsed.socket.len() <= 4096);
			assert!(parsed.pane.starts_with('%'));
			assert!(parsed.pane[1..].bytes().all(|b| b.is_ascii_digit()));
		}
	}
	let _ = no_panic(|| Pane::from_env("/tmp/tmux,1,2", "%123"));
}
