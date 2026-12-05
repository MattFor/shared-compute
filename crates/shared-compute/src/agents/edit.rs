//! Careful edits of other programs' config files: parse first and refuse what does not parse, keep everything that
//! is there in its order, write through a temporary file and a rename, keep the mode, keep the last backups.

use anyhow::{Context, Result, bail};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{Serialize, SerializeMap, SerializeSeq, Serializer};
use std::path::{Path, PathBuf};

/// A JSON value that keeps object keys in file order (`serde_json::Value` sorts them) and refuses duplicate keys
/// (which `serde_json::Value` would silently drop) when parsed.
#[derive(Clone, Debug, PartialEq)]
pub enum Json {
	/// `null`.
	Null,
	/// `true` or `false`.
	Bool(bool),
	/// A number.
	Num(serde_json::Number),
	/// A string.
	Str(String),
	/// A list.
	Arr(Vec<Json>),
	/// An object, its members in order.
	Obj(Vec<(String, Json)>),
}

impl Json {
	/// An object of these members, in this order.
	pub fn obj<const N: usize>(members: [(&str, Json); N]) -> Self {
		Json::Obj(members.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
	}

	/// The member `k` of an object.
	pub fn get(&self, k: &str) -> Option<&Json> {
		match self {
			Json::Obj(m) => m.iter().find(|(n, _)| n == k).map(|(_, v)| v),
			_ => None,
		}
	}

	/// The members of an object.
	pub fn as_obj_mut(&mut self) -> Option<&mut Vec<(String, Json)>> {
		match self {
			Json::Obj(m) => Some(m),
			_ => None,
		}
	}

	/// The items of a list.
	pub fn as_arr_mut(&mut self) -> Option<&mut Vec<Json>> {
		match self {
			Json::Arr(a) => Some(a),
			_ => None,
		}
	}

	/// The text of a string.
	pub fn as_str(&self) -> Option<&str> {
		match self {
			Json::Str(s) => Some(s),
			_ => None,
		}
	}

	/// The keys of an object, in order.
	#[cfg(test)]
	pub fn keys(&self) -> Vec<&str> {
		match self {
			Json::Obj(m) => m.iter().map(|(k, _)| k.as_str()).collect(),
			_ => vec![],
		}
	}
}

/// The member `k` of `members`, appended as `make()` when missing.
pub fn member<'a>(members: &'a mut Vec<(String, Json)>, k: &str, make: impl FnOnce() -> Json) -> &'a mut Json {
	let i = match members.iter().position(|(n, _)| n == k) {
		Some(i) => i,
		None => {
			members.push((k.to_string(), make()));
			members.len() - 1
		}
	};
	&mut members[i].1
}

impl From<&str> for Json {
	fn from(s: &str) -> Self {
		Json::Str(s.to_string())
	}
}

impl From<String> for Json {
	fn from(s: String) -> Self {
		Json::Str(s)
	}
}

impl From<u32> for Json {
	fn from(n: u32) -> Self {
		Json::Num(n.into())
	}
}

impl Serialize for Json {
	fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
		match self {
			Json::Null => s.serialize_unit(),
			Json::Bool(b) => s.serialize_bool(*b),
			Json::Num(n) => n.serialize(s),
			Json::Str(t) => s.serialize_str(t),
			Json::Arr(a) => {
				let mut seq = s.serialize_seq(Some(a.len()))?;
				for v in a {
					seq.serialize_element(v)?;
				}
				seq.end()
			}
			Json::Obj(m) => {
				let mut map = s.serialize_map(Some(m.len()))?;
				for (k, v) in m {
					map.serialize_entry(k, v)?;
				}
				map.end()
			}
		}
	}
}

impl<'de> Deserialize<'de> for Json {
	fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
		d.deserialize_any(JsonVisitor)
	}
}

struct JsonVisitor;

impl<'de> Visitor<'de> for JsonVisitor {
	type Value = Json;

	fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
		f.write_str("any JSON value")
	}

	fn visit_bool<E>(self, b: bool) -> Result<Json, E> {
		Ok(Json::Bool(b))
	}

	fn visit_i64<E>(self, n: i64) -> Result<Json, E> {
		Ok(Json::Num(n.into()))
	}

	fn visit_u64<E>(self, n: u64) -> Result<Json, E> {
		Ok(Json::Num(n.into()))
	}

	fn visit_f64<E: de::Error>(self, n: f64) -> Result<Json, E> {
		serde_json::Number::from_f64(n)
			.map(Json::Num)
			.ok_or_else(|| E::custom("a number JSON cannot hold"))
	}

	fn visit_str<E>(self, s: &str) -> Result<Json, E> {
		Ok(Json::Str(s.to_string()))
	}

	fn visit_string<E>(self, s: String) -> Result<Json, E> {
		Ok(Json::Str(s))
	}

	fn visit_unit<E>(self) -> Result<Json, E> {
		Ok(Json::Null)
	}

	fn visit_seq<A: SeqAccess<'de>>(self, mut s: A) -> Result<Json, A::Error> {
		let mut items = Vec::new();
		while let Some(v) = s.next_element()? {
			items.push(v);
		}
		Ok(Json::Arr(items))
	}

	fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> Result<Json, A::Error> {
		let mut members: Vec<(String, Json)> = Vec::new();
		let mut seen = std::collections::HashSet::new();
		while let Some(k) = m.next_key::<String>()? {
			if !seen.insert(k.clone()) {
				return Err(de::Error::custom(format!("duplicate key {k:?}")));
			}
			members.push((k, m.next_value()?));
		}
		Ok(Json::Obj(members))
	}
}

/// A parsed config file.
pub enum Doc {
	/// Strict JSON (no comments, no trailing commas, no duplicate keys).
	Json(Json),
	/// TOML, comments and layout kept.
	Toml(toml_edit::DocumentMut),
}

/// The formats `integrate` edits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format {
	/// JSON.
	Json,
	/// TOML.
	Toml,
}

impl Doc {
	/// An empty document: what a missing file reads as.
	pub fn empty(f: Format) -> Self {
		match f {
			Format::Json => Doc::Json(Json::Obj(vec![])),
			Format::Toml => Doc::Toml(toml_edit::DocumentMut::new()),
		}
	}

	/// Parse `text`; blank text is an empty document. JSON with comments, trailing commas or duplicate keys is
	/// refused: rewriting it would lose something.
	pub fn parse(f: Format, text: &str) -> Result<Self> {
		if text.trim().is_empty() {
			return Ok(Self::empty(f));
		}
		match f {
			Format::Json => {
				let v: Json = serde_json::from_str(text)?;
				if !matches!(v, Json::Obj(_)) {
					bail!("the top level is not an object");
				}
				Ok(Doc::Json(v))
			}
			Format::Toml => Ok(Doc::Toml(text.parse()?)),
		}
	}

	/// The document as text, laid out like `old` (its indent and line ends; a final newline as `old` has one).
	pub fn render(&self, old: &str) -> Result<String> {
		let mut out = match self {
			Doc::Json(v) => {
				let indent = json_indent(old);
				let mut buf = Vec::new();
				let fmt = serde_json::ser::PrettyFormatter::with_indent(indent.as_bytes());
				let mut ser = serde_json::Serializer::with_formatter(&mut buf, fmt);
				v.serialize(&mut ser)?;
				let mut s = String::from_utf8(buf)?;
				if old.trim().is_empty() || old.ends_with('\n') {
					s.push('\n');
				}
				if old.contains("\r\n") {
					s = s.replace('\n', "\r\n");
				}
				s
			}
			Doc::Toml(d) => d.to_string(),
		};
		if out.trim().is_empty() {
			out.clear();
		}
		Ok(out)
	}
}

/// The number literals of a JSON text (outside strings), with how often each occurs.
fn numbers(text: &str) -> std::collections::HashMap<&str, usize> {
	let mut out = std::collections::HashMap::new();
	let b = text.as_bytes();
	let (mut i, mut in_str) = (0, false);
	while i < b.len() {
		let c = b[i];
		if in_str {
			match c {
				b'\\' => i += 1,
				b'"' => in_str = false,
				_ => {}
			}
			i += 1;
		} else if c == b'"' {
			in_str = true;
			i += 1;
		} else if c == b'-' || c.is_ascii_digit() {
			let start = i;
			while i < b.len() && (b[i].is_ascii_digit() || b"+-.eE".contains(&b[i])) {
				i += 1;
			}
			*out.entry(&text[start..i]).or_insert(0) += 1;
		} else {
			i += 1;
		}
	}
	out
}

/// Whether every number of JSON text `old` is written the same way in `new`. Rendering again turns `1e5` into
/// `100000.0` and rounds integers too big for 64 bits; such a file is not rewritten.
pub fn numbers_kept(old: &str, new: &str) -> bool {
	let (a, b) = (numbers(old), numbers(new));
	a.iter().all(|(k, n)| b.get(k).is_some_and(|m| m >= n))
}

/// The indent unit of a pretty-printed JSON text: the leading white space of its first indented line (two spaces
/// when there is none).
fn json_indent(text: &str) -> String {
	text.lines()
		.skip(1)
		.map(|l| &l[..l.len() - l.trim_start().len()])
		.find(|w| !w.is_empty())
		.unwrap_or("  ")
		.to_string()
}

/// The file a write really changes: the target of a symlink (so the link stays), else `path` itself. A link to a
/// missing file is refused: writing would put a file where the link is.
pub fn real_path(path: &Path) -> Result<PathBuf> {
	match std::fs::symlink_metadata(path) {
		Ok(m) if m.file_type().is_symlink() => std::fs::canonicalize(path).with_context(|| {
			format!(
				"{} is a link to a missing file: fix or remove the link, then run again",
				path.display()
			)
		}),
		_ => Ok(path.to_path_buf()),
	}
}

/// How many previous versions of one file are kept.
pub const BACKUPS_KEPT: usize = 3;

/// Where previous versions of one file go: `DIR/PREFIX-NAME-HASH.STAMP`, with HASH from the file's real path (so
/// two files of the same name never share backups) and STAMP the time in milliseconds. The newest
/// [`BACKUPS_KEPT`] stay.
pub struct Backup {
	dir: PathBuf,
	base: String,
}

impl Backup {
	/// Backups of `real` (see `real_path`) in `dir`, named after `prefix` (the agent, or `skill`).
	pub fn new(dir: &Path, prefix: &str, real: &Path) -> Self {
		let name = real
			.file_name()
			.map(|n| n.to_string_lossy().into_owned())
			.unwrap_or_default();
		// FNV-1a: a name, not a secret.
		let hash = real
			.as_os_str()
			.as_encoded_bytes()
			.iter()
			.fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
				(h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
			});
		Self {
			dir: dir.to_path_buf(),
			base: format!("{prefix}-{name}-{:08x}", hash >> 32),
		}
	}

	/// Keep `text` as the newest backup (the folder private) and drop all but the newest [`BACKUPS_KEPT`]. Returns
	/// the new backup's path.
	fn save(&self, text: &str) -> Result<PathBuf> {
		std::fs::create_dir_all(&self.dir).with_context(|| format!("creating {}", self.dir.display()))?;
		sc_config::set_mode(&self.dir, 0o700)?;
		// Always past the newest one, so the new backup sorts last even within one millisecond.
		let mut ms = self.stamps()?.last().map_or(0, |s| s + 1).max(sc_proto::now_ms());
		let (path, mut f) = loop {
			let path = self.dir.join(format!("{}.{ms:013}", self.base));
			let mut o = std::fs::OpenOptions::new();
			match sc_config::os::private_file(o.write(true).create_new(true)).open(&path) {
				Ok(f) => break (path, f),
				// Another write of the same file took this stamp meanwhile.
				Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => ms += 1,
				Err(e) => return Err(e).with_context(|| format!("writing the backup {}", path.display())),
			}
		};
		std::io::Write::write_all(&mut f, text.as_bytes())?;
		let stamps = self.stamps()?;
		for s in &stamps[..stamps.len().saturating_sub(BACKUPS_KEPT)] {
			let _ = std::fs::remove_file(self.dir.join(format!("{}.{s:013}", self.base)));
		}
		Ok(path)
	}

	/// The stamps of this file's backups, oldest first.
	fn stamps(&self) -> Result<Vec<u64>> {
		let ours = format!("{}.", self.base);
		let mut all: Vec<u64> = std::fs::read_dir(&self.dir)?
			.flatten()
			.filter_map(|e| e.file_name().to_str()?.strip_prefix(&ours)?.parse().ok())
			.collect();
		all.sort_unstable();
		Ok(all)
	}
}

/// Replace `path` (a real file, see `real_path`) with `text`: a temporary file beside it, the old file's mode,
/// then a rename. `old` is the content the change was computed from: when the file holds something else now (its
/// program wrote it meanwhile), nothing is written. A previous version goes to `backup` first; its path is
/// returned.
pub fn write(path: &Path, old: Option<&str>, text: &str, backup: Option<&Backup>) -> Result<Option<PathBuf>> {
	let dir = path.parent().context("a file without a folder")?;
	std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
	let now = match std::fs::read(path) {
		Ok(b) => Some(String::from_utf8(b).with_context(|| format!("{} is not UTF-8", path.display()))?),
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
		Err(e) => return Err(e).with_context(|| format!("reading {}", path.display())),
	};
	if now.as_deref() != old {
		bail!("{} changed while this ran: run the command again", path.display());
	}
	let saved = match (old, backup) {
		(Some(old), Some(b)) => Some(b.save(old)?),
		_ => None,
	};
	let name = path
		.file_name()
		.map(|n| n.to_string_lossy().into_owned())
		.unwrap_or_default();
	let tmp = dir.join(format!(".{name}.shared-compute-{}.tmp", std::process::id()));
	let res = (|| -> Result<()> {
		let mut o = std::fs::OpenOptions::new();
		let mut f = sc_config::os::private_file(o.write(true).create_new(true)).open(&tmp)?;
		std::io::Write::write_all(&mut f, text.as_bytes())?;
		f.sync_all()?;
		drop(f);
		if let Ok(m) = std::fs::metadata(path) {
			std::fs::set_permissions(&tmp, m.permissions())?;
		}
		std::fs::rename(&tmp, path)?;
		Ok(())
	})();
	if res.is_err() {
		let _ = std::fs::remove_file(&tmp);
	}
	res.with_context(|| format!("writing {}", path.display()))?;
	Ok(saved)
}

/// A unified diff of `old` and `new` with three lines of context, headed by `label`; empty when they are equal.
pub fn diff(label: &str, old: &str, new: &str) -> String {
	if old == new {
		return String::new();
	}
	let (a, b): (Vec<&str>, Vec<&str>) = (old.lines().collect(), new.lines().collect());
	let pre = a.iter().zip(&b).take_while(|(x, y)| x == y).count();
	let suf = a[pre..]
		.iter()
		.rev()
		.zip(b[pre..].iter().rev())
		.take_while(|(x, y)| x == y)
		.count();
	let (am, bm) = (&a[pre..a.len() - suf], &b[pre..b.len() - suf]);
	// Line ops for the changed middle: an LCS table, or everything replaced when it would be too big.
	let mut ops: Vec<(char, &str)> = Vec::new();
	if am.len().saturating_mul(bm.len()) <= 4_000_000 {
		let mut t = vec![vec![0u32; bm.len() + 1]; am.len() + 1];
		for i in (0..am.len()).rev() {
			for j in (0..bm.len()).rev() {
				t[i][j] = if am[i] == bm[j] {
					t[i + 1][j + 1] + 1
				} else {
					t[i + 1][j].max(t[i][j + 1])
				};
			}
		}
		let (mut i, mut j) = (0, 0);
		while i < am.len() || j < bm.len() {
			if i < am.len() && j < bm.len() && am[i] == bm[j] {
				ops.push((' ', am[i]));
				(i, j) = (i + 1, j + 1);
			} else if i < am.len() && (j == bm.len() || t[i + 1][j] >= t[i][j + 1]) {
				ops.push(('-', am[i]));
				i += 1;
			} else {
				ops.push(('+', bm[j]));
				j += 1;
			}
		}
	} else {
		ops.extend(am.iter().map(|l| ('-', *l)));
		ops.extend(bm.iter().map(|l| ('+', *l)));
	}
	let ctx = 3;
	let mut lines: Vec<(char, &str)> = a[pre.saturating_sub(ctx)..pre].iter().map(|l| (' ', *l)).collect();
	lines.extend(ops);
	lines.extend(a[a.len() - suf..].iter().take(ctx).map(|l| (' ', *l)));
	let start = pre.saturating_sub(ctx);
	let old_n = lines.iter().filter(|(c, _)| *c != '+').count();
	let new_n = lines.iter().filter(|(c, _)| *c != '-').count();
	let mut out = format!(
		"--- {label}\n+++ {label}\n@@ -{},{old_n} +{},{new_n} @@\n",
		start + usize::from(old_n > 0),
		start + usize::from(new_n > 0)
	);
	for (c, l) in lines {
		out.push(c);
		out.push_str(l);
		out.push('\n');
	}
	out
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn json_that_would_lose_something_is_refused() {
		assert!(
			Doc::parse(Format::Json, r#"{"a": 1, "a": 2}"#).is_err(),
			"duplicate key"
		);
		assert!(Doc::parse(Format::Json, "{\"a\": 1 // note\n}").is_err(), "comment");
		assert!(Doc::parse(Format::Json, r#"{"a": [1, 2,]}"#).is_err(), "trailing comma");
		assert!(Doc::parse(Format::Json, "[1]").is_err(), "not an object");
		assert!(Doc::parse(Format::Json, " \n").is_ok_and(|d| matches!(d, Doc::Json(v) if v == Json::Obj(vec![]))));
		assert!(Doc::parse(Format::Json, r#"{"a": {"b": [{"c": 1}, {"c": 1}]}}"#).is_ok());
		assert!(Doc::parse(Format::Toml, "a = [").is_err());
	}

	#[test]
	fn json_keeps_order_indent_and_line_ends() {
		let old = "{\n    \"z\": 1,\n    \"a\": {\n        \"y\": true,\n        \"b\": null\n    }\n}";
		let Doc::Json(v) = Doc::parse(Format::Json, old).unwrap() else {
			panic!()
		};
		assert_eq!(
			Doc::Json(v.clone()).render(old).unwrap(),
			old,
			"unchanged, no newline added"
		);
		let crlf = format!("{}\r\n", old.replace('\n', "\r\n"));
		assert_eq!(Doc::Json(v).render(&crlf).unwrap(), crlf);
		let Doc::Json(v) = Doc::parse(Format::Json, "{\"b\":1,\"a\":[2.5,null,\"x\"]}").unwrap() else {
			panic!()
		};
		assert_eq!(v.keys(), ["b", "a"]);
		let text = "{\n  \"b\": 1,\n  \"a\": [\n    2.5,\n    null,\n    \"x\"\n  ]\n}\n";
		assert_eq!(Doc::Json(v).render("").unwrap(), text);
	}

	#[test]
	fn numbers_must_keep_their_spelling() {
		assert!(!numbers_kept(
			r#"{"a": 1e5, "s": "x"}"#,
			"{\n  \"a\": 100000.0,\n  \"s\": \"x\"\n}"
		));
		assert!(numbers_kept(
			r#"{"a": 1.5, "s": "1e5", "b": -2}"#,
			"{\n  \"a\": 1.5,\n  \"s\": \"1e5\",\n  \"b\": -2,\n  \"t\": 5\n}"
		));
		assert!(!numbers_kept(
			r#"{"n": 18446744073709551616}"#,
			r#"{"n": 1.8446744073709552e19}"#
		));
		assert!(
			numbers_kept(r#"{"s": "a \" 1e5 \\", "n": 3}"#, r#"{"s": "x", "n": 3}"#),
			"numbers in strings do not count"
		);
	}

	#[test]
	fn diffs_show_only_the_change() {
		assert_eq!(diff("f", "a\nb\n", "a\nb\n"), "");
		let old = "1\n2\n3\n4\n5\n6\n7\n8\n";
		let new = "1\n2\n3\n4\nnew\n5\n6\n7\n8\n";
		assert_eq!(
			diff("f", old, new),
			"--- f\n+++ f\n@@ -2,6 +2,7 @@\n 2\n 3\n 4\n+new\n 5\n 6\n 7\n"
		);
		assert_eq!(diff("f", "", "x\n"), "--- f\n+++ f\n@@ -0,0 +1,1 @@\n+x\n");
		let d = diff("f", "a\nb\nc\n", "a\nB\nc\n");
		assert!(d.contains("-b\n+B\n") && d.contains("@@ -1,3 +1,3 @@"), "{d}");
	}

	#[test]
	fn each_file_keeps_its_own_newest_backups() {
		let tmp = tempfile::tempdir().unwrap();
		let dir = tmp.path().join("backups");
		let (a, b) = (tmp.path().join("a/settings.json"), tmp.path().join("b/settings.json"));
		for f in [&a, &b] {
			std::fs::create_dir_all(f.parent().unwrap()).unwrap();
		}
		write(&b, None, "b0", None).unwrap();
		write(&b, Some("b0"), "b1", Some(&Backup::new(&dir, "claude", &b))).unwrap();
		let mut was: Option<String> = None;
		for n in 0..5 {
			let now = format!("a{n}");
			write(&a, was.as_deref(), &now, Some(&Backup::new(&dir, "claude", &a))).unwrap();
			was = Some(now);
		}
		let mut kept: Vec<(String, String)> = std::fs::read_dir(&dir)
			.unwrap()
			.map(|e| {
				let p = e.unwrap().path();
				let name = p.file_name().unwrap().to_string_lossy().into_owned();
				(std::fs::read_to_string(&p).unwrap(), name)
			})
			.collect();
		kept.sort();
		let texts: Vec<&str> = kept.iter().map(|(t, _)| t.as_str()).collect();
		assert_eq!(texts, ["a1", "a2", "a3", "b0"], "the newest three of a, and b's own");
		assert!(
			kept.iter().all(|(_, n)| n.starts_with("claude-settings.json-")),
			"{kept:?}"
		);
		assert_ne!(
			kept[0].1[..29],
			kept[3].1[..29],
			"another hash for another path: {kept:?}"
		);
	}

	#[cfg(unix)]
	#[test]
	fn a_link_to_a_missing_file_has_no_real_path() {
		let tmp = tempfile::tempdir().unwrap();
		let link = tmp.path().join("settings.json");
		std::os::unix::fs::symlink(tmp.path().join("gone.json"), &link).unwrap();
		let e = real_path(&link).unwrap_err();
		assert!(format!("{e:#}").contains("a link to a missing file"), "{e:#}");
	}

	#[test]
	fn writes_keep_mode_follow_links_and_back_up() {
		let tmp = tempfile::tempdir().unwrap();
		let f = tmp.path().join("settings.json");
		let dir = tmp.path().join("state/backups");
		let backup = Backup::new(&dir, "claude", &f);
		assert_eq!(write(&f, None, "one\n", Some(&backup)).unwrap(), None);
		assert_eq!(std::fs::read_to_string(&f).unwrap(), "one\n");
		assert!(!dir.exists(), "nothing to back up for a new file");
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt;
			std::fs::set_permissions(&f, std::fs::Permissions::from_mode(0o640)).unwrap();
		}
		let saved = write(&f, Some("one\n"), "two\n", Some(&backup)).unwrap().unwrap();
		assert_eq!(std::fs::read_to_string(&saved).unwrap(), "one\n");
		assert!(saved.starts_with(&dir));
		#[cfg(unix)]
		{
			use std::os::unix::fs::PermissionsExt;
			assert_eq!(std::fs::metadata(&f).unwrap().permissions().mode() & 0o777, 0o640);
		}
		assert!(
			write(&f, Some("one\n"), "three\n", None).is_err(),
			"the file changed since it was read"
		);
		assert_eq!(std::fs::read_to_string(&f).unwrap(), "two\n");
		let names: Vec<_> = std::fs::read_dir(tmp.path())
			.unwrap()
			.flatten()
			.map(|e| e.file_name())
			.collect();
		assert_eq!(names.len(), 2, "no temporary file left: {names:?}");
		#[cfg(unix)]
		{
			let link = tmp.path().join("link.json");
			std::os::unix::fs::symlink(&f, &link).unwrap();
			let real = real_path(&link).unwrap();
			assert_eq!(real, std::fs::canonicalize(&f).unwrap());
			write(&real, Some("two\n"), "four\n", None).unwrap();
			assert!(std::fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
			assert_eq!(std::fs::read_to_string(&link).unwrap(), "four\n");
		}
	}
}
