//! Text from other machines, made safe to show on a screen or to a model: nothing that starts an escape sequence,
//! moves the cursor, breaks a line where the reader sees none, or reorders what a person reads.

/// Whether `c` is a control, line separator, bidi control or default-ignorable code point.
pub fn is_hidden(c: char) -> bool {
	c.is_control()
		|| matches!(
			c,
			'\u{00ad}'
				| '\u{034f}'
				| '\u{061c}'
				| '\u{115f}'..='\u{1160}'
				| '\u{17b4}'..='\u{17b5}'
				| '\u{180b}'..='\u{180f}'
				| '\u{200b}'..='\u{200f}'
				| '\u{2028}'..='\u{202e}'
				| '\u{2060}'..='\u{206f}'
				| '\u{3164}'
				| '\u{fe00}'..='\u{fe0f}'
				| '\u{feff}'
				| '\u{ffa0}'
				| '\u{fff0}'..='\u{fff8}'
				| '\u{1bca0}'..='\u{1bca3}'
				| '\u{1d173}'..='\u{1d17a}'
				| '\u{e0000}'..='\u{e0fff}'
		)
}

/// `name` as an `outputs` glob matching only itself (those globs take backslash escapes).
pub fn glob_escape(name: &str) -> String {
	name.chars()
		.flat_map(|c| ("*?[]{}\\".contains(c).then_some('\\')).into_iter().chain([c]))
		.collect()
}

/// `s` as one line of at most `max` characters: line breaks and tabs become spaces, other hidden characters go.
pub fn one_line(s: &str, max: usize) -> String {
	s.chars()
		.filter_map(|c| match c {
			'\n' | '\r' | '\t' | '\u{2028}' | '\u{2029}' => Some(' '),
			c if is_hidden(c) => None,
			c => Some(c),
		})
		.take(max)
		.collect()
}

/// `s` with its lines kept: U+2028 and U+2029 become newlines, newline and tab stay, other hidden characters go.
pub fn plain_lines(s: &str) -> String {
	s.chars()
		.filter_map(|c| match c {
			'\u{2028}' | '\u{2029}' => Some('\n'),
			'\n' | '\t' => Some(c),
			c if is_hidden(c) => None,
			c => Some(c),
		})
		.collect()
}

/// `bytes` for people: `512 B`, `3.4 MB`, `12.0 GB`.
pub fn human_bytes(bytes: u64) -> String {
	const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
	let mut v = bytes as f64;
	let mut u = 0;
	while v >= 1024.0 && u < UNITS.len() - 1 {
		v /= 1024.0;
		u += 1;
	}
	if u == 0 {
		format!("{bytes} B")
	} else {
		format!("{v:.1} {}", UNITS[u])
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn escapes_separators_and_bidi_controls_go() {
		let s = "a\x1b]52;c;eA==\x07b\r\nc\u{2028}d\u{202e}e\u{2067}f\u{200f}\u{85}g\th";
		assert_eq!(one_line(s, 100), "a]52;c;eA==b  c defg h");
		assert_eq!(plain_lines(s), "a]52;c;eA==b\nc\ndefg\th");
		assert_eq!(one_line("ąbc", 2), "ąb");
		assert!(!is_hidden('ą') && !is_hidden(' ') && is_hidden('\u{2066}'));
	}

	#[test]
	fn default_ignorable_code_points_are_hidden() {
		for (start, end) in [
			(0x00ad, 0x00ad),
			(0x034f, 0x034f),
			(0x061c, 0x061c),
			(0x115f, 0x1160),
			(0x17b4, 0x17b5),
			(0x180b, 0x180f),
			(0x200b, 0x200f),
			(0x202a, 0x202e),
			(0x2060, 0x206f),
			(0x3164, 0x3164),
			(0xfe00, 0xfe0f),
			(0xfeff, 0xfeff),
			(0xffa0, 0xffa0),
			(0xfff0, 0xfff8),
			(0x1bca0, 0x1bca3),
			(0x1d173, 0x1d17a),
			(0xe0000, 0xe0fff),
		] {
			for code in start..=end {
				assert!(
					is_hidden(char::from_u32(code).expect("valid code point")),
					"U+{code:04X}"
				);
			}
		}
	}
}
