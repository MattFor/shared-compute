//! Text from other machines, made safe to show on a screen or to a model: nothing that starts an escape sequence,
//! moves the cursor, breaks a line where the reader sees none, or reorders what a person reads.

/// Whether `c` changes how the text around it is shown: a control character (Unicode Cc: ESC, CR, BEL, NEL and
/// the rest), a line or paragraph separator (U+2028, U+2029), or a bidi control.
pub fn is_hidden(c: char) -> bool {
	c.is_control()
		|| matches!(
			c,
			'\u{2028}' | '\u{2029}' | '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}'
		)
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
}
