//! What a panic may end (DESIGN.md, When the daemon fails): one job, link or request ([`caught`]), or the whole daemon,
//! at once, when it came from a part that the daemon cannot live without ([`vital`]).

use std::cell::RefCell;
use std::panic::{AssertUnwindSafe, PanicHookInfo, catch_unwind};
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

thread_local! {
	/// The last panic of this thread, as [`note`] put it.
	static LAST: RefCell<Option<String>> = const { RefCell::new(None) };
}
/// Where the daemon that this process is writes why it ends; unset in every other process.
static WHY: OnceLock<PathBuf> = OnceLock::new();
static STOPPING: AtomicBool = AtomicBool::new(false);

/// This process is a daemon: a panic in a [`vital`] part writes its reason to `why` and ends the process.
pub fn is_daemon(why: PathBuf) {
	let _ = WHY.set(why);
}

/// The daemon stops: a part that panics from now on does not turn the stop into a crash.
pub fn stopping() {
	STOPPING.store(true, Ordering::Relaxed);
}

/// For the panic hook: the place and the message of a panic, without what it quotes, which may come from a message or
/// a file. Kept for the [`caught`] around it.
pub fn note(info: &PanicHookInfo<'_>) -> String {
	let text = info.payload().downcast_ref::<&str>().copied();
	let text = text.or_else(|| info.payload().downcast_ref::<String>().map(String::as_str));
	let at = info.location().map_or_else(String::new, |l| {
		// A dependency's path names the folders of the machine that built this.
		let parts: Vec<&str> = l.file().split(['/', '\\']).collect();
		format!("{}:{}", parts[parts.len().saturating_sub(4)..].join("/"), l.line())
	});
	let said = format!("{} at {at}", unquoted(text.unwrap_or("panic")));
	LAST.with_borrow_mut(|l| *l = Some(said.clone()));
	said
}

/// The first line of `text` with each quoted or bracketed part as `…`, at most 200 characters.
fn unquoted(text: &str) -> String {
	let mut out = String::new();
	let mut until = None;
	for c in text.lines().next().unwrap_or_default().chars().take(200) {
		match (until, c) {
			(Some(end), c) => {
				if c == end {
					until = None;
				}
			}
			(None, '"' | '`' | '[' | '{') => {
				until = Some(match c {
					'[' => ']',
					'{' => '}',
					c => c,
				});
				out.push('…');
			}
			(None, c) => out.push(c),
		}
	}
	out
}

fn reason() -> String {
	let last = LAST.with_borrow_mut(Option::take);
	last.map_or_else(|| "internal fault".into(), |l| format!("internal fault: {l}"))
}

/// Run `f`; a panic in it ends only `f` and comes back as the reason to give.
pub fn caught_in<T>(f: impl FnOnce() -> T) -> Result<T, String> {
	catch_unwind(AssertUnwindSafe(f)).map_err(|_| reason())
}

/// [`caught_in`] for a future. What it held is let go.
pub async fn caught<F: Future>(f: F) -> Result<F::Output, String> {
	let mut f = Box::pin(f);
	std::future::poll_fn(move |cx| match caught_in(|| f.as_mut().poll(cx)) {
		Ok(Poll::Pending) => Poll::Pending,
		Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
		Err(why) => Poll::Ready(Err(why)),
	})
	.await
}

/// Run a part that the daemon cannot live without: a panic in it ends the process at once, for its supervisor to
/// start it again. Half a daemon would hold the lock and serve nobody.
pub async fn vital<F: Future>(what: &str, f: F) -> F::Output {
	match caught(f).await {
		Ok(v) => v,
		Err(why) => end(what, &why),
	}
}

/// [`vital`] for a thread of its own.
pub fn vital_in<T>(what: &str, f: impl FnOnce() -> T) -> T {
	caught_in(f).unwrap_or_else(|why| end(what, &why))
}

fn end(what: &str, why: &str) -> ! {
	if let Some(p) = WHY.get()
		&& !STOPPING.load(Ordering::Relaxed)
	{
		let _ = std::fs::write(p, format!("{why} (in {what})"));
		std::process::abort();
	}
	panic!("{what} ended: {why}")
}

/// Panic here when a test asked for it: a file named `point` in the folder `SHARED_COMPUTE_FAULTS`, used up by this.
/// Nothing in a release build.
pub fn inject(point: &str) {
	if cfg!(debug_assertions)
		&& let Some(d) = std::env::var_os("SHARED_COMPUTE_FAULTS")
		&& std::fs::remove_file(PathBuf::from(d).join(point)).is_ok()
	{
		panic!("a test's fault in {point}")
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_panics_text_shows_nothing_it_quotes() {
		for (text, shown) in [
			("index out of bounds: the len is 3", "index out of bounds: the len is 3"),
			(
				"byte index 2 is not a char boundary; it is inside 'é' of `my secret`",
				"byte index 2 is not a char boundary; it is inside 'é' of …",
			),
			(
				"called `Result::unwrap()` on an `Err` value: Bad { body: \"x\", at: 1 }",
				"called … on an … value: Bad …",
			),
			("assertion failed: \"never closed\nsecond line", "assertion failed: …"),
			("bytes [1, 2, 3] end", "bytes … end"),
		] {
			assert_eq!(unquoted(text), shown);
		}
		assert!(unquoted(&"x".repeat(5000)).len() <= 200);
	}

	#[test]
	fn a_caught_panic_ends_only_its_own_work() {
		assert_eq!(caught_in(|| 1), Ok(1));
		assert!(caught_in(|| panic!("x")).is_err_and(|e: String| e.starts_with("internal fault")));
	}
}
