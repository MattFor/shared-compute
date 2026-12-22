//! The X server: idle time (screensaver extension) and the focused window's class, through the pure-Rust
//! `x11rb`.

use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::io::Errno;
use rustix::net::SocketAddrUnix;
use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;
use x11rb::connection::Connection;
use x11rb::protocol::screensaver::ConnectionExt as _;
use x11rb::protocol::xproto::{AtomEnum, ConnectionExt as _};
use x11rb::reexports::x11rb_protocol::parse_display::{ConnectAddress, parse_display};
use x11rb::reexports::x11rb_protocol::xauth::Family;
use x11rb::rust_connection::{DefaultStream, PollMode, RustConnection, Stream};
use x11rb::utils::RawFdContainer;

/// Longest single wait for the X server.
const WAIT: Duration = Duration::from_secs(1);

/// An X stream that gives up after [`WAIT`]. A stuck server, or one another client grabbed, takes connections and
/// answers nothing, and the caller holds the lock of the prober.
struct Limited(DefaultStream);

impl Stream for Limited {
	fn poll(&self, mode: PollMode) -> io::Result<()> {
		let mut want = PollFlags::empty();
		want.set(PollFlags::IN, mode.readable());
		want.set(PollFlags::OUT, mode.writable());
		let limit = Timespec::try_from(WAIT).map_err(io::Error::other)?;
		loop {
			match rustix::event::poll(&mut [PollFd::new(&self.0, want)], Some(&limit)) {
				Ok(0) => return Err(io::ErrorKind::TimedOut.into()),
				Ok(_) => return Ok(()),
				Err(Errno::INTR) => {}
				Err(e) => return Err(e.into()),
			}
		}
	}

	fn read(&self, buf: &mut [u8], fds: &mut Vec<RawFdContainer>) -> io::Result<usize> {
		self.0.read(buf, fds)
	}

	fn write(&self, buf: &[u8], fds: &mut Vec<RawFdContainer>) -> io::Result<usize> {
		self.0.write(buf, fds)
	}
}

/// [`DefaultStream::connect`] that does not wait without end; the peer's address for its cookie comes with it.
pub(crate) fn connect(addr: &ConnectAddress<'_>) -> io::Result<(DefaultStream, (Family, Vec<u8>))> {
	match addr {
		ConnectAddress::Hostname(host, port) => {
			let mut last = io::ErrorKind::NotFound.into();
			for a in (*host, *port).to_socket_addrs()? {
				match TcpStream::connect_timeout(&a, WAIT) {
					Ok(s) => return DefaultStream::from_tcp_stream(s),
					Err(e) => last = e,
				}
			}
			Err(last)
		}
		ConnectAddress::Socket(path) => {
			#[cfg(any(target_os = "linux", target_os = "android"))]
			if let Ok(s) = SocketAddrUnix::new_abstract_name(path.as_bytes())
				.map_err(Into::into)
				.and_then(|a| crate::presence::connect_now(&a))
			{
				return DefaultStream::from_unix_stream(s);
			}
			DefaultStream::from_unix_stream(crate::presence::connect_now(&SocketAddrUnix::new(path)?)?)
		}
		_ => Err(io::ErrorKind::Unsupported.into()),
	}
}

/// One X connection, kept between calls.
pub(crate) struct X11 {
	conn: RustConnection<Limited>,
	root: u32,
	active_window: u32,
}

impl X11 {
	/// Connect to `display`, authenticating with a cookie from `xauthority` when it has one for this display.
	pub(crate) fn open(display: &str, xauthority: Option<&Path>) -> Option<Self> {
		let parsed = parse_display(Some(display)).ok()?;
		let screen = usize::from(parsed.screen);
		let (stream, (family, address)) = parsed.connect_instruction().find_map(|addr| connect(&addr).ok())?;
		let (name, data) = xauthority
			.and_then(|f| std::fs::read(f).ok())
			.and_then(|b| xauth_cookie(&b, family, &address, parsed.display))
			.unwrap_or_default();
		let conn = RustConnection::connect_to_stream_with_auth_info(Limited(stream), screen, name, data).ok()?;
		let root = conn.setup().roots.get(screen)?.root;
		let active_window = conn.intern_atom(false, b"_NET_ACTIVE_WINDOW").ok()?.reply().ok()?.atom;
		Some(Self {
			conn,
			root,
			active_window,
		})
	}

	/// `(ms since the last input, focused window class)`; `None` when the connection failed.
	pub(crate) fn query(&self) -> Option<(u64, Option<String>)> {
		let idle = self
			.conn
			.screensaver_query_info(self.root)
			.ok()?
			.reply()
			.ok()?
			.ms_since_user_input;
		Some((u64::from(idle), self.focus()))
	}

	fn focus(&self) -> Option<String> {
		let c = &self.conn;
		let reply = c
			.get_property(false, self.root, self.active_window, AtomEnum::WINDOW, 0, 1)
			.ok()?
			.reply()
			.ok()?;
		let win = reply.value32()?.next().filter(|w| *w != 0)?;
		let class = c
			.get_property(false, win, AtomEnum::WM_CLASS, AtomEnum::STRING, 0, 256)
			.ok()?
			.reply()
			.ok()?;
		wm_class(&class.value)
	}
}

/// The class half of `WM_CLASS` (`instance\0class\0`), lowercased.
pub(crate) fn wm_class(v: &[u8]) -> Option<String> {
	let parts: Vec<&[u8]> = v.split(|b| *b == 0).filter(|p| !p.is_empty()).collect();
	let class = parts.get(1).or(parts.first())?;
	Some(String::from_utf8_lossy(class).to_lowercase())
}

/// The `MIT-MAGIC-COOKIE-1` entry of an Xauthority file for this connection, as `(name, data)`.
pub(crate) fn xauth_cookie(file: &[u8], family: Family, address: &[u8], display: u16) -> Option<(Vec<u8>, Vec<u8>)> {
	let code = [(Family::LOCAL, 256), (Family::INTERNET, 0), (Family::INTERNET6, 6)]
		.iter()
		.find(|(f, _)| *f == family)
		.map(|(_, c)| *c);
	let display = display.to_string();
	let mut r = file;
	let u16_at = |r: &mut &[u8]| -> Option<u16> {
		let (h, t) = r.split_at_checked(2)?;
		*r = t;
		Some(u16::from_be_bytes([h[0], h[1]]))
	};
	let field = |r: &mut &[u8], len: u16| -> Option<Vec<u8>> {
		let (h, t) = r.split_at_checked(len.into())?;
		*r = t;
		Some(h.to_vec())
	};
	while !r.is_empty() {
		let fam = u16_at(&mut r)?;
		let len = u16_at(&mut r)?;
		let addr = field(&mut r, len)?;
		let len = u16_at(&mut r)?;
		let number = field(&mut r, len)?;
		let len = u16_at(&mut r)?;
		let name = field(&mut r, len)?;
		let len = u16_at(&mut r)?;
		let data = field(&mut r, len)?;
		let addr_ok = fam == 65535 || (Some(fam) == code && addr == address);
		if addr_ok && (number.is_empty() || number == display.as_bytes()) && name == b"MIT-MAGIC-COOKIE-1" {
			return Some((name, data));
		}
	}
	None
}
