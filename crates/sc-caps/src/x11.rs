//! The X server: idle time (a counter for each input device, else the screensaver extension) and the focused
//! window's class, through the pure-Rust `x11rb`.

use rustix::event::{PollFd, PollFlags, Timespec};
use rustix::io::Errno;
use rustix::net::SocketAddrUnix;
use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::{Duration, Instant};
use x11rb::connection::Connection;
use x11rb::protocol::screensaver::ConnectionExt as _;
use x11rb::protocol::sync::ConnectionExt as _;
use x11rb::protocol::xinput::{ConnectionExt as _, Device, DeviceType};
use x11rb::protocol::xproto::{AtomEnum, ConnectionExt as _};
use x11rb::reexports::x11rb_protocol::parse_display::{ConnectAddress, parse_display};
use x11rb::reexports::x11rb_protocol::xauth::Family;
use x11rb::rust_connection::{DefaultStream, PollMode, RustConnection, Stream};
use x11rb::utils::RawFdContainer;

/// Longest single wait for the X server.
const WAIT: Duration = Duration::from_secs(1);

/// Idle times this close were set by one event (they are read one after the other).
const SAME_MS: u64 = 50;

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
	/// When `query` last ran, and a person's idle time then.
	last: Option<(Instant, u64)>,
}

/// What one look at the X server says.
pub(crate) struct Seen {
	/// Milliseconds since the last input.
	pub idle_ms: Option<u64>,
	/// It is a person's: from this machine's own devices, without input that programs inject.
	pub real_input: bool,
	/// The focused window's class.
	pub focus: Option<String>,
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
		// Both extensions want this first; a server without them shows in `devices`.
		let _ = conn.sync_initialize(3, 1).map(|c| c.reply());
		let _ = conn.xinput_xi_query_version(2, 0).map(|c| c.reply());
		Some(Self {
			conn,
			root,
			active_window,
			last: None,
		})
	}

	/// The idle time and focused window now; `None` when the connection failed.
	pub(crate) fn query(&mut self) -> Option<Seen> {
		let any = self
			.conn
			.screensaver_query_info(self.root)
			.ok()?
			.reply()
			.ok()?
			.ms_since_user_input;
		let focus = self.focus();
		let Some(devices) = self.devices() else {
			return Some(Seen {
				idle_ms: Some(any.into()),
				real_input: false,
				focus,
			});
		};
		let before = self.last.map(|(at, idle)| idle + at.elapsed().as_millis() as u64);
		let idle_ms = person_idle(&devices, before);
		self.last = idle_ms.map(|i| (Instant::now(), i));
		Some(Seen {
			idle_ms,
			real_input: idle_ms.is_some(),
			focus,
		})
	}

	/// Each input device: whether it is this machine's own (not XTEST, which programs inject input through), and its
	/// idle time. `None` when the server does not say, or is Xwayland, which sees only the input of X programs.
	fn devices(&self) -> Option<Vec<(bool, u64)>> {
		let c = &self.conn;
		let (counters, list) = (
			c.sync_list_system_counters().ok()?,
			c.xinput_xi_query_device(u16::from(Device::ALL)).ok()?,
		);
		let (counters, list) = (counters.reply().ok()?.counters, list.reply().ok()?.infos);
		if list.iter().any(|d| d.name.starts_with(b"xwayland-")) {
			return None;
		}
		let asked: Vec<_> = counters
			.iter()
			.filter_map(|k| {
				let id: u16 = std::str::from_utf8(&k.name)
					.ok()?
					.strip_prefix("DEVICEIDLETIME ")?
					.trim()
					.parse()
					.ok()?;
				let d = list.iter().find(|d| d.deviceid == id)?;
				let slave = matches!(d.type_, DeviceType::SLAVE_POINTER | DeviceType::SLAVE_KEYBOARD);
				let own = !d.name.windows(6).any(|w| w == b"XTEST ");
				slave.then(|| Some((own, c.sync_query_counter(k.counter).ok()?)))?
			})
			.collect();
		let idles: Vec<_> = asked
			.into_iter()
			.filter_map(|(own, k)| {
				let v = k.reply().ok()?.counter_value;
				Some((own, u64::try_from(v.hi).ok()? << 32 | u64::from(v.lo)))
			})
			.collect();
		(!idles.is_empty()).then_some(idles)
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

/// A person's idle time from the `(own, idle)` times of the devices and the answer `before` (aged to now). A program
/// that resets the screen saver sets the idle time of every device at once (measured), so devices that share one had
/// no input then, and the answer before stands.
pub(crate) fn person_idle(devices: &[(bool, u64)], before: Option<u64>) -> Option<u64> {
	let own = || devices.iter().filter(|d| d.0).map(|d| d.1);
	let alone = |idle: &u64| devices.iter().filter(|d| d.1.abs_diff(*idle) <= SAME_MS).count() == 1;
	own().filter(alone).chain(before).min().or_else(|| own().min())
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
