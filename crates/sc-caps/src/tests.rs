use super::*;
use sc_config::{CapabilityConfig, JobsConfig, NotifyConfig, PresenceConfig, RunnerConfig};
use std::os::unix::fs::PermissionsExt;
use x11rb::reexports::x11rb_protocol::xauth::Family;

/// An executable shell script `name` in `dir`.
fn fake_tool(dir: &Path, name: &str, body: &str) {
	let p = dir.join(name);
	std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
	std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
}

fn find<'a>(caps: &'a [Capability], id: &str) -> &'a Capability {
	caps.iter()
		.find(|c| c.id == id)
		.unwrap_or_else(|| panic!("no {id} in {:?}", caps.iter().map(|c| &c.id).collect::<Vec<_>>()))
}

#[test]
fn slugs_and_versions() {
	assert_eq!(slug("NVIDIA GeForce RTX 9999 SUPER"), "nvidia-geforce-rtx-9999-super");
	assert_eq!(slug("llama3:8b"), "llama3-8b");
	assert_eq!(slug("  A__b  "), "a-b");
	assert_eq!(
		first_version("cargo 1.80.0 (376290515 2024-07-02)").as_deref(),
		Some("1.80.0")
	);
	assert_eq!(
		first_version("go version go1.22.1 linux/amd64").as_deref(),
		Some("1.22.1")
	);
	assert_eq!(first_version("v20.11.0").as_deref(), Some("20.11.0"));
	assert_eq!(
		first_version("openjdk version \"21.0.2\" 2024-01-16").as_deref(),
		Some("21.0.2")
	);
	assert_eq!(first_version("GNU Make 4.4.1").as_deref(), Some("4.4.1"));
	assert_eq!(first_version("tool 7"), None);
}

#[test]
fn cpuinfo_meminfo_battery() {
	let x86 = "processor\t: 0\nvendor_id\t: AuthenticAMD\nmodel name\t: Some CPU 8-Core\n\nprocessor\t: 1\n";
	let c = parse_cpuinfo(x86).unwrap();
	assert_eq!(c.id, "cpu/amd");
	assert_eq!(c.attrs["cores"], "2");
	assert_eq!(c.attrs["model"], "Some CPU 8-Core");
	let arm =
		"processor\t: 0\nCPU implementer\t: 0x41\n\nprocessor\t: 1\nCPU implementer\t: 0x41\nModel\t: Some Board\n";
	let c = parse_cpuinfo(arm).unwrap();
	assert_eq!((c.id.as_str(), c.attrs["model"].as_str()), ("cpu/arm", "Some Board"));
	assert!(parse_cpuinfo("").is_none());

	assert_eq!(
		parse_meminfo("MemTotal:       16384000 kB\nMemFree: 1 kB\nMemAvailable:    8192000 kB\n"),
		(16000, 8000)
	);

	let d = tempfile::tempdir().unwrap();
	let supply = |name: &str, ty: &str, status: &str| {
		std::fs::create_dir_all(d.path().join(name)).unwrap();
		std::fs::write(d.path().join(name).join("type"), format!("{ty}\n")).unwrap();
		std::fs::write(d.path().join(name).join("status"), format!("{status}\n")).unwrap();
	};
	supply("AC", "Mains", "");
	supply("BAT0", "Battery", "Charging");
	assert!(discharging(d.path()).is_empty());
	supply("BAT0", "Battery", "Discharging");
	assert_eq!(discharging(d.path()), [d.path().join("BAT0")]);
	assert!(discharging(&d.path().join("missing")).is_empty());
	// A wireless mouse has a battery too, which says nothing of this machine.
	supply("BAT0", "Battery", "Not charging");
	supply("hidpp_battery_0", "Battery", "Discharging");
	std::fs::write(d.path().join("hidpp_battery_0/scope"), "Device\n").unwrap();
	assert!(discharging(d.path()).is_empty());
}

#[test]
fn os_display_path() {
	assert_eq!(os_name("linux", false, true), "linux");
	assert_eq!(os_name("linux", true, true), "linux", "a distro userland under proot");
	assert_eq!(os_name("linux", true, false), "android");
	assert_eq!(os_name("macos", false, false), "macos");

	let d = tempfile::tempdir().unwrap();
	std::fs::write(d.path().join("X1"), "").unwrap();
	assert!(x11_socket_exists(Some(":1"), d.path()));
	assert!(x11_socket_exists(Some(":1.0"), d.path()));
	assert!(x11_socket_exists(Some("unix:1"), d.path()));
	assert!(!x11_socket_exists(Some(":0"), d.path()));
	assert!(!x11_socket_exists(Some("remote-host:1"), d.path()));
	assert!(!x11_socket_exists(None, d.path()));

	// Neither folder exists yet: a tool installed later is found all the same.
	let home = HOME_BINS.map(|p| d.path().join(p).to_string_lossy().into_owned());
	let merged = merge_path(
		Some("/usr/bin:/bin"),
		Some(d.path()),
		&format!("/bin:{}:/opt/x", home[0]),
	);
	let (home, system) = (home.join(":"), sys::BINS.join(":"));
	assert_eq!(merged, format!("/usr/bin:/bin:{home}:{system}:/opt/x"));
	assert_eq!(merge_path(None, None, "/a::/a"), format!("{system}:/a"));
}

/// A service account has a login shell that only says no; its words are not taken for a `PATH`.
#[cfg(unix)]
#[tokio::test]
async fn a_shell_that_refuses_gives_no_path() {
	use std::os::unix::fs::PermissionsExt;
	let d = tempfile::tempdir().unwrap();
	let no = d.path().join("nologin");
	std::fs::write(&no, "#!/bin/sh\necho This account is not available.\nexit 1\n").unwrap();
	std::fs::set_permissions(&no, std::fs::Permissions::from_mode(0o755)).unwrap();
	assert_eq!(shell_path(Some(no)).await, None);
	assert_eq!(shell_path(None).await, None);
	assert!(
		shell_path(Some(sh("/usr/bin:/bin")))
			.await
			.is_some_and(|p| p.contains("/bin"))
	);
}

/// An agent sees what installs here and how; `yum` that is only dnf's other name is left out.
#[cfg(unix)]
#[tokio::test]
async fn package_managers_come_with_their_install_command() {
	use std::os::unix::fs::PermissionsExt;
	let d = tempfile::tempdir().unwrap();
	for p in ["dnf", "yum", "brew"] {
		std::fs::write(d.path().join(p), "#!/bin/sh\nexit 9\n").unwrap();
		std::fs::set_permissions(d.path().join(p), std::fs::Permissions::from_mode(0o755)).unwrap();
	}
	let path = d.path().to_string_lossy().into_owned();
	let found = package_managers(&path);
	let shown: Vec<_> = found
		.iter()
		.map(|c| (c.id.as_str(), c.attrs["install"].as_str(), c.attrs["root"].as_str()))
		.collect();
	let (dnf, brew) = ("dnf install -y NAME", "brew install NAME");
	assert_eq!(shown, [("pkg/dnf", dnf, "yes"), ("pkg/brew", brew, "no")]);
	// One that a job installs is offered when the job ends, once.
	let new = new_tools(&[], &path, &found[..1]).await;
	assert_eq!(new.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(), ["pkg/brew"]);
}

/// Whatever the machine has, agents get the words to type, or what the owner does.
#[cfg(unix)]
#[tokio::test]
async fn root_is_offered_only_when_asked_for_and_says_what_to_type() {
	if rustix::process::geteuid().is_root() {
		return;
	}
	let (home, bin) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
	let put = |name: &str, body: &str| {
		let p = bin.path().join(name);
		std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
		sc_config::set_mode(&p, 0o755).unwrap();
	};
	let root = async |on: bool| {
		let mut cfg = Config::default();
		cfg.jobs.root = on;
		cfg.jobs.probe_tools.clear();
		let mut p = Prober::new(&cfg, &Paths::from_home(home.path()), &bin.path().to_string_lossy());
		let c = p.refresh().await.into_iter().find(|c| c.id.starts_with("root/"));
		c.map(|c| {
			(
				c.id.clone(),
				c.state,
				c.attrs.get("run").cloned().unwrap_or_default(),
				c.description,
			)
		})
	};
	let list = |rules: &str| format!("case \"$*\" in '-n -k -l') printf '{rules}';; *) exit 1;; esac");
	put(
		"sudo",
		&list("User dev may run:\\n    (ALL : ALL) ALL\\n    (root) NOPASSWD: /usr/bin/apt-get, /usr/bin/true\\n"),
	);
	assert_eq!(root(false).await, None, "off by default");
	let (id, state, run, what) = root(true).await.unwrap();
	assert_eq!(
		(id.as_str(), state, run.as_str()),
		("root/sudo", CapState::Ready, "sudo -n")
	);
	assert!(what.ends_with("allowed: /usr/bin/apt-get, /usr/bin/true"), "{what}");
	// A password is asked for, every rule wants one, or the rule is for another user.
	for rules in ["", "    (ALL : ALL) ALL\\n", "    (bob) NOPASSWD: ALL\\n"] {
		put("sudo", &list(rules));
		let (_, state, _, what) = root(true).await.unwrap();
		assert_eq!(state, CapState::Down, "{rules}");
		assert!(what.contains("allow-root"), "{what}");
	}
	// A sudo that lists its rules in another way (sudo-rs, `!authenticate`) is asked to run something.
	put("sudo", "case \"$*\" in '-n -k true') ;; *) exit 1;; esac");
	assert_eq!(root(true).await.unwrap().1, CapState::Ready);
	// doas, with a rule for everything and with one for the package manager alone.
	std::fs::remove_file(bin.path().join("sudo")).unwrap();
	put("doas", "[ \"$*\" = '-n true' ]");
	let (id, state, run, _) = root(true).await.unwrap();
	assert_eq!(
		(id.as_str(), state, run.as_str()),
		("root/doas", CapState::Ready, "doas -n")
	);
	put("apk", "exit 0");
	put("doas", "[ \"$2\" = apk ]");
	assert!(root(true).await.unwrap().3.ends_with("allowed: apk"));
	put("doas", "exit 1");
	assert_eq!(root(true).await.unwrap().1, CapState::Down);
}

#[test]
fn linux_says_its_distribution_and_c_library() {
	let read = |release: &str, sh: &[u8]| {
		let mut c = cap("os/linux", "");
		crate::parse::linux_details(release, sh, &mut c);
		let get = |k: &str| c.attrs.get(k).cloned().unwrap_or_default();
		(
			c.version.clone().unwrap_or_default(),
			get("distro"),
			get("like"),
			get("libc"),
		)
	};
	let own = |a: &str, b: &str, c: &str, d: &str| (a.to_string(), b.to_string(), c.to_string(), d.to_string());
	assert_eq!(
		read(
			"NAME=\"Ubuntu\"\nVERSION_ID=\"24.04\"\nID=ubuntu\nID_LIKE=debian\n",
			b"\x7fELF..\0/lib64/ld-linux-x86-64.so.2\0"
		),
		own("24.04", "ubuntu", "debian", "glibc")
	);
	assert_eq!(
		read(
			"ID='alpine'\nVERSION_ID=3.25\n",
			b"\x7fELF\0/lib/ld-musl-aarch64.so.1\0"
		),
		own("3.25", "alpine", "", "musl")
	);
	assert_eq!(read("", b""), own("", "", "", ""));
}

#[cfg(unix)]
#[tokio::test]
async fn only_tools_that_are_new_on_the_path_are_probed() {
	let bin = tempfile::tempdir().unwrap();
	let path = bin.path().to_string_lossy().into_owned();
	let tools = ["old", "new", "absent"].map(String::from);
	for t in ["old", "new"] {
		let p = bin.path().join(t);
		std::fs::write(&p, "#!/bin/sh\necho 1.2.3\n").unwrap();
		sc_config::set_mode(&p, 0o755).unwrap();
	}
	let new = new_tools(&tools, &path, &[cap("tool/old", "")]).await;
	assert_eq!(new.iter().map(|c| c.id.as_str()).collect::<Vec<_>>(), ["tool/new"]);
	assert_eq!(new[0].version.as_deref(), Some("1.2.3"));
}

#[test]
fn nvidia_and_drm_gpus() {
	let csv = "NVIDIA GeForce RTX 9999 SUPER, 8192, 1024, 7, 999.12, GPU-aa\n\
		NVIDIA GeForce RTX 9999 SUPER, 8192, 0, 0, 999.12, GPU-bb\n\
		NVIDIA GeForce RTX 9999 SUPER, [Unknown Error], [Unknown Error], [Unknown Error], 999.12, [Unknown Error]\n\
		Unable to determine the device handle for GPU 0000:42:00.0: Unknown Error\n";
	let (caps, devices) = parse_nvidia_smi(csv);
	assert_eq!(caps.len(), 1);
	let ids: Vec<(&str, &str)> = devices.iter().map(|d| (d.cap.as_str(), d.id.as_str())).collect();
	assert_eq!(
		ids,
		[
			("gpu/nvidia/rtx-9999-super", "GPU-aa"),
			("gpu/nvidia/rtx-9999-super", "GPU-bb")
		],
		"a card that fails is left out"
	);
	let g = &caps[0];
	assert_eq!(g.id, "gpu/nvidia/rtx-9999-super");
	assert_eq!(
		(g.attrs["mem_mb"].as_str(), g.attrs["mem_free_mb"].as_str()),
		("8192", "7168")
	);
	assert_eq!(
		(
			g.attrs["util"].as_str(),
			g.attrs["driver"].as_str(),
			g.attrs["count"].as_str()
		),
		("7", "999.12", "2")
	);

	let d = tempfile::tempdir().unwrap();
	let card = |name: &str, vendor: &str, device: &str| {
		let dev = d.path().join(name).join("device");
		std::fs::create_dir_all(&dev).unwrap();
		std::fs::write(dev.join("vendor"), format!("{vendor}\n")).unwrap();
		std::fs::write(dev.join("device"), format!("{device}\n")).unwrap();
		dev
	};
	let amd = card("card0", "0x1002", "0x1234");
	std::fs::write(amd.join("mem_info_vram_total"), (8u64 << 30).to_string()).unwrap();
	std::fs::write(amd.join("mem_info_vram_used"), (2u64 << 30).to_string()).unwrap();
	card("card1", "0x8086", "0xABCD");
	card("card2", "0x10de", "0x5678");
	std::fs::create_dir_all(d.path().join("card0-HDMI-A-1")).unwrap();
	let mut found = drm_gpus(d.path(), true);
	let ids: Vec<&str> = found.iter().map(|(_, c)| c.id.as_str()).collect();
	assert_eq!(ids, ["gpu/amd/0x1234", "gpu/intel/0xabcd"]);
	assert_eq!(
		(
			found[0].1.attrs["mem_mb"].as_str(),
			found[0].1.attrs["mem_free_mb"].as_str()
		),
		("8192", "6144")
	);
	assert!(
		drm_gpus(d.path(), false)
			.iter()
			.any(|(_, c)| c.id == "gpu/nvidia/0x5678")
	);
	name_amd_cards(&mut found, r#"{"card0": {"Card Series": "Some Radeon"}}"#);
	assert_eq!(found[0].1.attrs["name"], "Some Radeon");
}

/// ROCm numbers the KFD nodes that are GPUs, in numeric order; a CPU node has no `gpu_id`.
#[test]
fn amd_devices_are_numbered_as_rocm_does() {
	let d = tempfile::tempdir().unwrap();
	let node = |n: u32, gpu_id: u32, vendor: u32, device: u32| {
		let p = d.path().join(n.to_string());
		std::fs::create_dir_all(&p).unwrap();
		std::fs::write(p.join("gpu_id"), format!("{gpu_id}\n")).unwrap();
		let props = format!("cpu_cores_count 0\nvendor_id {vendor}\ndevice_id {device}\n");
		std::fs::write(p.join("properties"), props).unwrap();
	};
	node(0, 0, 0, 0);
	node(1, 111, 0x1002, 0x73bf);
	node(2, 222, 0x1002, 0x0040);
	node(10, 333, 0x1002, 0x73bf);
	let found = kfd_gpus(d.path());
	let ids: Vec<(&str, &str)> = found.iter().map(|d| (d.cap.as_str(), d.id.as_str())).collect();
	assert_eq!(
		ids,
		[
			("gpu/amd/0x73bf", "0"),
			("gpu/amd/0x0040", "1"),
			("gpu/amd/0x73bf", "2")
		]
	);
	assert!(kfd_gpus(&d.path().join("none")).is_empty());
}

#[test]
fn ollama_list() {
	let caps = parse_ollama_list(
		"NAME            ID              SIZE      MODIFIED\nqwen3:8b  0123abcd  5.2 GB  2 days ago\n",
	);
	assert_eq!(caps.len(), 1);
	assert_eq!(
		(caps[0].id.as_str(), caps[0].attrs["model"].as_str()),
		("ai/ollama/qwen3-8b", "qwen3:8b")
	);
}

#[tokio::test]
async fn refresh_with_fake_tools() {
	let bin = tempfile::tempdir().unwrap();
	let home = tempfile::tempdir().unwrap();
	fake_tool(bin.path(), "cargo", "echo 'cargo 1.99.0 (0000000 2030-01-01)'");
	fake_tool(bin.path(), "java", "echo 'openjdk version \"77.0.1\" 2030-01-01' >&2");
	fake_tool(
		bin.path(),
		"go",
		"[ \"$1\" = version ] && echo 'go version go1.98.3 linux/amd64'",
	);
	fake_tool(
		bin.path(),
		"nvidia-smi",
		"printf 'NVIDIA GeForce RTX 9999, 6144, 2048, 50, 999.1, GPU-aa\\nNVIDIA A1, 9, 9, 0, 999.1, GPU-bb\\n'; exit 15",
	);
	fake_tool(
		bin.path(),
		"nvcc",
		"echo 'nvcc: compiler'; echo 'Cuda compilation tools, release 99.4, V99.4.1'",
	);
	fake_tool(bin.path(), "docker", "[ \"$1\" = info ]");
	fake_tool(bin.path(), "podman", "exit 1");
	fake_tool(
		bin.path(),
		"ollama",
		"[ \"$1\" = list ] && printf 'NAME ID SIZE MODIFIED\\nqwen3:8b x 1 GB now\\n'",
	);
	let runner = |start: bool| RunnerConfig {
		run: "true".into(),
		start: start.then(|| "true".into()),
		..Default::default()
	};
	let declared = |id: &str, probe: Option<&str>, start: Option<bool>| CapabilityConfig {
		id: id.into(),
		probe: probe.map(String::from),
		runner: start.map(runner),
		..Default::default()
	};
	let cfg = Config {
		name: "node".into(),
		jobs: JobsConfig {
			probe_tools: ["cargo", "java", "go", "absent-tool"].map(String::from).to_vec(),
			..Default::default()
		},
		capabilities: vec![
			declared("vm/up", Some("true"), Some(false)),
			declared("vm/sleeping", Some("false"), Some(true)),
			declared("vm/broken", Some("exit 3"), Some(false)),
			declared("device/always", None, None),
		],
		..Default::default()
	};
	let mut p = Prober::new(&cfg, &Paths::from_home(home.path()), &bin.path().to_string_lossy());
	let caps = p.refresh().await;
	assert_eq!(find(&caps, "tool/cargo").version.as_deref(), Some("1.99.0"));
	assert_eq!(find(&caps, "tool/java").version.as_deref(), Some("77.0.1"));
	assert_eq!(find(&caps, "tool/go").version.as_deref(), Some("1.98.3"));
	assert!(!caps.iter().any(|c| c.id == "tool/absent-tool"));
	assert_eq!(find(&caps, "gpu/nvidia/rtx-9999").attrs["mem_free_mb"], "4096");
	assert_eq!(find(&caps, "gpu/cuda").version.as_deref(), Some("99.4"));
	let gpu = |cap: &str, id: &str| GpuDevice {
		cap: cap.into(),
		var: "CUDA_VISIBLE_DEVICES",
		id: id.into(),
	};
	let devices = p.gpu_devices();
	assert_eq!(
		devices.iter().filter(|d| d.id.starts_with("GPU-")).collect::<Vec<_>>(),
		[&gpu("gpu/nvidia/rtx-9999", "GPU-aa"), &gpu("gpu/nvidia/a1", "GPU-bb")]
	);
	find(&caps, "container/docker");
	assert!(!caps.iter().any(|c| c.id == "container/podman"));
	find(&caps, "ai/ollama/qwen3-8b");
	assert_eq!(find(&caps, "vm/up").state, CapState::Ready);
	assert!(find(&caps, "vm/up").runner);
	assert_eq!(find(&caps, "vm/sleeping").state, CapState::Startable);
	assert_eq!(find(&caps, "vm/broken").state, CapState::Down);
	assert_eq!(find(&caps, "device/always").state, CapState::Ready);
	assert!(caps.iter().any(|c| c.id.starts_with("os/")) && caps.iter().any(|c| c.id.starts_with("arch/")));
	assert_eq!(p.caps(), caps, "caps() returns the last refresh");
	assert!(p.load().cpus >= 1);
}

#[tokio::test]
async fn probes_time_out() {
	let bin = tempfile::tempdir().unwrap();
	fake_tool(bin.path(), "slow", "sleep 30");
	let t = std::time::Instant::now();
	assert!(run(&bin.path().join("slow"), &[], None, &[]).await.is_none());
	assert!(t.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn explicit_path_wins() {
	let cfg = Config {
		env: sc_config::EnvConfig {
			path: "/only/this".into(),
		},
		..Default::default()
	};
	assert_eq!(resolve_path(&cfg).await, "/only/this");
}

/// An X server that takes a connection and never answers (stuck, or grabbed by another client), and a display or bus
/// with a full queue, cost a sample a moment. The daemon waited for them without end, at its start too.
#[cfg(target_os = "linux")]
#[test]
fn a_silent_display_or_bus_holds_nothing_up() {
	use rustix::net::{AddressFamily, SocketAddrUnix, SocketType, bind, connect, listen, socket};
	// Display N of a host is TCP port 6000 + N.
	let (n, _silent) = (300..400)
		.find_map(|n| Some((n, std::net::TcpListener::bind(("127.0.0.1", 6000 + n)).ok()?)))
		.unwrap();
	let d = tempfile::tempdir().unwrap();
	let full = d.path().join("full");
	let addr = SocketAddrUnix::new(&full).unwrap();
	let new = || socket(AddressFamily::UNIX, SocketType::STREAM, None).unwrap();
	let full_socket = new();
	bind(&full_socket, &addr).unwrap();
	listen(&full_socket, 0).unwrap();
	let waiting = new();
	connect(&waiting, &addr).unwrap();
	let full = full.to_str().unwrap().to_string();
	let bus = format!("unix:path={full}");
	let (tx, rx) = std::sync::mpsc::channel();
	std::thread::spawn(move || {
		let mut p = Prober::new(&Config::default(), &Paths::from_home(Path::new("/nonexistent")), "");
		p.set_desktop_env(BTreeMap::from([("DISPLAY".into(), format!("127.0.0.1:{n}"))]));
		tx.send(p.x11_presence().is_none()).unwrap();
		tx.send(!presence::bus_live(&bus)).unwrap();
		let display = x11rb::reexports::x11rb_protocol::parse_display::ConnectAddress::Socket(full);
		tx.send(x11::connect(&display).is_err()).unwrap();
	});
	for what in ["silent display", "full bus", "full display"] {
		assert_eq!(rx.recv_timeout(Duration::from_secs(8)), Ok(true), "{what}");
	}
}

#[test]
fn desktop_env_parsing() {
	let env = b"HOME=/h\0DISPLAY=:1\0XAUTHORITY=/run/x/auth\0LANG=C\0DBUS_SESSION_BUS_ADDRESS=unix:path=/run/b\0";
	let m = presence::desktop_env_from(env).unwrap();
	assert_eq!(m.len(), 3);
	assert_eq!((m["DISPLAY"].as_str(), m["XAUTHORITY"].as_str()), (":1", "/run/x/auth"));
	assert!(presence::desktop_env_from(b"WAYLAND_DISPLAY=wayland-1\0").is_some());
	assert!(presence::desktop_env_from(b"HOME=/h\0DISPLAY=\0\xff\xfe\0").is_none());
}

#[test]
fn desktop_pick_prefers_a_live_bus() {
	let d = tempfile::tempdir().unwrap();
	let _session = std::os::unix::net::UnixListener::bind(d.path().join("bus")).unwrap();
	let _test = std::os::unix::net::UnixListener::bind(d.path().join("test")).unwrap();
	drop(std::os::unix::net::UnixListener::bind(d.path().join("stale")).unwrap());
	let addr = |n: &str| format!("unix:path={},guid=ab", d.path().join(n).display());
	let (live, test, stale, gone) = (addr("bus"), addr("test"), addr("stale"), addr("old"));
	assert!(presence::bus_live(&live));
	assert!(!presence::bus_live(&gone));
	assert!(d.path().join("stale").exists());
	assert!(!presence::bus_live(&stale), "a socket file nobody listens on");
	assert!(presence::bus_live(&format!("{gone};{live}")), "any address of a list");
	assert!(presence::bus_live("unix:abstract=/tmp/x"), "no path to check");
	assert!(!presence::bus_live(""));

	let env = |bus: Option<&str>| {
		let mut m = BTreeMap::from([("DISPLAY".to_string(), ":0".to_string())]);
		if let Some(b) = bus {
			m.insert("DBUS_SESSION_BUS_ADDRESS".into(), b.into());
		}
		m
	};
	// A login process without a bus and a container with its own come first by pid.
	let picked = presence::pick_desktop([env(None), env(Some(&gone)), env(Some(&live))].into_iter()).unwrap();
	assert_eq!(picked["DBUS_SESSION_BUS_ADDRESS"], live);
	assert!(desktop_env_live(&picked));
	let first = presence::pick_desktop([env(None), env(Some(&gone))].into_iter()).unwrap();
	assert!(
		!first.contains_key("DBUS_SESSION_BUS_ADDRESS"),
		"no live bus: the first one"
	);
	assert!(!desktop_env_live(&first));
	assert!(presence::pick_desktop(std::iter::empty()).is_none());
	// A test session's own bus comes first by pid; the bus most processes share wins.
	let envs = [
		env(Some(&test)),
		env(Some(&stale)),
		env(Some(&stale)),
		env(Some(&stale)),
		env(Some(&live)),
		env(Some(&live)),
	];
	let picked = presence::pick_desktop(envs.into_iter()).unwrap();
	assert_eq!(picked["DBUS_SESSION_BUS_ADDRESS"], live);
}

#[test]
fn display_numbers() {
	assert_eq!(presence::display_number(":0"), Some("0"));
	assert_eq!(presence::display_number(":12.0"), Some("12"));
	assert_eq!(presence::display_number("host:0"), None);
	assert_eq!(presence::display_number(":"), None);
	assert_eq!(presence::display_number("-screen"), None);
}

#[test]
fn only_a_persons_own_input_counts_as_theirs() {
	use x11::person_idle;
	const DAY: u64 = 86_400_000;
	let (own, xtest) = (true, false);
	// A keyboard, a mouse and a power button untouched since the last reset; a program moves the pointer.
	let away = [(own, DAY), (own, DAY + 3), (own, DAY + 1), (xtest, 10), (xtest, DAY)];
	assert_eq!(person_idle(&away, None), Some(DAY));
	let typing = [(own, 700), (own, DAY + 3), (own, DAY + 1), (xtest, 10), (xtest, DAY)];
	assert_eq!(person_idle(&typing, Some(9_000)), Some(700));
	// A player resets the screen saver: every device at once.
	let reset = [(own, 40), (own, 42), (own, 41), (xtest, 40), (xtest, 41)];
	assert_eq!(person_idle(&reset, Some(DAY)), Some(DAY), "the input before it stands");
	// A new device counts from the server's start.
	let new = [(own, 5_000), (own, 5_001), (own, 9 * DAY), (xtest, 5_000)];
	assert_eq!(person_idle(&new, Some(DAY)), Some(DAY));
	assert_eq!(
		person_idle(&[(xtest, 10), (xtest, DAY)], None),
		None,
		"no device of a person's"
	);
}

#[test]
fn presence_parsing() {
	let clients = vec!["".to_string(), "  ".to_string(), "Remote-Viewer".to_string()];
	assert!(presence::is_remote_viewer(Some("remote-viewer"), &clients));
	assert!(
		!presence::is_remote_viewer(Some("terminal"), &clients),
		"empty entries match nothing"
	);
	assert!(!presence::is_remote_viewer(None, &clients));
	assert_eq!(presence::parse_idle("1234\n"), Some(1234));
	assert_eq!(presence::parse_idle("1500.7 ms"), Some(1500));
	assert_eq!(presence::parse_idle("idle"), None);
	assert_eq!(x11::wm_class(b"term\0Term-Class\0").as_deref(), Some("term-class"));
	assert_eq!(x11::wm_class(b"only\0").as_deref(), Some("only"));
	assert_eq!(x11::wm_class(b""), None);
}

#[test]
fn xauthority_entries() {
	fn entry(fam: u16, addr: &[u8], num: &[u8], name: &[u8], data: &[u8]) -> Vec<u8> {
		let mut v = fam.to_be_bytes().to_vec();
		for f in [addr, num, name, data] {
			v.extend((f.len() as u16).to_be_bytes());
			v.extend(f);
		}
		v
	}
	let mut file = entry(256, b"other-host", b"1", b"MIT-MAGIC-COOKIE-1", b"wrong");
	file.extend(entry(256, b"this-host", b"0", b"MIT-MAGIC-COOKIE-1", b"zero"));
	file.extend(entry(256, b"this-host", b"1", b"XDM-AUTHORIZATION-1", b"other"));
	file.extend(entry(256, b"this-host", b"1", b"MIT-MAGIC-COOKIE-1", b"right"));
	let got = x11::xauth_cookie(&file, Family::LOCAL, b"this-host", 1).unwrap();
	assert_eq!(got, (b"MIT-MAGIC-COOKIE-1".to_vec(), b"right".to_vec()));
	assert!(x11::xauth_cookie(&file, Family::LOCAL, b"this-host", 2).is_none());
	let wild = entry(65535, b"", b"", b"MIT-MAGIC-COOKIE-1", b"any");
	assert_eq!(
		x11::xauth_cookie(&wild, Family::INTERNET, b"\x7f\0\0\x01", 5)
			.unwrap()
			.1,
		b"any"
	);
	assert!(
		x11::xauth_cookie(&file[..file.len() - 2], Family::LOCAL, b"this-host", 1).is_none(),
		"truncated"
	);
}

#[cfg(target_os = "macos")]
#[test]
fn macos_presence_load_and_os() {
	let home = tempfile::tempdir().unwrap();
	let p = Prober::new(
		&Config::default(),
		&Paths::from_home(home.path()),
		"/usr/bin:/bin:/usr/sbin:/sbin",
	);
	assert!(p.presence().idle_ms.is_some(), "ioreg gives the idle time");
	let l = p.load();
	assert!(
		l.mem_total_mb > 0 && l.mem_avail_mb <= l.mem_total_mb && l.disk_free_mb > 0,
		"{l:?}"
	);
	let caps = p.caps();
	let os = find(&caps, "os/macos");
	assert!(os.version.is_some() && os.attrs.contains_key("build"), "{os:?}");
	assert!(caps.iter().any(|c| c.id.starts_with("cpu/")), "{caps:?}");
}

#[test]
fn presence_from_command() {
	let home = tempfile::tempdir().unwrap();
	let mut cfg = Config {
		presence: PresenceConfig {
			source: "command".into(),
			idle_command: "echo 4321".into(),
			priority: 3,
			..Default::default()
		},
		notify: NotifyConfig {
			command: "notify".into(),
			..Default::default()
		},
		..Default::default()
	};
	let p = Prober::new(&cfg, &Paths::from_home(home.path()), "/usr/bin:/bin").presence();
	assert_eq!(p.idle_ms, Some(4321));
	assert!(p.can_notify && !p.can_fallback && !p.remote_viewer && p.focus.is_none());
	assert_eq!((p.priority, p.prompt_age_ms), (3, None));

	cfg.presence.idle_command = "sleep 5".into();
	let t = std::time::Instant::now();
	assert_eq!(
		Prober::new(&cfg, &Paths::from_home(home.path()), "/usr/bin:/bin")
			.presence()
			.idle_ms,
		None
	);
	assert!(t.elapsed() < Duration::from_secs(3), "1 s limit");

	cfg.presence.source = "none".into();
	cfg.notify.fallback_command = "mail".into();
	let p = Prober::new(&cfg, &Paths::from_home(home.path()), "").presence();
	assert!(p.idle_ms.is_none() && p.can_fallback);
}

#[test]
fn x11_without_display_is_unknown() {
	let home = tempfile::tempdir().unwrap();
	let mut cfg = Config::default();
	cfg.presence.source = "x11".into();
	let mut p = Prober::new(&cfg, &Paths::from_home(home.path()), "");
	p.set_desktop_env(BTreeMap::from([("DISPLAY".to_string(), "unix:9999".to_string())]));
	assert_eq!(p.presence().idle_ms, None, "no X server on display 9999");
}

/// A fake `/sys/class/net`, `/proc/net/route` and PATH.
struct FakeNet {
	dir: tempfile::TempDir,
}

impl FakeNet {
	fn new(route: &str) -> Self {
		let dir = tempfile::tempdir().unwrap();
		for d in ["sys", "bin"] {
			std::fs::create_dir_all(dir.path().join(d)).unwrap();
		}
		let header = "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n";
		std::fs::write(dir.path().join("route"), format!("{header}{route}")).unwrap();
		let f = Self { dir };
		f.iface("eth0", "1", &[]);
		f.iface("wlan0", "1", &["wireless"]);
		f.iface("tun0", "65534", &["tun_flags"]);
		f.iface("wg0", "65534", &[]);
		f.iface("usb0", "1", &[]);
		f.iface("rmnet_data0", "519", &[]);
		f.iface("hot0", "1", &[]);
		f.iface("odd0", "772", &[]);
		f
	}

	fn iface(&self, name: &str, ty: &str, extra: &[&str]) {
		let d = self.dir.path().join("sys").join(name);
		std::fs::create_dir_all(&d).unwrap();
		std::fs::write(d.join("type"), format!("{ty}\n")).unwrap();
		for e in extra {
			std::fs::create_dir_all(d.join(e)).unwrap();
		}
	}

	fn tool(&self, name: &str, body: &str) {
		fake_tool(&self.dir.path().join("bin"), name, body);
	}

	fn env(&self) -> net::NetEnv {
		net::NetEnv {
			path: self.dir.path().join("bin").to_string_lossy().into_owned(),
			sys: self.dir.path().join("sys"),
			route: self.dir.path().join("route"),
		}
	}
}

/// A default route line (`dest 0/0`) on `iface` with `metric`.
fn default_route(iface: &str, metric: u32) -> String {
	format!("{iface}\t00000000\t0101A8C0\t0003\t0\t0\t{metric}\t00000000\t0\t0\t0\n")
}

#[test]
fn interface_kinds() {
	let f = FakeNet::new("");
	let sys = f.dir.path().join("sys");
	let kind = |n: &str| net::iface_kind(&sys, n, &["hot".to_string(), String::new()]);
	assert_eq!(
		[
			"eth0",
			"wlan0",
			"tun0",
			"wg0",
			"usb0",
			"rmnet_data0",
			"hot0",
			"odd0",
			"missing0"
		]
		.map(kind),
		[
			"ethernet", "wifi", "tunnel", "tunnel", "cellular", "cellular", "cellular", "unknown", "unknown"
		]
	);
}

#[test]
fn uplink_and_metered() {
	let cfg = |metered: &str| Config {
		network: sc_config::NetworkConfig {
			metered: metered.into(),
			..Default::default()
		},
		..Default::default()
	};
	let lan = "eth0\t0001A8C0\t00000000\t0001\t0\t0\t0\t00FFFFFF\t0\t0\t0\n";
	let f = FakeNet::new(&format!(
		"{}{lan}{}",
		default_route("wlan0", 600),
		default_route("eth0", 100)
	));
	let n = net::net_info_in(&cfg("auto"), &f.env());
	assert_eq!(
		(n.uplink.as_str(), n.iface.as_str(), n.metered),
		("ethernet", "eth0", false),
		"lowest metric"
	);

	f.tool("nmcli", "case \"$6\" in eth0) echo 'yes (guessed)';; *) echo no;; esac");
	assert!(net::net_info_in(&cfg("auto"), &f.env()).metered);
	assert!(!net::net_info_in(&cfg("no"), &f.env()).metered, "the config overrides");

	// A tunnel as the default route: reported, but metered comes from the link under it.
	let f = FakeNet::new(&format!("{}{}", default_route("tun0", 50), default_route("wlan0", 600)));
	f.tool("nmcli", "case \"$6\" in wlan0) echo yes;; *) echo no;; esac");
	let n = net::net_info_in(&cfg("auto"), &f.env());
	assert_eq!(
		(n.uplink.as_str(), n.iface.as_str(), n.metered),
		("tunnel", "tun0", true)
	);

	let f = FakeNet::new(&default_route("rmnet_data0", 0));
	let n = net::net_info_in(&cfg("auto"), &f.env());
	assert_eq!(
		(n.uplink.as_str(), n.metered),
		("cellular", true),
		"cellular without nmcli counts as metered"
	);
	assert!(!net::net_info_in(&cfg("no"), &f.env()).metered);

	let f = FakeNet::new("");
	assert_eq!(net::net_info_in(&cfg("auto"), &f.env()).uplink, "unknown");
	assert!(
		net::net_info_in(&cfg("yes"), &f.env()).metered,
		"forced without a route"
	);
	f.tool("ip", "echo '192.0.2.1 via 10.0.0.1 dev wlan0 src 10.0.0.5 uid 1000'");
	assert_eq!(
		net::net_info_in(&cfg("auto"), &f.env()).iface,
		"wlan0",
		"policy routing: ask `ip route get`"
	);
}

#[test]
fn path_classes() {
	let f = FakeNet::new(&default_route("eth0", 100));
	f.tool(
		"ip",
		"case \"$4\" in \
		 192.168.1.5) echo 'local 192.168.1.5 dev lo table local src 192.168.1.5';; \
		 192.168.*) echo \"$4 dev eth0 src 192.168.1.5 uid 1000\";; \
		 100.100.*) echo \"$4 dev tun0 table 52 src 100.100.0.1 uid 1000\";; \
		 *) echo \"$4 via 192.168.1.1 dev eth0 src 192.168.1.5 uid 1000\";; esac",
	);
	let class = |addr: &str, hint: Option<&str>| {
		let p = net::classify_in(addr, hint, &f.env());
		(p.kind, p.via)
	};
	let pair = |k: &str, v: &str| (k.to_string(), v.to_string());
	assert_eq!(class("192.168.1.20", None), pair("lan", "ethernet"));
	assert_eq!(class("192.168.1.20:22", None), pair("lan", "ethernet"));
	assert_eq!(class("203.0.113.9", None), pair("remote", "ethernet"));
	assert_eq!(
		class("203.0.113.9", Some("wlan0")),
		pair("remote", "wifi"),
		"the hint names the interface"
	);
	assert_eq!(class("127.0.0.1", None).0, "local");
	assert_eq!(class("[::1]:22", None).0, "local");
	assert_eq!(class("192.168.1.5", None).0, "local", "this machine's own address");
	assert_eq!(class("not an address", None).0, "unknown");
	assert_eq!(
		class("100.100.1.2", None),
		pair("unknown", "ethernet"),
		"a tunnel without a way to ask"
	);

	f.tool(
		"tailscale",
		concat!(
			"[ \"$1\" = status ] && printf '%s' '{\"Peer\": {",
			"\"a\": {\"TailscaleIPs\": [\"100.100.1.2\"], \"Relay\": \"relay-1\", \"CurAddr\": \"\"}, ",
			"\"b\": {\"TailscaleIPs\": [\"100.100.1.3\", \"fd00::3\"], \"Relay\": \"relay-1\", ",
			"\"CurAddr\": \"192.168.1.30:41641\"}, ",
			"\"c\": {\"TailscaleIPs\": [\"100.100.1.4\"], \"Relay\": \"\", \"CurAddr\": \"198.51.100.7:41641\"}}}'"
		),
	);
	assert_eq!(class("100.100.1.2", None), pair("relayed", "ethernet"));
	assert_eq!(class("100.100.1.3", None), pair("lan", "ethernet"));
	assert_eq!(class("100.100.1.4", None), pair("remote", "ethernet"));
	assert_eq!(class("100.100.1.9", None).0, "unknown", "not a known peer");
}

#[test]
fn route_table_without_ip() {
	let lan = "eth0\t0001A8C0\t00000000\t0001\t0\t0\t0\t00FFFFFF\t0\t0\t0\n";
	let f = FakeNet::new(&format!("{}{lan}", default_route("wlan0", 600)));
	assert_eq!(
		net::classify_in("192.168.1.9", None, &f.env()).via,
		"ethernet",
		"longest prefix wins"
	);
	let p = net::classify_in("203.0.113.1", None, &f.env());
	assert_eq!((p.kind.as_str(), p.via.as_str()), ("remote", "wifi"));
}

#[tokio::test]
async fn classify_path_runs_off_the_runtime() {
	assert_eq!(classify_path("127.0.0.1", None).await.kind, "local");
}

#[test]
fn proc_stat_gives_busy_and_total_jiffies() {
	let text = "cpu  100 5 45 800 50 0 0 0 7 0\ncpu0 50 2 20 400 25 0 0 0 3 0\ncpu1 50 3 25 400 25 0 0 0 4 0\nintr 9\n";
	assert_eq!(
		parse_proc_stat(text),
		Some((150, 1000, 2)),
		"idle and iowait are not busy"
	);
	assert_eq!(parse_proc_stat("cpu  1 2\n"), None);
	assert_eq!(parse_proc_stat("intr 1\n"), None);
}

#[test]
fn the_meter_reads_this_machine_and_smooths_between_readings() {
	let mut m = Meter::new();
	let first = m.read();
	assert!(first.cpus >= 1);
	if Path::new("/proc/stat").exists() {
		assert_eq!(first.busy, None, "nothing to compare the first reading with");
		std::thread::sleep(Duration::from_millis(50));
		let b = m.read().busy.expect("a second reading measures");
		assert!((0.0..=f64::from(first.cpus.max(512))).contains(&b), "{b}");
	}
}

#[test]
fn a_test_load_file_replaces_what_is_measured_and_is_read_every_time() {
	let f = meter::parse_fake("cpus=0 busy=-1 load1=NaN mem_total_mb=x junk cpus=12 busy=2.5 other=1");
	assert_eq!(
		f,
		meter::parse_fake("cpus=12 busy=2.5"),
		"bad values and unknown keys are left out"
	);
	let d = tempfile::tempdir().unwrap();
	let file = d.path().join("load");
	std::fs::write(&file, "cpus=16 busy=2.5 mem_total_mb=16000 mem_avail_mb=4000").unwrap();
	let mut m = Meter::with_fake(file.clone());
	let r = m.read();
	assert_eq!(
		(r.cpus, r.busy, r.mem_total_mb, r.mem_avail_mb),
		(16, Some(2.5), Some(16000), Some(4000))
	);
	std::fs::write(&file, "busy=12").unwrap();
	let r = m.read();
	assert_eq!(r.busy, Some(12.0));
	assert_eq!(
		r.cpus,
		std::thread::available_parallelism().unwrap().get() as u32,
		"the rest is measured"
	);
	let mut l = Load::default();
	meter::parse_fake("cpus=8 busy=6 mem_avail_mb=100").apply_load(&mut l);
	assert_eq!(
		(l.cpus, l.load1, l.mem_avail_mb),
		(8, 6.0, 100),
		"busy stands in for load1"
	);
}

/// `sandbox/podman` only where podman can hold a job to its limits (A8 of the agent-surface review). Rootless podman
/// 5.4 without a systemd user session reports v2 and the controllers, but runs on `cgroupfs` and ignores the limits.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn podman_is_a_sandbox_only_with_cgroup_v2_the_controllers_delegated_and_systemd() {
	let all = r#"["cpuset","cpu","io","memory","hugetlb","pids"]"#;
	let cases = [
		(
			format!(r#"{{"host":{{"cgroupVersion":"v2","cgroupManager":"systemd","cgroupControllers":{all}}}}}"#),
			true,
		),
		(
			format!(r#"{{"host":{{"cgroupVersion":"v2","cgroupManager":"cgroupfs","cgroupControllers":{all}}}}}"#),
			false,
		),
		(
			format!(r#"{{"host":{{"cgroupVersion":"v2","cgroupControllers":{all}}}}}"#),
			false,
		),
		(
			format!(r#"{{"host":{{"cgroupVersion":"v1","cgroupManager":"systemd","cgroupControllers":{all}}}}}"#),
			false,
		),
		(
			r#"{"host":{"cgroupVersion":"v2","cgroupManager":"systemd","cgroupControllers":["cpu","pids"]}}"#.into(),
			false,
		),
		(r#"{"host":{"cgroupVersion":"v2"}}"#.into(), false),
		("host: cgroupVersion v2".into(), false),
	];
	for (info, want) in cases {
		let caps = podman_caps(&info, RUN_HELP, RM_HELP, DEFAULT_IMAGE).await;
		assert_eq!(caps.iter().any(|c| c.id == "sandbox/podman"), want, "{info}");
		assert_eq!(ready(&caps), want, "{info}");
	}

	// Limits held, but no image or an old podman: listed down, with what to do on this node.
	let good = format!(r#"{{"host":{{"cgroupVersion":"v2","cgroupManager":"systemd","cgroupControllers":{all}}}}}"#);
	for (image, run_help, rm_help, why) in [
		(DEFAULT_IMAGE, RUN_HELP, RM_HELP, None),
		("missing:1", RUN_HELP, RM_HELP, Some("podman pull missing:1")),
		("", RUN_HELP, RM_HELP, Some("no [sandbox] image is set")),
		(
			DEFAULT_IMAGE,
			"      --stop-timeout uint   Timeout",
			RM_HELP,
			Some("podman 4.0"),
		),
		(
			DEFAULT_IMAGE,
			"      --health-timeout string   Health timeout",
			RM_HELP,
			Some("podman 4.0"),
		),
		(DEFAULT_IMAGE, "", RM_HELP, Some("podman 4.0")),
		(
			DEFAULT_IMAGE,
			RUN_HELP,
			"  -f, --force   Force removal",
			Some("podman 4.0"),
		),
		(
			DEFAULT_IMAGE,
			RUN_HELP,
			"      --timeout uint   Seconds",
			Some("podman 4.0"),
		),
	] {
		let caps = podman_caps(&good, run_help, rm_help, image).await;
		let case = format!("image={image:?} run={run_help:?} rm={rm_help:?}");
		assert_eq!(ready(&caps), why.is_none(), "{case}: {caps:?}");
		if let Some(w) = why {
			let c = caps.iter().find(|c| c.id == "sandbox/podman").expect(&case);
			assert!(c.state == CapState::Down && c.description.contains(w), "{case}: {c:?}");
		}
	}
}

#[cfg(target_os = "linux")]
const DEFAULT_IMAGE: &str = "docker.io/library/debian:stable-slim";
#[cfg(target_os = "linux")]
const RUN_HELP: &str = "      --timeout uint   Maximum length of time";
#[cfg(target_os = "linux")]
const RM_HELP: &str = "  -t, --time int   Seconds to wait for stop";

#[cfg(target_os = "linux")]
fn ready(caps: &[Capability]) -> bool {
	caps.iter()
		.any(|c| c.id == "sandbox/podman" && c.state == CapState::Ready)
}

/// The podman sandbox caps with a fake podman: `info` prints `info`, only `DEFAULT_IMAGE` exists, and the help
/// texts of `run` and `rm` are given.
#[cfg(target_os = "linux")]
async fn podman_caps(info: &str, run_help: &str, rm_help: &str, image: &str) -> Vec<Capability> {
	let bin = tempfile::tempdir().unwrap();
	let json = bin.path().join("info.json");
	std::fs::write(&json, format!("{info}\n")).unwrap();
	fake_tool(
		bin.path(),
		"podman",
		&format!(
			"case \"$1 $2\" in \
			 'info --format') [ \"$3\" = json ] && while read -r l; do echo \"$l\"; done < '{}' ;; \
			 'image exists') [ \"$3\" = -- ] && [ \"$4\" = '{DEFAULT_IMAGE}' ] ;; \
			 'run --help') echo '{run_help}' ;; \
			 'rm --help') echo '{rm_help}' ;; \
			 *) exit 1 ;; \
			 esac",
			json.display()
		),
	);
	let cfg = sc_config::SandboxConfig {
		backend: sc_config::SandboxBackend::Podman,
		image: image.into(),
		..Default::default()
	};
	sandbox_caps(cfg, bin.path().to_string_lossy().into()).await
}
