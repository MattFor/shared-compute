//! Reading what macOS and Windows tools print. Plain functions of their output, so every OS tests them.
// Each OS calls only its own parsers; the tests call them all.
#![allow(dead_code)]

use crate::{bump_count, cap, slug};
use sc_proto::Capability;
use serde_json::Value;

/// Fill `os/linux` from an `os-release` file and the start of `/bin/sh`, whose ELF header names the C library's loader.
pub(crate) fn linux_details(release: &str, sh: &[u8], c: &mut Capability) {
	let value = |key: &str| {
		let v = release.lines().find_map(|l| l.strip_prefix(key)?.strip_prefix('='))?;
		let v = v.trim().trim_matches(['"', '\'']);
		(!v.is_empty()).then(|| v.to_lowercase())
	};
	c.version = value("VERSION_ID");
	for (attr, key) in [("distro", "ID"), ("like", "ID_LIKE")] {
		c.attrs.extend(value(key).map(|v| (attr.to_string(), v)));
	}
	let names = |loader: &str| sh.windows(loader.len()).any(|w| w == loader.as_bytes());
	let libc = [("musl", "ld-musl"), ("glibc", "ld-linux")]
		.into_iter()
		.find(|(_, l)| names(l));
	c.attrs
		.extend(libc.map(|(name, _)| ("libc".to_string(), name.to_string())));
}

/// `cpu/<vendor>` from a CPU vendor id (`GenuineIntel`, `AuthenticAMD`, `Apple`), the core count and the model.
pub(crate) fn cpu_cap(vendor_id: &str, cores: usize, model: &str) -> Capability {
	let vendor = match vendor_id {
		"GenuineIntel" => "intel".into(),
		"AuthenticAMD" => "amd".into(),
		other => slug(other),
	};
	let mut c = cap(&format!("cpu/{vendor}"), "CPU");
	if cores > 0 {
		c.attrs.insert("cores".into(), cores.to_string());
	}
	let model = model.trim();
	if !model.is_empty() {
		c.description = model.into();
		c.attrs.insert("model".into(), model.into());
	}
	c
}

/// One GPU as `gpu/<vendor>/<model>`, the vendor's name left out of the model; identical cards share one
/// capability with `count`.
fn push_gpu(out: &mut Vec<Capability>, vendor: &str, name: &str, attrs: &[(&str, String)]) {
	let model: Vec<&str> = name
		.split_whitespace()
		.filter(|w| !w.eq_ignore_ascii_case(vendor) && !w.eq_ignore_ascii_case("geforce"))
		.collect();
	let mut c = cap(&format!("gpu/{vendor}/{}", slug(&model.join(" "))), name);
	for (k, v) in attrs {
		c.attrs.insert((*k).into(), v.clone());
	}
	match out.iter_mut().find(|x| x.id == c.id) {
		Some(x) => bump_count(x),
		None => out.push(c),
	}
}

/// A vendor name as a capability segment: `sppci_vendor_amd`, `AMD (0x1002)`, `Intel` give `amd`, `amd`, `intel`.
fn vendor_slug(v: &str) -> String {
	let v = v.strip_prefix("sppci_vendor_").unwrap_or(v);
	let v = v.split(" (").next().unwrap_or(v);
	match slug(v).as_str() {
		"nvidia-corporation" => "nvidia".into(),
		"advanced-micro-devices-inc" | "ati" => "amd".into(),
		"intel-corporation" => "intel".into(),
		s => s.into(),
	}
}

/// `1536 MB`, `8 GB` as MB.
fn size_mb(s: &str) -> Option<u64> {
	let mut w = s.split_whitespace();
	let n: u64 = w.next()?.parse().ok()?;
	match w.next()?.to_ascii_uppercase().as_str() {
		"MB" => Some(n),
		"GB" => Some(n * 1024),
		_ => None,
	}
}

/// GPUs in `system_profiler SPDisplaysDataType -json`: vendor, model, VRAM (`mem_mb`), cores and Metal family.
pub(crate) fn system_profiler_gpus(json: &str) -> Vec<Capability> {
	let Ok(v) = serde_json::from_str::<Value>(json) else {
		return vec![];
	};
	let mut out = Vec::new();
	for g in v["SPDisplaysDataType"].as_array().into_iter().flatten() {
		let s = |k: &str| g.get(k).and_then(Value::as_str).filter(|s| !s.is_empty());
		let Some(name) = s("sppci_model") else { continue };
		let vendor =
			s("spdisplays_vendor").map_or_else(|| slug(name.split_whitespace().next().unwrap_or("")), vendor_slug);
		let mut attrs = Vec::new();
		if let Some(mb) = s("spdisplays_vram").or(s("spdisplays_vram_shared")).and_then(size_mb) {
			attrs.push(("mem_mb", mb.to_string()));
		}
		if let Some(cores) = s("sppci_cores") {
			attrs.push(("cores", cores.into()));
		}
		if let Some(metal) = s("spdisplays_mtlgpufamilysupport") {
			attrs.push(("metal", metal.trim_start_matches("spdisplays_").into()));
		}
		push_gpu(&mut out, &vendor, name, &attrs);
	}
	out
}

/// Whether `pmset -g batt` says the Mac runs on its battery.
pub(crate) fn pmset_on_battery(text: &str) -> bool {
	text.contains("'Battery Power'")
}

/// Milliseconds since the last input from `ioreg -c IOHIDSystem` (`"HIDIdleTime" = <nanoseconds>`).
pub(crate) fn ioreg_idle_ms(text: &str) -> Option<u64> {
	let line = text.lines().find(|l| l.contains("\"HIDIdleTime\""))?;
	let ns: u64 = line.rsplit('=').next()?.trim().parse().ok()?;
	Some(ns / 1_000_000)
}

/// GPUs and the battery from the CIM query of `sys::windows` (`{"g": [Win32_VideoController...], "b": [status...]}`).
/// Only NVIDIA (unless `nvidia-smi` listed them), AMD, Intel and Qualcomm devices count: the basic display adapter
/// and virtual ones are no GPU to run work on. `BatteryStatus` 1 is discharging.
pub(crate) fn windows_cim(json: &str, have_nvidia: bool) -> (Vec<Capability>, bool) {
	let Ok(v) = serde_json::from_str::<Value>(json) else {
		return (vec![], false);
	};
	let list = |k: &str| match &v[k] {
		Value::Array(a) => a.clone(),
		Value::Null => vec![],
		one => vec![one.clone()],
	};
	let mut out = Vec::new();
	for g in list("g") {
		let s = |k: &str| g.get(k).and_then(Value::as_str).unwrap_or("").trim().to_string();
		let pnp = s("PNPDeviceID").to_ascii_uppercase();
		let vendor = match pnp.split("VEN_").nth(1).map(|r| r.get(..4).unwrap_or(r)) {
			Some("10DE") if !have_nvidia => "nvidia",
			Some("1002") => "amd",
			Some("8086") => "intel",
			Some("QCOM") | Some("5143") => "qualcomm",
			_ => continue,
		};
		let mut attrs = Vec::new();
		// AdapterRAM is 32 bits: cards with 4 GB or more report at most that.
		if let Some(b) = g.get("AdapterRAM").and_then(Value::as_u64).filter(|b| *b > 0) {
			attrs.push(("mem_mb", (b >> 20).to_string()));
		}
		let driver = s("DriverVersion");
		if !driver.is_empty() {
			attrs.push(("driver", driver));
		}
		push_gpu(&mut out, vendor, &s("Name"), &attrs);
	}
	let on_battery = list("b").iter().any(|b| b.as_u64() == Some(1));
	(out, on_battery)
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn cpus_from_vendor_ids() {
		let c = cpu_cap("GenuineIntel", 8, " Some CPU @ 3.0GHz ");
		assert_eq!((c.id.as_str(), c.attrs["cores"].as_str()), ("cpu/intel", "8"));
		assert_eq!(c.attrs["model"], "Some CPU @ 3.0GHz");
		assert_eq!(cpu_cap("Apple", 10, "Apple M2").id, "cpu/apple");
	}

	#[test]
	fn macos_gpus_battery_idle() {
		let sp = r#"{"SPDisplaysDataType": [
			{"_name": "Apple M2", "sppci_model": "Apple M2", "spdisplays_vendor": "sppci_vendor_Apple",
			 "sppci_cores": "10", "spdisplays_mtlgpufamilysupport": "spdisplays_metal3"},
			{"_name": "Radeon Pro 5500M", "sppci_model": "AMD Radeon Pro 5500M", "spdisplays_vendor": "sppci_vendor_amd",
			 "spdisplays_vram": "8 GB"},
			{"_name": "Display"}
		]}"#;
		let g = system_profiler_gpus(sp);
		let ids: Vec<&str> = g.iter().map(|c| c.id.as_str()).collect();
		assert_eq!(
			ids,
			["gpu/apple/m2", "gpu/amd/radeon-pro-5500m"],
			"an entry without a model is no GPU"
		);
		assert_eq!(
			(g[0].attrs["cores"].as_str(), g[0].attrs["metal"].as_str()),
			("10", "metal3")
		);
		assert_eq!(g[1].attrs["mem_mb"], "8192");
		assert!(system_profiler_gpus("not json").is_empty());

		assert!(pmset_on_battery(
			"Now drawing from 'Battery Power'\n -InternalBattery-0 80%; discharging"
		));
		assert!(!pmset_on_battery("Now drawing from 'AC Power'\n"));

		let io = "    | |   \"HIDIdleTime\" = 2500000000\n    | |   \"HIDIdleTimeDelta\" = 1\n";
		assert_eq!(ioreg_idle_ms(io), Some(2500));
		assert_eq!(ioreg_idle_ms("nothing"), None);
	}

	#[test]
	fn windows_gpus_and_battery() {
		let one = r#"{"g":[{"Name":"Red Hat VirtIO GPU DOD controller","AdapterCompatibility":"Red Hat, Inc.",
			"AdapterRAM":0,"DriverVersion":"100.1","PNPDeviceID":"PCI\\VEN_1AF4&DEV_1050"}],"b":[]}"#;
		assert_eq!(windows_cim(one, false), (vec![], false), "virtual adapters are no GPU");
		let many = r#"{"g":[
			{"Name":"NVIDIA GeForce RTX 9999","AdapterRAM":4293918720,"DriverVersion":"32.0","PNPDeviceID":"PCI\\VEN_10DE&DEV_2684"},
			{"Name":"Intel(R) UHD Graphics","AdapterRAM":1073741824,"PNPDeviceID":"PCI\\VEN_8086&DEV_9A49"},
			{"Name":"Intel(R) UHD Graphics","AdapterRAM":1073741824,"PNPDeviceID":"PCI\\VEN_8086&DEV_9A49"}
		],"b":[2, 1]}"#;
		let (g, batt) = windows_cim(many, false);
		let ids: Vec<&str> = g.iter().map(|c| c.id.as_str()).collect();
		assert_eq!(ids, ["gpu/nvidia/rtx-9999", "gpu/intel/intel-r-uhd-graphics"]);
		assert_eq!(g[0].attrs["mem_mb"], "4095");
		assert_eq!(g[1].attrs["count"], "2");
		assert!(batt);
		let (g, _) = windows_cim(many, true);
		assert_eq!(g.len(), 1, "nvidia-smi already listed the NVIDIA card");
		// One battery, one adapter: ConvertTo-Json would print objects, but the query wraps both in arrays.
		let (_, batt) = windows_cim(r#"{"g":null,"b":2}"#, false);
		assert!(!batt);
	}

	#[test]
	fn text_from_tools_may_hold_any_characters() {
		let base =
			r#"{"g":[{"Name":"NVIDIA GeForce","DriverVersion":"1.0","PNPDeviceID":"PCI\\VEN_10DE&DEV_2684"}],"b":[1]}"#;
		let profiler = r#"{"SPDisplaysDataType":[{"sppci_model":"Apple M2","sppci_cores":"10"}]}"#;
		let io = r#"| "HIDIdleTime" = 2500000000"#;
		for odd in ["é", "€", "日本", "𝄞", "\u{301}"] {
			for text in [base, profiler, io] {
				for (i, _) in text.char_indices() {
					let t = format!("{}{odd}{}", &text[..i], &text[i..]);
					let _ = windows_cim(&t, false);
					let _ = system_profiler_gpus(&t);
					let _ = (ioreg_idle_ms(&t), pmset_on_battery(&t));
					let _ = cpu_cap(&t, 4, &t);
				}
			}
		}
	}
}
