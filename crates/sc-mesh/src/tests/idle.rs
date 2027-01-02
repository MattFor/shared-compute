//! What an idle mesh sends: bytes per link and hour for the shapes the budgets are set for, on tokio's paused clock.
//! Only timers move with it; `now_ms` stays the wall clock, so liveness and age rules are tested elsewhere.

use super::*;

/// The shapes the idle budget is measured on.
#[derive(Clone, Copy, Debug)]
enum Shape {
	/// Four nodes, each linked to every other.
	Full,
	/// Two hubs linked to every node, two leaves linked only to the hubs (the live mesh).
	HubsLeaves,
	/// One hub and its leaves, all in one group on the hub (each leaf a group peer, the hub in a group on each
	/// leaf); the leaves know each other through the hub's introductions.
	Star(usize),
	/// Hubs in a chain, each with its leaves; every node has every other in its config.
	Stars { hubs: usize, leaves: usize },
}

/// Hand every event a node emits to nobody, so a long idle run never fills its channel.
fn drain(t: &mut T) {
	let mut rx = std::mem::replace(&mut t.rx, mpsc::channel(1).1);
	tokio::spawn(async move { while rx.recv().await.is_some() {} });
}

/// A `NodeInfo` the size of a real one: its config peers (name and key each), the probed capabilities of a
/// developer machine and a few agent sessions.
fn busy_info(peers: &[&Arc<Identity>]) -> NodeInfo {
	let caps = (0..40)
		.map(|i| sc_proto::Capability {
			id: format!("tool/probe-{i}"),
			version: Some("1.2.3".into()),
			description: "a probed tool on this machine".into(),
			..Default::default()
		})
		.collect();
	let sessions = (0..4)
		.map(|i| sc_proto::SessionInfo {
			agent: "claude".into(),
			id: format!("0e5c3a1f-6a7b-4c2d-9e8f-{i:012}"),
			cwd: format!("/home/alice/work/project-{i}"),
			hooks: true,
			..Default::default()
		})
		.collect();
	NodeInfo {
		os: "linux".into(),
		arch: "x86_64".into(),
		hostname: "desktop".into(),
		caps,
		sessions,
		..vouch(peers)
	}
}

/// A mesh of `shape`, every node able to seal to every node it knows.
async fn idle_mesh(shape: Shape) -> Vec<T> {
	use Permission::{Introduce, Message};
	let mut nodes = match shape {
		Shape::Full | Shape::HubsLeaves => {
			let names = match shape {
				Shape::Full => ["a", "b", "c", "d"],
				_ => ["h1", "h2", "l1", "l2"],
			};
			let ids: Vec<Arc<Identity>> = names.map(ident).to_vec();
			let v = full(&ids.iter().collect::<Vec<_>>());
			for (t, me) in v.iter().zip(&ids) {
				let others: Vec<&Arc<Identity>> = ids.iter().filter(|o| o.name != me.name).collect();
				t.local.send_replace(busy_info(&others));
			}
			v
		}
		Shape::Stars { hubs, leaves } => {
			let ids: Vec<Arc<Identity>> = (0..hubs * (leaves + 1)).map(|i| ident(&format!("n{i}"))).collect();
			let v = full(&ids.iter().collect::<Vec<_>>());
			for (i, t) in v.iter().enumerate() {
				let linked = |j: usize| edges(hubs, leaves).any(|e| e == (i, j) || e == (j, i));
				let near: Vec<&Arc<Identity>> = (0..ids.len()).filter(|j| linked(*j)).map(|j| &ids[j]).collect();
				t.local.send_replace(busy_info(&near));
			}
			v
		}
		Shape::Star(leaves) => {
			let hub = ident("hub");
			let leaves: Vec<Arc<Identity>> = (1..=leaves).map(|i| ident(&format!("leaf{i}"))).collect();
			let group = |name: &str, allow: Vec<Permission>| GroupConfig {
				name: name.into(),
				allow,
				..Default::default()
			};
			let member = |id: &Identity, g: &str, allow: &[Permission]| PeerConfig {
				group: Some(g.into()),
				..peer(id, allow)
			};
			let mut ch = cfg(&hub, leaves.iter().map(|l| member(l, "team", &[Message])).collect());
			ch.groups = vec![group("team", vec![Message])];
			let h = start(&hub, ch);
			h.local.send_replace(busy_info(&leaves.iter().collect::<Vec<_>>()));
			let mut v = vec![h];
			for l in &leaves {
				let mut cl = cfg(l, vec![member(&hub, "hub", &[Message, Introduce])]);
				cl.groups = vec![group("hub", vec![Message, Introduce])];
				let t = start(l, cl);
				t.local.send_replace(busy_info(&[&hub]));
				v.push(t);
			}
			v
		}
	};
	let pairs: Vec<(usize, usize)> = match shape {
		Shape::Full => vec![(0, 1), (0, 2), (0, 3), (1, 2), (1, 3), (2, 3)],
		Shape::HubsLeaves => vec![(0, 1), (0, 2), (0, 3), (1, 2), (1, 3)],
		Shape::Star(n) => (1..=n).map(|i| (0, i)).collect(),
		Shape::Stars { hubs, leaves } => edges(hubs, leaves).collect(),
	};
	for (i, j) in pairs {
		link(&nodes[i], &nodes[j]);
	}
	for t in &mut nodes {
		drain(t);
	}
	let names: Vec<String> = nodes.iter().map(T::name).collect();
	until("every node can seal to every other", || {
		nodes.iter().all(|t| names.iter().all(|n| *n == t.name() || t.ready(n)))
	})
	.await;
	nodes
}

/// The links of [`Shape::Stars`]: the hubs are the first nodes, then come the leaves of each.
fn edges(hubs: usize, leaves: usize) -> impl Iterator<Item = (usize, usize)> {
	let chain = (1..hubs).map(|h| (h - 1, h));
	chain.chain((0..hubs * leaves).map(move |l| (l / leaves, hubs + l)))
}

/// Bytes each node sent on each of its links so far, by kind: `(from, to) -> kind -> bytes`.
fn sent_by_link(nodes: &[T]) -> BTreeMap<(String, String), BTreeMap<String, u64>> {
	let mut out = BTreeMap::new();
	for t in nodes {
		for l in t.mesh.links().0 {
			let kinds = l.sent.into_iter().map(|(k, c)| (k, c.bytes)).collect();
			out.insert((t.name(), l.peer), kinds);
		}
	}
	out
}

/// One idle hour of `shape` on the paused clock: what each node sent on each link, by kind.
async fn idle_hour(shape: Shape) -> BTreeMap<(String, String), BTreeMap<String, u64>> {
	let nodes = idle_mesh(shape).await;
	// Past the first gossip rounds after the links came up.
	tokio::time::sleep(Duration::from_secs(120)).await;
	let start = sent_by_link(&nodes);
	tokio::time::sleep(Duration::from_secs(3600)).await;
	let end = sent_by_link(&nodes);
	let mut hour = BTreeMap::new();
	for (dir, kinds) in end {
		let was = start.get(&dir).cloned().unwrap_or_default();
		let d: BTreeMap<String, u64> = kinds
			.into_iter()
			.map(|(k, b)| {
				let w = was.get(&k).copied().unwrap_or(0);
				(k, b - w)
			})
			.filter(|(_, b)| *b > 0)
			.collect();
		hour.insert(dir, d);
	}
	for t in &nodes {
		t.mesh.shutdown().await;
	}
	hour
}

/// Idle bytes per link and direction in an hour, for each shape (`cargo test -p sc-mesh idle_traffic --
/// --nocapture` prints them), within a budget. Before link beats the most was 1.76 MB (Full), 3.0 MB (HubsLeaves) and
/// 8.3 MB (Star, hub to leaf); now 94 KB, 157 KB and 412 KB.
#[tokio::test(start_paused = true)]
async fn idle_traffic_per_link_and_hour() {
	for (shape, budget) in [
		(Shape::Full, 120_000),
		(Shape::HubsLeaves, 200_000),
		(Shape::Star(6), 450_000),
	] {
		let hour = idle_hour(shape).await;
		println!("{shape:?}: bytes per link and hour (per day: x24)");
		for ((from, to), kinds) in &hour {
			let total: u64 = kinds.values().sum();
			println!("  {from:>6} -> {to:<6} {total:>9}  {kinds:?}");
			assert!(total <= budget, "{shape:?} {from} -> {to}: {total} bytes over {budget}");
		}
	}
}

/// What 40 idle nodes cost in a minute, in a star and in a chain of stars: frames sent, bytes on the busiest link
/// and CPU time of the whole process (`cargo test --release -p shared-compute-mesh forty -- --ignored --nocapture`).
#[tokio::test(start_paused = true)]
#[ignore = "minutes of CPU time; prints numbers (reads CPU time from /proc)"]
async fn forty_idle_nodes() {
	let cpu = || {
		let s = std::fs::read_to_string("/proc/self/stat").unwrap();
		let f: Vec<&str> = s.rsplit(") ").next().unwrap().split(' ').collect();
		(f[11].parse::<f64>().unwrap() + f[12].parse::<f64>().unwrap()) / 100.0
	};
	const MINUTES: u64 = 20;
	for shape in [
		Shape::Star(9),
		Shape::Star(19),
		Shape::Star(39),
		Shape::Stars { hubs: 4, leaves: 4 },
		Shape::Stars { hubs: 4, leaves: 9 },
	] {
		let (wall, up) = (Instant::now(), cpu());
		let nodes = idle_mesh(shape).await;
		let count = || -> (u64, BTreeMap<String, u64>, Vec<u64>) {
			let (mut frames, mut kinds, mut links) = (0, BTreeMap::new(), Vec::new());
			for l in nodes.iter().flat_map(|t| t.mesh.links().0) {
				links.push(l.sent.values().map(|c| c.bytes).sum());
				for (k, c) in l.sent {
					frames += c.frames;
					*kinds.entry(k).or_default() += c.frames;
				}
			}
			(frames, kinds, links)
		};
		tokio::time::sleep(Duration::from_secs(120)).await;
		println!(
			"{shape:?}: {:.1} s CPU, {:.0} s to come up",
			cpu() - up,
			wall.elapsed().as_secs_f64()
		);
		let (was, start) = (count(), cpu());
		tokio::time::sleep(Duration::from_secs(60 * MINUTES)).await;
		let (now, end) = (count(), cpu());
		let per = |x: u64| x as f64 / MINUTES as f64;
		let busiest = now.2.iter().zip(&was.2).map(|(n, w)| n - w).max().unwrap_or(0);
		let kinds: BTreeMap<_, _> = (now.1.iter())
			.map(|(k, n)| (k, per(n - was.1.get(k).unwrap_or(&0))))
			.filter(|(_, n)| *n > 0.0)
			.collect();
		println!(
			"  a minute: {:.0} frames {kinds:?}, {:.0} bytes on the busiest link, {:.3} s CPU",
			per(now.0 - was.0),
			per(busiest),
			(end - start) / MINUTES as f64
		);
		for t in &nodes {
			t.mesh.shutdown().await;
		}
	}
}
