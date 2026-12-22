//! `shared-compute as-admin COMMAND` (Windows): a command with an administrator's rights and no UAC prompt, through the
//! scheduled task that the owner registered (`allow-root`). This side is an ordinary process: it listens on a private
//! pipe and starts the task, which runs `as-admin --serve FILE` elevated. That side connects back, runs the command and
//! sends its output. Not the other way round, since an ordinary process may not write to an elevated one's pipe.
//! Whoever ends the job cannot reach an elevated process, so the elevated side ends the command when the pipe closes.

use anyhow::{Context, Result, bail};
use sc_config::{Paths, os};
use sc_transport::local;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

/// How long the task may take to start and connect.
const START: Duration = Duration::from_secs(30);
/// How long the output may go on after the command ended (something it left behind holds it open).
const REST: Duration = Duration::from_secs(2);

/// `RunEx` with "ignore constraints": Task Scheduler else keeps a task waiting on battery power.
const RUN_TASK: &str = "$ErrorActionPreference = 'Stop'; $s = New-Object -ComObject Schedule.Service; $s.Connect(); \
	$null = $s.GetFolder('\\').GetTask($env:SC_TASK).RunEx($env:SC_AT, 2, 0, $null)";

#[derive(Serialize, Deserialize)]
struct Request {
	argv: Vec<String>,
	cwd: String,
	env: BTreeMap<String, String>,
}

/// What a frame holds; its length and bytes follow.
const OUT: u8 = b'o';
const ERR: u8 = b'e';
const EXIT: u8 = b'x';
const FAILED: u8 = b'!';

/// Run `argv` elevated and pass on its output; the exit code is the command's.
pub(crate) async fn run(paths: &Paths, argv: Vec<String>) -> Result<i32> {
	// The file holds the pipe's secret, so it lies in a folder of this user alone.
	std::fs::create_dir_all(&paths.state_dir)?;
	let at = paths
		.state_dir
		.join(format!("admin-{}.sock", sc_proto::MsgId::random()));
	let mut listener = local::Listener::bind(&at).context("making the pipe")?;
	let started = async {
		let mut ps = tokio::process::Command::new("powershell");
		ps.args(["-NoProfile", "-NonInteractive", "-Command", RUN_TASK])
			.env("SC_TASK", sc_caps::ROOT_TASK)
			.env("SC_AT", &at);
		let o = ps.stdin(Stdio::null()).output().await.context("starting PowerShell")?;
		if !o.status.success() {
			bail!(
				"{}",
				String::from_utf8_lossy(&o.stderr).lines().next().unwrap_or_default()
			);
		}
		Ok(listener.accept().await?)
	};
	let conn = tokio::time::timeout(START, started).await;
	let _ = std::fs::remove_file(&at);
	let conn = match conn {
		Ok(Ok(c)) => c,
		Ok(Err(e)) => bail!(
			"the task {} did not start ({e:#}): the owner follows `shared-compute allow-root`",
			sc_caps::ROOT_TASK
		),
		Err(_) => bail!(
			"the task {} did not answer in {START:?}: it runs only while this user is logged on",
			sc_caps::ROOT_TASK
		),
	};
	let (r, mut w) = local::split(conn);
	let request = Request {
		argv,
		cwd: std::env::current_dir()?.display().to_string(),
		env: std::env::vars_os()
			.filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
			.collect(),
	};
	w.write_all(format!("{}\n", serde_json::to_string(&request)?).as_bytes())
		.await?;
	let mut r = BufReader::new(r);
	let (mut out, mut err) = (tokio::io::stdout(), tokio::io::stderr());
	loop {
		let Ok((kind, data)) = read_frame(&mut r).await else {
			bail!("the elevated side ended before the command did")
		};
		match kind {
			OUT => out.write_all(&data).await?,
			ERR => err.write_all(&data).await?,
			EXIT => {
				out.flush().await?;
				err.flush().await?;
				return Ok(data.try_into().map_or(1, i32::from_le_bytes));
			}
			_ => bail!("{}", String::from_utf8_lossy(&data)),
		}
	}
}

/// The elevated side, started by the task: run what the pipe named at `at` asks for.
pub(crate) async fn serve(at: &Path) -> Result<i32> {
	let (r, mut w) = local::split(local::connect(at).await?);
	let mut r = BufReader::new(r);
	let mut line = String::new();
	r.read_line(&mut line).await?;
	let q: Request = serde_json::from_str(&line)?;
	let mut child = match start(&q) {
		Ok(c) => c,
		Err(e) => {
			frame(&mut w, FAILED, format!("{e:#}").as_bytes()).await?;
			let _ = tokio::time::timeout(REST, r.read_u8()).await;
			return Ok(1);
		}
	};
	let pid = child.id();
	let (tx, mut rx) = mpsc::channel(16);
	let readers = [
		tokio::spawn(pass(child.stdout.take(), OUT, tx.clone())),
		tokio::spawn(pass(child.stderr.take(), ERR, tx)),
	];
	let ran = async {
		let mut code = None;
		let mut rest = Box::pin(std::future::pending::<()>()) as std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;
		loop {
			tokio::select! {
				f = rx.recv() => match f {
					Some((kind, data)) => frame(&mut w, kind, &data).await?,
					None if code.is_some() => break,
					None => code = Some(child.wait().await?),
				},
				st = child.wait(), if code.is_none() => {
					code = Some(st?);
					rest = Box::pin(tokio::time::sleep(REST));
				}
				() = &mut rest => break,
			}
		}
		let code = code.and_then(|c| c.code()).unwrap_or(1);
		frame(&mut w, EXIT, &code.to_le_bytes()).await
	};
	let closed = r.read_u8();
	let ended = tokio::select! {
		r = ran => r.is_ok(),
		_ = closed => false,
	};
	readers.iter().for_each(|t| t.abort());
	if let Some(pid) = pid {
		os::kill_tree(pid);
		if let Some(mark) = q.env.get(os::RUN_MARK).filter(|_| !ended) {
			os::kill_marked(pid, mark);
		}
	}
	// The other side closes the pipe once it has read the exit code.
	let _ = tokio::time::timeout(REST, r.read_u8()).await;
	Ok(0)
}

fn start(q: &Request) -> Result<tokio::process::Child> {
	let prog = q.argv.first().context("no command")?;
	let path = q.env.iter().find(|(k, _)| k.eq_ignore_ascii_case("path"));
	let found = path.and_then(|(_, p)| os::which(prog, p));
	let mut c = std::process::Command::new(found.as_deref().unwrap_or(Path::new(prog)));
	c.args(&q.argv[1..]).current_dir(&q.cwd).env_clear().envs(&q.env);
	c.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
	os::own_group(&mut c);
	tokio::process::Command::from(c)
		.spawn()
		.with_context(|| format!("cannot start {prog}"))
}

async fn pass(from: Option<impl AsyncRead + Unpin>, kind: u8, tx: mpsc::Sender<(u8, Vec<u8>)>) {
	let Some(mut from) = from else { return };
	let mut buf = vec![0; 32 << 10];
	while let Ok(n @ 1..) = from.read(&mut buf).await {
		if tx.send((kind, buf[..n].to_vec())).await.is_err() {
			return;
		}
	}
}

async fn frame(w: &mut (impl AsyncWrite + Unpin), kind: u8, data: &[u8]) -> Result<()> {
	w.write_u8(kind).await?;
	w.write_u32(data.len() as u32).await?;
	w.write_all(data).await?;
	Ok(w.flush().await?)
}

async fn read_frame(r: &mut (impl AsyncRead + Unpin)) -> Result<(u8, Vec<u8>)> {
	let (kind, len) = (r.read_u8().await?, r.read_u32().await?);
	let mut data = Vec::new();
	r.take(u64::from(len)).read_to_end(&mut data).await?;
	Ok((kind, data))
}
