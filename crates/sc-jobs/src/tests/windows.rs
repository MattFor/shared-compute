//! Jobs on Windows: `cmd` by default, PowerShell and Git for Windows' `sh` on request, `/` paths on the wire with
//! native ones on disk, and `taskkill /T` taking a whole tree.

use super::*;
use sc_config::JobShell;

fn shell_cfg(shell: JobShell) -> Config {
	let mut c = cfg("beta", 2);
	c.jobs.shell = shell;
	c
}

#[tokio::test(flavor = "multi_thread")]
async fn cmd_job_output_exit_code_and_env() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, "a.txt", "hello");
	write(&n.root, "sub/deep/keep.txt", "k");
	let mut req = n.req("type ..\\a.txt& echo.& echo %FOO% %CARGO_BUILD_JOBS% %CD%& echo oops 1>&2& exit /b 3");
	req.cwd = n.root.join("sub").to_string_lossy().into();
	req.env.insert("FOO".into(), "bar".into());
	let (r, evs) = n.run(req).await;
	r.unwrap();
	let out = output(&evs, Stream::Stdout);
	assert!(out.starts_with("hello\r\nbar 1 "), "{out:?}");
	assert!(out.trim_end().ends_with("\\sub"), "{out:?}");
	assert!(
		n.ws().join("sub").join("deep").join("keep.txt").is_file(),
		"nested folders synced"
	);
	assert_eq!(output(&evs, Stream::Stderr).trim(), "oops");
	assert_eq!(exit_code(&evs), Some(3));
}

#[tokio::test(flavor = "multi_thread")]
async fn argv_jobs_and_artefacts_with_slashes() {
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	write(&n.root, "keep.txt", "k\n");
	let mut req = n.req("");
	req.shell = None;
	req.argv = [
		"cmd",
		"/C",
		"mkdir out\\sub && echo built> out\\sub\\app.txt && echo changed> keep.txt",
	]
	.map(String::from)
	.to_vec();
	req.outputs = vec!["out/**".into()];
	let (r, evs) = n.run(req).await;
	r.unwrap();
	assert_eq!(exit_code(&evs), Some(0), "{evs:?}");
	assert_eq!(read(&n.root, "out/sub/app.txt").trim(), "built");
	assert_eq!(read(&n.root, "keep.txt").trim(), "changed");
	let returned: Vec<&str> = evs
		.iter()
		.filter_map(|e| match e {
			JobEvent::Artefact { path, .. } => Some(path.as_str()),
			_ => None,
		})
		.collect();
	assert_eq!(returned, ["keep.txt", "out/sub/app.txt"], "paths travel with /");
}

/// npm installs `.cmd` files, and coding agents start through `sh`, which only Git brings.
#[tokio::test(flavor = "multi_thread")]
async fn argv_jobs_start_cmd_files_and_the_sh_of_git() {
	let tools = tempfile::tempdir().unwrap();
	std::fs::write(tools.path().join("npm-like.cmd"), "@echo ran with %1 and %~2\r\n").unwrap();
	let n = net(cfg("alpha", 0), cfg("beta", 2));
	let path = format!("{};{}", tools.path().display(), std::env::var("PATH").unwrap());
	n.exec.set_path(&path);
	let run = async |argv: &[&str]| {
		let mut req = n.req("");
		req.shell = None;
		req.argv = argv.iter().map(|s| s.to_string()).collect();
		let (r, evs) = n.run(req).await;
		r.unwrap();
		(exit_code(&evs), output(&evs, Stream::Stdout).trim().to_string())
	};
	let (code, out) = run(&["npm-like", "one", "two words"]).await;
	assert_eq!((code, out.as_str()), (Some(0), "ran with one and two words"));
	if !path.to_lowercase().contains(r"\git\") {
		return eprintln!("skipped: no Git here");
	}
	let (code, out) = run(&["sh", "-c", "echo $1", "sh", "a \"b\""]).await;
	assert_eq!((code, out.as_str()), (Some(0), "a \"b\""));
}

#[tokio::test(flavor = "multi_thread")]
async fn powershell_and_sh_when_asked() {
	let n = net(cfg("alpha", 0), shell_cfg(JobShell::Powershell));
	let (r, evs) = n
		.run(n.req("Write-Output \"ps $($PSVersionTable.PSVersion.Major)\""))
		.await;
	r.unwrap();
	assert!(output(&evs, Stream::Stdout).starts_with("ps "), "{evs:?}");

	let git_sh = std::env::var_os("ProgramFiles").map(|p| PathBuf::from(p).join(r"Git\bin\sh.exe"));
	if !git_sh.is_some_and(|p| p.is_file()) {
		eprintln!("skipped: no Git for Windows sh");
		return;
	}
	let n = net(cfg("alpha", 0), shell_cfg(JobShell::Sh));
	let (r, evs) = n.run(n.req("echo \"sh $((1 + 2))\"")).await;
	r.unwrap();
	assert_eq!(output(&evs, Stream::Stdout).trim(), "sh 3", "{evs:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_kills_the_whole_tree() {
	let n = net(cfg("alpha", 0), shell_cfg(JobShell::Powershell));
	// A hidden window of its own: ping's output stays off the job's, which must hold only the pid.
	let script = "$c = Start-Process -PassThru -WindowStyle Hidden ping -ArgumentList '-n','60','127.0.0.1'; \
		Write-Output $c.Id; Wait-Process -Id $c.Id";
	let (h, mut rx) = n.start(n.req(script));
	let (job, pid) = job_and_pid(&mut rx).await;
	assert!(alive(pid));
	assert!(n.origin.cancel(job));
	let err = h.await.unwrap().unwrap_err();
	assert!(err.to_string().contains("cancelled"), "{err}");
	eventually("the child to die", || !alive(pid)).await;
	eventually("the executor to forget the job", || n.exec.running().is_empty()).await;
}
