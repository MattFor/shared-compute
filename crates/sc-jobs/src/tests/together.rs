//! A member of a job on several machines at its executor (DESIGN.md, Jobs, Several machines).

use super::*;
use sc_proto::Together;

/// A member waits with all it needs. It starts on `Go`, and lets go of this machine when its origin stays silent.
#[tokio::test(flavor = "multi_thread")]
async fn a_member_starts_on_go_and_lets_go_of_a_silent_origin() {
	let home = tempfile::tempdir().unwrap();
	let (e, mut rx) = lone_executor(home.path());
	let frame = |job, seq, msg| JobFrame { job, seq, msg };
	for told in [true, false] {
		let job = JobId::random();
		let submit = |members: &[&str]| JobSpec {
			shell: Some("echo \"$SC_RANK of $SC_MACHINES: $SC_NODES $SC_HOSTS $SC_MASTER_ADDR\"".into()),
			together: Some(Box::new(Together {
				first: Some(job),
				rank: 0,
				members: members.iter().map(|m| m.to_string()).collect(),
				gather_s: 1,
			})),
			timeout_s: Some(1),
			..spec(vec![])
		};
		// The place of another node is refused.
		e.deliver(
			"alpha",
			frame(JobId::random(), 1, JobMsg::Submit(submit(&["alpha", "beta"]))),
		);
		let mut no = answer(&mut rx).await;
		// The end of the job before.
		while matches!(no, JobMsg::Done) {
			no = answer(&mut rx).await;
		}
		assert!(matches!(no, JobMsg::Rejected { .. }), "{no:?}");
		e.deliver("alpha", frame(job, 1, JobMsg::Submit(submit(&["beta", "alpha"]))));
		let (mut ready, mut out) = (false, Vec::new());
		loop {
			match answer(&mut rx).await {
				JobMsg::Ready { .. } => {
					assert!(out.is_empty() && e.running().len() == 1, "it holds its slot");
					if told && !std::mem::replace(&mut ready, true) {
						// The wait for the others is not in its time limit.
						tokio::time::sleep(Duration::from_millis(1500)).await;
						// An address that is none stays out of the command's environment.
						let hosts = vec!["192.168.1.5".into(), "; echo no".into()];
						e.deliver("alpha", frame(job, 0, JobMsg::Go { hosts }));
					}
				}
				JobMsg::Output { data, .. } => out.extend(data),
				JobMsg::Exited { code, .. } => {
					assert!(told && code == Some(0), "{code:?}");
					break;
				}
				JobMsg::Error { reason, lost } => {
					assert!(
						!told && lost && reason.contains("all machines are ready"),
						"{told} {reason}"
					);
					break;
				}
				_ => {}
			}
		}
		let want = if told {
			"0 of 2: beta,alpha 192.168.1.5, 127.0.0.1\n"
		} else {
			""
		};
		assert_eq!(String::from_utf8(out).unwrap(), want);
		e.deliver("alpha", frame(job, 2, JobMsg::Done));
		eventually("the slot to be free", || e.running().is_empty()).await;
	}
}
