//! `note`: short facts agents save, kept on every own machine that takes notes (DESIGN.md, Notes).

use crate::out;
use anyhow::Result;
use clap::Subcommand;
use sc_config::Paths;
use sc_mcp::{connect, unexpected};
use sc_proto::Note;
use sc_proto::api::{ApiRequest, ApiResponse};

#[derive(Debug, Subcommand)]
pub enum NoteCmd {
	/// Save a note for this folder's project; every own machine that takes notes keeps a copy (no secrets).
	Add {
		/// For the whole mesh, not this project.
		#[arg(long)]
		global: bool,
		/// The fact, 2 KiB at most.
		#[arg(required = true)]
		text: Vec<String>,
	},
	/// This folder's project's notes and the whole mesh's, newest first.
	Ls {
		/// Only the whole mesh's.
		#[arg(long, conflicts_with = "all")]
		global: bool,
		/// Every note, of every project.
		#[arg(long)]
		all: bool,
	},
	/// Notes of any project holding every TERM (case ignored).
	Find {
		#[arg(required = true)]
		terms: Vec<String>,
	},
	/// Remove a note here and on every own machine that takes notes.
	Rm {
		/// Note id or a unique prefix.
		id: String,
	},
}

fn cwd() -> Result<Option<String>> {
	Ok(Some(std::env::current_dir()?.display().to_string()))
}

fn json_notes(notes: &[Note]) -> Vec<Note> {
	notes
		.iter()
		.map(|n| Note {
			signed: Some(n.signed.unwrap_or(false)),
			..n.clone()
		})
		.collect()
}

fn print(project: &str, notes: &[Note], json: bool) -> Result<()> {
	if json {
		return out::json(&json_notes(notes));
	}
	match (notes.is_empty(), project) {
		(false, _) => println!("{}", sc_agents::notes_text(notes)),
		(true, "") => eprintln!("no notes"),
		(true, p) => eprintln!("no notes for {p} or the whole mesh"),
	}
	Ok(())
}

pub async fn note(paths: &Paths, cmd: NoteCmd, json: bool) -> Result<i32> {
	let mut c = connect(paths, true).await?;
	let (cwd, all, terms) = match cmd {
		NoteCmd::Add { global, text } => {
			let from_session = sc_mcp::my_session(paths, &mut c).await;
			let req = ApiRequest::NoteAdd {
				text: text.join(" "),
				cwd: if global { None } else { cwd()? },
				from_session,
			};
			let (note, dropped) = match c.request(&req).await? {
				ApiResponse::NoteSaved { note, dropped } => (note, dropped),
				other => return Err(unexpected(other)),
			};
			if json {
				out::json(&serde_json::json!({ "note": note, "dropped": dropped }))?;
			} else {
				println!("{}", note.id);
			}
			for d in &dropped {
				eprintln!(
					"the notes table was full: note {} of {} went",
					d.id.short(),
					sc_config::text::one_line(
						if d.project.is_empty() {
							"the whole mesh"
						} else {
							&d.project
						},
						512
					)
				);
			}
			return Ok(0);
		}
		NoteCmd::Rm { id } => {
			match c.request(&ApiRequest::NoteRm { id: id.clone() }).await? {
				ApiResponse::Ok => eprintln!("removed note {id} here; every own machine that takes notes removes it"),
				other => return Err(unexpected(other)),
			}
			return Ok(0);
		}
		NoteCmd::Ls { global: true, .. } => (None, false, Vec::new()),
		NoteCmd::Ls { all, .. } => (cwd()?, all, Vec::new()),
		NoteCmd::Find { terms } => (None, true, terms),
	};
	match c.request(&ApiRequest::NoteList { cwd, all, terms }).await? {
		ApiResponse::Notes { project, notes } => print(&project, &notes, json)?,
		other => return Err(unexpected(other)),
	}
	Ok(0)
}

#[cfg(test)]
mod tests {
	use super::*;
	use sc_proto::MsgId;

	#[test]
	fn json_output_always_shows_whether_each_note_is_signed() {
		let base = |id: u8, signed: Option<bool>| Note {
			id: MsgId([id; 16]),
			project: String::new(),
			text: "fact".into(),
			node: "a".into(),
			session: None,
			ts_ms: 1,
			signed,
		};
		let out = json_notes(&[base(1, Some(true)), base(2, Some(false)), base(3, None)]);
		let v = serde_json::to_value(&out).unwrap();
		assert_eq!(v[0]["signed"], true);
		assert_eq!(v[1]["signed"], false);
		assert_eq!(
			v[2]["signed"], false,
			"older daemon omitting signed shows as not signed"
		);
	}
}
