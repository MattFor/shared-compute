//! Workspaces (DESIGN.md, Workspaces): one project's folder on several own nodes. A status says how two folders
//! differ, a pass brings them in step once, a mirror repeats passes. Content hashes and the last common state
//! decide, a pass never loses work, and only a person starts a pass or makes a mirror.

pub mod engine;

pub use engine::{Base, Files, Op, Plan, base_after, cap, conflict_name, is_conflict_copy, plan};
