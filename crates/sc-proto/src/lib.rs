//! Wire types, local API types, identities and signing, capability matching and frame encoding for
//! shared-compute. Every other crate speaks through these types; `docs/DESIGN.md` is the contract.

pub mod api;
pub mod body;
pub mod caps;
pub mod codec;
pub mod compress;
pub mod crypto;
pub mod handoff;
pub mod ids;
pub mod job;
pub mod lanes;
pub mod note;
pub mod pq;
pub mod sign;
pub mod stash;
pub mod tunnel;
pub mod usage;
pub mod wire;
pub mod workspace;

#[cfg(test)]
mod hostile;

pub use body::*;
pub use caps::Requirement;
pub use ids::{JobId, MsgId, now_ms};
pub use job::*;
pub use note::*;
pub use sign::{Identity, PublicKey};
pub use stash::*;
pub use tunnel::*;
pub use wire::*;
pub use workspace::*;

/// Protocol version carried in `Hello`. Bump only for changes an older node cannot ignore. 3: the hybrid
/// post-quantum v2 cryptography (DESIGN.md, Encryption).
pub const PROTO: u16 = 3;

/// Version string of this build, carried in `Hello` and `NodeInfo`.
pub const SOFTWARE: &str = concat!("shared-compute ", env!("CARGO_PKG_VERSION"));
