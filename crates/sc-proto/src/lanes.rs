//! Frames on their way from a component to the mesh. Each destination has its own bounded queue (a [`Lane`]), so a
//! slow one makes only the senders of its own frames wait.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{SendError, TrySendError};

/// Most frames waiting for one destination.
pub const LANE_FRAMES: usize = 32;
/// Most destinations with a lane at once; a frame for one more is refused, like one without a route.
pub const MAX_LANES: usize = 1024;

/// Where a component puts its outgoing frames, as (destination, frame) pairs. The methods are those of a
/// [`mpsc::Sender`], but the room is the destination's own.
pub struct FrameTx<T>(Way<T>);

enum Way<T> {
	/// One queue for every destination: a component without a mesh (tests).
	Shared(mpsc::Sender<(String, T)>),
	Lanes(Arc<Lanes<T>>),
}

struct Lanes<T> {
	open: Mutex<BTreeMap<String, mpsc::Sender<T>>>,
	new: mpsc::UnboundedSender<Lane<T>>,
}

impl<T> Lanes<T> {
	fn open(&self) -> MutexGuard<'_, BTreeMap<String, mpsc::Sender<T>>> {
		self.open.lock().unwrap_or_else(|e| e.into_inner())
	}
}

/// The queue of one destination: whoever takes it from [`channel`] carries its frames, in order.
pub struct Lane<T> {
	/// The destination.
	pub to: String,
	/// Its frames.
	pub rx: mpsc::Receiver<T>,
	of: Arc<Lanes<T>>,
}

impl<T> Lane<T> {
	/// Give the lane up if nothing waits in it and nobody is about to send: the next frame opens a new one.
	pub fn retire(&self) -> bool {
		let mut open = self.of.open();
		// Senders are cloned under this lock, so a count of one is the map's own and nothing more can come. Count
		// first: a sender still out could push between the two looks and be gone at the second.
		let idle = open.get(&self.to).is_some_and(|s| s.strong_count() == 1) && self.rx.is_empty();
		if idle {
			open.remove(&self.to);
		}
		idle
	}
}

/// A [`FrameTx`] and the lanes it opens, each handed out once, at its first frame.
pub fn channel<T>() -> (FrameTx<T>, mpsc::UnboundedReceiver<Lane<T>>) {
	let (new, rx) = mpsc::unbounded_channel();
	let lanes = Lanes {
		open: Mutex::default(),
		new,
	};
	(FrameTx(Way::Lanes(Arc::new(lanes))), rx)
}

impl<T> Clone for FrameTx<T> {
	fn clone(&self) -> Self {
		Self(match &self.0 {
			Way::Shared(tx) => Way::Shared(tx.clone()),
			Way::Lanes(l) => Way::Lanes(l.clone()),
		})
	}
}

impl<T> From<mpsc::Sender<(String, T)>> for FrameTx<T> {
	fn from(tx: mpsc::Sender<(String, T)>) -> Self {
		Self(Way::Shared(tx))
	}
}

/// The lane to `to`, opened if need be; `None` when nobody carries frames any more or [`MAX_LANES`] are open.
fn lane<T>(lanes: &Arc<Lanes<T>>, to: &str) -> Option<mpsc::Sender<T>> {
	let mut open = lanes.open();
	if let Some(tx) = open.get(to) {
		return Some(tx.clone());
	}
	if open.len() >= MAX_LANES {
		return None;
	}
	let (tx, rx) = mpsc::channel(LANE_FRAMES);
	let (to, of) = (to.to_string(), lanes.clone());
	lanes.new.send(Lane { to: to.clone(), rx, of }).ok()?;
	open.insert(to, tx.clone());
	Some(tx)
}

impl<T> FrameTx<T> {
	/// Queue a frame, waiting for room in its destination's lane.
	pub async fn send(&self, (to, f): (String, T)) -> Result<(), SendError<(String, T)>> {
		match &self.0 {
			Way::Shared(tx) => tx.send((to, f)).await,
			Way::Lanes(l) => match lane(l, &to) {
				Some(tx) => tx.send(f).await.map_err(|e| SendError((to, e.0))),
				None => Err(SendError((to, f))),
			},
		}
	}

	/// [`FrameTx::send`] from a blocking thread.
	pub fn blocking_send(&self, (to, f): (String, T)) -> Result<(), SendError<(String, T)>> {
		match &self.0 {
			Way::Shared(tx) => tx.blocking_send((to, f)),
			Way::Lanes(l) => match lane(l, &to) {
				Some(tx) => tx.blocking_send(f).map_err(|e| SendError((to, e.0))),
				None => Err(SendError((to, f))),
			},
		}
	}

	/// Queue a frame if its destination's lane has room now.
	pub fn try_send(&self, (to, f): (String, T)) -> Result<(), TrySendError<(String, T)>> {
		match &self.0 {
			Way::Shared(tx) => tx.try_send((to, f)),
			Way::Lanes(l) => match lane(l, &to) {
				Some(tx) => tx.try_send(f).map_err(|e| match e {
					TrySendError::Full(f) => TrySendError::Full((to, f)),
					TrySendError::Closed(f) => TrySendError::Closed((to, f)),
				}),
				None => Err(TrySendError::Closed((to, f))),
			},
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_full_lane_holds_only_its_own_frames_and_an_idle_one_goes() {
		let (tx, mut lanes) = channel::<u32>();
		let send = |to: &str, n| tx.try_send((to.to_string(), n));
		for n in 0..LANE_FRAMES as u32 {
			send("slow", n).unwrap();
		}
		assert!(matches!(send("slow", 99), Err(TrySendError::Full((to, 99))) if to == "slow"));
		send("fast", 1).unwrap();
		let (mut slow, mut fast) = (lanes.try_recv().unwrap(), lanes.try_recv().unwrap());
		assert_eq!((&*slow.to, &*fast.to), ("slow", "fast"));
		assert!(!fast.retire(), "a frame waits in it");
		assert_eq!(fast.rx.try_recv().unwrap(), 1);
		assert!(fast.retire());
		for n in 0..LANE_FRAMES as u32 {
			assert_eq!(slow.rx.try_recv().unwrap(), n, "in order");
		}
		send("fast", 2).unwrap();
		let mut again = lanes.try_recv().unwrap();
		assert_eq!((&*again.to, again.rx.try_recv().unwrap()), ("fast", 2));
		assert!(lanes.try_recv().is_err(), "one lane each");
	}

	/// A race, so it only finds a loss often: with the two looks of [`Lane::retire`] swapped it fails at once.
	#[test]
	fn a_lane_given_up_while_a_frame_comes_loses_nothing() {
		const FRAMES: u32 = 200_000;
		let (tx, mut lanes) = channel::<u32>();
		let sender = std::thread::spawn(move || {
			(0..FRAMES).for_each(|n| tx.blocking_send(("a".into(), n)).unwrap());
		});
		let mut next = 0;
		while let Some(mut lane) = lanes.blocking_recv() {
			while !lane.retire() {
				while let Ok(n) = lane.rx.try_recv() {
					assert_eq!(n, next, "lost or out of order");
					next += 1;
				}
			}
		}
		sender.join().unwrap();
		assert_eq!(next, FRAMES);
	}

	#[test]
	fn lanes_are_bounded_and_end_with_their_carrier() {
		let (tx, lanes) = channel::<u32>();
		for n in 0..MAX_LANES {
			tx.try_send((n.to_string(), 0)).unwrap();
		}
		assert!(tx.try_send(("one more".into(), 0)).is_err());
		tx.try_send(("7".into(), 0)).unwrap();
		drop(lanes);
		assert!(tx.try_send(("7".into(), 0)).is_err(), "nobody carries it");
	}
}
