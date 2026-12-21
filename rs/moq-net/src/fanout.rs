//! The fan-out pool: threads outside the async runtime, each pinned to a core of its own,
//! that write every completed frame of a group to the subscriber streams parked on it, one
//! synchronous transport call per subscriber
//! ([`write_chunks_now`](web_transport_trait::SendStream::write_chunks_now)).
//!
//! A publisher parks a group stream on its group once it is at most two completed
//! frames behind (see `group::PARK_BEHIND`), and gets it back when a write comes up short or fails, the group ends,
//! or the group is aborted. While parked, the stream belongs to one pool thread, picked by
//! its connection, so its frames are written in order and its connection's packets leave
//! from one transmit queue.
//!
//! `MOQ_FANOUT_CORES`, a comma-separated list of CPU ids, starts one thread on each.
//! Without it nothing parks and every copy takes the publisher's own path.

use std::sync::{OnceLock, mpsc};

use crate::Result;
use crate::frame::Frame;
use crate::model::group::{self, GroupState};

/// A subscriber's group stream parked on its group, written by a pool thread as frames
/// complete.
pub(crate) trait Sink: Send {
	/// The connection carrying the stream, which picks the thread that serves it.
	fn connection(&self) -> u64;

	/// The index of the next frame the stream needs.
	fn next(&self) -> usize;

	/// Whether the publisher gave the stream up, so that nobody waits to get it back.
	/// Dropping such a sink resets its stream.
	fn cancelled(&self) -> bool;

	/// Write the frame at [`next`](Self::next) now: `true` if all of it went, `false` if
	/// flow control took only part, which the publisher finishes once handed back.
	fn write(&mut self, frame: &Frame, ready_ns: Option<u64>) -> Result<bool>;

	/// Return the stream to its publisher, with the error that ended its fan-out if any.
	fn hand_back(self: Box<Self>, result: Result<()>);
}

/// The streams parked on one group, by the pool thread that serves them.
#[derive(Default)]
pub(crate) struct Table {
	shares: Vec<Vec<Box<dyn Sink>>>,
	// Set once the group can no longer complete frames for a parked stream.
	closed: bool,
}

impl Table {
	/// Park `sink` with whichever of `threads` threads serves its connection, returning
	/// that thread, or hand it back if the group is closed.
	pub(crate) fn park<T: Sink + 'static>(
		&mut self,
		sink: Box<T>,
		threads: usize,
	) -> std::result::Result<usize, Box<T>> {
		if self.closed {
			return Err(sink);
		}
		if self.shares.len() < threads {
			self.shares.resize_with(threads, Vec::new);
		}
		let thread = (sink.connection() % threads as u64) as usize;
		self.shares[thread].push(sink);
		Ok(thread)
	}

	/// The threads that have streams parked here, as a bit each.
	pub(crate) fn due(&self) -> u64 {
		(self.shares.iter().enumerate())
			.filter(|(_, share)| !share.is_empty())
			.fold(0, |due, (thread, _)| due | 1 << thread)
	}

	/// Take thread `thread`'s streams to serve them.
	pub(crate) fn take(&mut self, thread: usize) -> Vec<Box<dyn Sink>> {
		self.shares.get_mut(thread).map(std::mem::take).unwrap_or_default()
	}

	/// Put back what thread `thread` served and still holds, beside any parked meanwhile,
	/// or return it to hand back if the table closed in the meantime.
	pub(crate) fn put_back(&mut self, thread: usize, sinks: Vec<Box<dyn Sink>>) -> Vec<Box<dyn Sink>> {
		if self.closed {
			return sinks;
		}
		self.shares[thread].extend(sinks);
		Vec::new()
	}

	/// Close the table, taking every stream parked on it to hand back.
	pub(crate) fn close(&mut self) -> Vec<Box<dyn Sink>> {
		self.closed = true;
		self.shares.drain(..).flatten().collect()
	}
}

struct Pool {
	threads: Vec<mpsc::Sender<kio::ConsumerWeak<GroupState>>>,
}

/// The number of pool threads, or `None` when the pool is off.
pub(crate) fn threads() -> Option<usize> {
	pool().map(|pool| pool.threads.len())
}

/// Have the threads in `due` serve their streams parked on the group `state` is.
pub(crate) fn notify(state: &kio::ConsumerWeak<GroupState>, due: u64) {
	let Some(pool) = pool() else { return };
	for (thread, sender) in pool.threads.iter().enumerate() {
		if due & 1 << thread != 0 {
			// A thread outlives every group, so this cannot fail.
			let _ = sender.send(state.clone());
		}
	}
}

fn pool() -> Option<&'static Pool> {
	static POOL: OnceLock<Option<Pool>> = OnceLock::new();
	POOL.get_or_init(|| {
		let cores: Vec<usize> = match std::env::var("MOQ_FANOUT_CORES") {
			Ok(cores) => (cores.split(','))
				.map(|core| core.trim().parse().expect("MOQ_FANOUT_CORES is a list of CPU ids"))
				.collect(),
			// Tests share one process and so one pool: give them a thread whatever ran first.
			// Only a transport that sends from the calling thread parks, so it idles otherwise.
			#[cfg(test)]
			Err(_) => vec![0],
			#[cfg(not(test))]
			Err(_) => return None,
		};
		assert!((1..=64).contains(&cores.len()), "MOQ_FANOUT_CORES names 1 to 64 cores");
		let threads = (cores.iter().enumerate())
			.map(|(thread, &core)| {
				let (sender, groups) = mpsc::channel::<kio::ConsumerWeak<GroupState>>();
				std::thread::Builder::new()
					.name(format!("moq-fanout-{thread}"))
					.spawn(move || {
						// A test machine need not offer the core.
						if !cfg!(test) {
							pin(core);
						}
						for state in groups {
							group::serve_parked(&state, thread);
						}
					})
					.expect("a fan-out thread");
				sender
			})
			.collect();
		tracing::info!(?cores, "fan-out pool started");
		Some(Pool { threads })
	})
	.as_ref()
}

#[cfg(target_os = "linux")]
fn pin(core: usize) {
	// SAFETY: `set` is a plain bitmask the kernel only reads, sized as it expects.
	unsafe {
		let mut set: libc::cpu_set_t = std::mem::zeroed();
		libc::CPU_SET(core, &mut set);
		let pinned = libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set);
		assert_eq!(pinned, 0, "pin a fan-out thread to CPU {core}");
	}
}

#[cfg(not(target_os = "linux"))]
fn pin(_core: usize) {}
