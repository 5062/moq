use std::fmt::Debug;

use super::position::Position;
use crate::{Error, coding::*, ietf};

/// A wrapper around a [web_transport_trait::SendStream] that will reset on Drop.
pub struct Writer<S: web_transport_trait::SendStream, V> {
	stream: Option<S>,
	buffer: bytes::BytesMut,
	version: V,
	position: Position,
}

impl<S: web_transport_trait::SendStream, V> Writer<S, V> {
	/// Create a new writer for the given stream and version.
	pub fn new(stream: S, version: V) -> Self {
		Self {
			position: Position::send(&stream),
			stream: Some(stream),
			buffer: Default::default(),
			version,
		}
	}

	/// Return the underlying transport stream ID, when available.
	pub(crate) fn stream_id(&self) -> Option<u64> {
		self.position.stream_id()
	}

	/// Return the transport stream byte offset written by this writer.
	pub(crate) fn offset(&self) -> u64 {
		self.position.offset()
	}

	fn advance(&mut self, amount: usize) {
		self.position.advance(amount);
	}

	/// Encode the given message to the stream.
	pub async fn encode<T: Encode<V> + Debug>(&mut self, msg: &T) -> Result<(), Error>
	where
		V: Clone,
	{
		self.buffer.clear();
		msg.encode(&mut self.buffer, self.version.clone())?;

		while !self.buffer.is_empty() {
			let stream = self.stream.as_mut().unwrap();
			let n = crate::trace::transport_call(stream.write_buf(&mut self.buffer))
				.await
				.map_err(Error::from_transport)?;
			self.advance(n);
		}

		Ok(())
	}

	pub(crate) async fn write<Buf: bytes::Buf + Send>(&mut self, buf: &mut Buf) -> Result<usize, Error> {
		let stream = self.stream.as_mut().unwrap();
		let n = crate::trace::transport_call(stream.write_buf(buf))
			.await
			.map_err(Error::from_transport)?;
		self.advance(n);
		Ok(n)
	}

	/// Write the entire `Buf` to the stream.
	///
	/// NOTE: This can avoid performing a copy when using `Bytes`.
	pub async fn write_all<Buf: bytes::Buf + Send>(&mut self, buf: &mut Buf) -> Result<(), Error> {
		while buf.has_remaining() {
			self.write(buf).await?;
		}
		Ok(())
	}

	/// Write the entire [`bytes::Bytes`] chunk to the stream.
	pub async fn write_chunk(&mut self, chunk: bytes::Bytes) -> Result<(), Error> {
		let len = chunk.len();
		let stream = self.stream.as_mut().unwrap();
		crate::trace::transport_call(stream.write_chunk(chunk))
			.await
			.map_err(Error::from_transport)?;
		self.advance(len);
		Ok(())
	}

	/// Write all of `chunks` to the stream, together if the transport can.
	pub(crate) async fn write_chunks(&mut self, chunks: &mut [bytes::Bytes]) -> Result<(), Error> {
		#[cfg(feature = "trace")]
		{
			let len = chunks.iter().map(bytes::Bytes::len).sum();
			let stream = self.stream.as_mut().unwrap();
			crate::trace::transport_call(stream.write_chunks(chunks))
				.await
				.map_err(Error::from_transport)?;
			self.advance(len);
		}
		// Only the fork's transport trait writes chunks together.
		#[cfg(not(feature = "trace"))]
		for chunk in chunks.iter_mut().filter(|chunk| !chunk.is_empty()) {
			self.write_chunk(std::mem::take(chunk)).await?;
		}
		Ok(())
	}

	/// Write as much of `chunks` as the stream takes without waiting and send it from the
	/// calling thread, consuming `chunks` by the bytes written, or `None` when the transport
	/// cannot (see [`web_transport_trait::SendStream::write_chunks_now`]).
	#[cfg(feature = "trace")]
	pub(crate) fn write_chunks_now(&mut self, chunks: &mut [bytes::Bytes]) -> Option<Result<usize, Error>> {
		let written = self.stream.as_mut()?.write_chunks_now(chunks)?;
		Some(match written {
			Ok(n) => {
				self.advance(n);
				Ok(n)
			}
			Err(err) => Err(Error::from_transport(err)),
		})
	}

	/// Mark the stream as finished.
	pub fn finish(&mut self) -> Result<(), Error> {
		self.stream.as_mut().unwrap().finish().map_err(Error::from_transport)
	}

	/// Abort the stream with the given error.
	///
	/// Consumes the writer: a later write won't compile, and the [`Drop`] fallback can't
	/// reset a second time and overwrite the reason with a plain [`Error::Cancel`].
	pub fn abort(mut self, err: &Error) {
		if let Some(mut stream) = self.stream.take() {
			stream.reset(err.to_code());
		}
	}

	/// Finish the stream and wait for the peer to acknowledge everything written.
	///
	/// [`Self::finish`] alone is not enough to deliver a final message. A stream that has sent
	/// its FIN is still retransmitting unacknowledged data, and a RESET_STREAM from that state
	/// discards it, so the [`Drop`] fallback below can throw away bytes the peer never read.
	/// Consuming the writer is what removes that fallback, and waiting for the acknowledgement
	/// is what makes the bytes safe.
	pub async fn close(mut self) -> Result<(), Error> {
		let Some(mut stream) = self.stream.take() else {
			return Ok(());
		};

		stream.finish().map_err(Error::from_transport)?;
		stream.closed().await.map_err(Error::from_transport)?;

		Ok(())
	}

	/// Wait for the stream to be closed, or the [Self::finish] to be acknowledged by the peer.
	pub async fn closed(&mut self) -> Result<(), Error> {
		self.stream
			.as_mut()
			.unwrap()
			.closed()
			.await
			.map_err(Error::from_transport)?;
		Ok(())
	}

	/// Set the stream's send order: streams with HIGHER values are transmitted first.
	///
	/// This is the transport trait's convention (matching W3C `sendOrder` and quinn's
	/// scheduler) and the model's [`Subscription::priority`](crate::track::Subscription),
	/// where higher values preempt lower ones. The lite priority queue's rank is the
	/// opposite (0 = most urgent); rank holders convert via `PriorityHandle::send_order`.
	pub fn set_priority(&mut self, send_order: u8) {
		self.stream.as_mut().unwrap().set_priority(send_order);
	}

	/// Cast the writer to a different version, used during version negotiation.
	pub fn with_version<O>(mut self, version: O) -> Writer<S, O> {
		Writer {
			// We need to use an Option so Drop doesn't reset the stream.
			stream: self.stream.take(),
			buffer: std::mem::take(&mut self.buffer),
			version,
			position: self.position,
		}
	}
}

impl<S: web_transport_trait::SendStream> Writer<S, ietf::Version> {
	/// Encode an IETF `Message` to the stream, writing `[type_id][size][body]`.
	pub async fn encode_message<T: ietf::Message>(&mut self, msg: &T) -> Result<(), Error> {
		self.encode(&T::ID).await?;
		self.encode(msg).await
	}
}

impl<S: web_transport_trait::SendStream, V> Drop for Writer<S, V> {
	fn drop(&mut self) {
		if let Some(mut stream) = self.stream.take() {
			// Unlike the Quinn default, we abort the stream on drop.
			stream.reset(Error::Cancel.to_code());
		}
	}
}

#[cfg(all(test, feature = "trace"))]
mod trace_tests {
	use super::*;
	use crate::coding::test;

	#[tokio::test]
	async fn transport_identity_uses_transport_offset() {
		let mut writer = Writer::new(test::SendStream, ());

		assert_eq!(writer.stream_id(), Some(17));
		assert_eq!(writer.offset(), 3);
		writer.write_chunk(bytes::Bytes::from_static(b"hello")).await.unwrap();
		assert_eq!(writer.offset(), 8);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::lite::test_transport::{Log, SinkSend};

	#[test]
	fn set_priority_forwards_send_order() {
		let log = Log::default();
		let mut writer = Writer::new(SinkSend::new(log.clone()), crate::lite::Version::Lite05);

		for send_order in 0u8..=255 {
			writer.set_priority(send_order);
		}

		assert_eq!(log.priorities(), (0u8..=255).collect::<Vec<_>>());
	}
}
