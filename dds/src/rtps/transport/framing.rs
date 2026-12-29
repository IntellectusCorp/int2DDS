//! Framing for RTPS messages carried over TCP.
//!
//! The message goes out unchanged apart from an 8-byte vendor length
//! submessage inserted right after the 20-byte RTPS header, so the stream
//! stays a valid sequence of RTPS messages. Its length field covers the whole
//! message including the RTPS header and the length submessage itself.
//!
//! The length submessage is kept in the message handed upwards: a capture and
//! the bytes RTPS processing sees are then the same thing. The submessage
//! parser skips an unknown vendor id by its octetsToNextHeader, so nothing
//! above the transport has to know about it.

use std::io::{self, Read};
use std::sync::{Arc, Mutex};

use bytes::Bytes;

use crate::rtps::common::types::{PROTOCOL_RTPS, RTPS_HEADER_LENGTH};
use crate::rtps::messages::submessage_id::SubmessageId;
use crate::rtps::messages::traffic_class::carries_builtin_writer;
use crate::rtps::transport::error::{transport_io_error, TransportErrorCode};

/// Largest RTPS message this transport carries, framing submessage excluded.
/// The RTPS layer bounds a datagram by `INT2DDS_MAX_MESSAGE_SIZE` (65000 at
/// most) and only an unfragmented single DATA goes past it, by its submessage
/// overhead. 64KiB covers that and equals what the UDP receive path accepts,
/// so a bounded frame never costs a message that would have gone out over UDP.
pub(crate) const MAX_PAYLOAD_SIZE: usize = 64 * 1024;
const RTPS_HEADER_SIZE: usize = RTPS_HEADER_LENGTH as usize;
const MSG_LEN_SIZE: usize = 8;
const STREAM_HEADER_SIZE: usize = RTPS_HEADER_SIZE + MSG_LEN_SIZE;
const MSG_LEN_FLAGS: u8 = 0x01;
const MSG_LEN_OCTETS_TO_NEXT_HEADER: u16 = 4;
const MAX_CACHED_BUFFERS: usize = 16;

/// Bounded pool for TCP payload allocations. A buffer returns only after every
/// `Bytes` clone held by RTPS processing has been dropped. Every entry point
/// checks `MAX_PAYLOAD_SIZE` first, so a cached buffer cannot outgrow a frame.
#[derive(Default)]
pub(crate) struct FrameBufferPool {
    buffers: Mutex<Vec<Vec<u8>>>,
}

impl FrameBufferPool {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn take_owner(self: &Arc<Self>, len: usize) -> PooledBuffer {
        let mut cached = self.buffers.lock().expect("TCP buffer pool lock");
        let candidate = cached
            .iter()
            .enumerate()
            .filter(|(_, buffer)| buffer.capacity() >= len)
            .min_by_key(|(_, buffer)| buffer.capacity())
            .map(|(index, _)| index);
        let mut data = candidate
            .map(|index| cached.swap_remove(index))
            .or_else(|| cached.pop())
            .unwrap_or_default();
        drop(cached);

        data.clear();
        data.resize(len, 0);
        PooledBuffer { data, pool: Arc::clone(self) }
    }

    fn recycle(&self, mut data: Vec<u8>) {
        data.clear();
        let mut cached = self.buffers.lock().expect("TCP buffer pool lock");
        if cached.len() < MAX_CACHED_BUFFERS {
            cached.push(data);
        }
    }

    pub(crate) fn copy_from_slice(self: &Arc<Self>, source: &[u8]) -> Bytes {
        let mut owner = self.take_owner(source.len());
        owner.data.copy_from_slice(source);
        Bytes::from_owner(owner)
    }

    #[cfg(test)]
    fn cached_count(&self) -> usize {
        self.buffers.lock().expect("TCP buffer pool lock").len()
    }
}

struct PooledBuffer {
    data: Vec<u8>,
    pool: Arc<FrameBufferPool>,
}

impl AsRef<[u8]> for PooledBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        self.pool.recycle(std::mem::take(&mut self.data));
    }
}

/// Routing class of a frame. The send side picks it per target; the receive
/// side recovers it from the message content.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub(crate) enum FrameKind {
    Discovery = 0x01,
    UserData = 0x02,
}

/// Fully decoded TCP frame. The payload is moved to the RTPS listener channel
/// without another copy.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Frame {
    pub(crate) kind: FrameKind,
    pub(crate) payload: Bytes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadOutcome {
    WouldBlock,
    Closed,
    /// Stopped at the frame limit; more of the stream may already be waiting.
    FrameLimit,
}

#[derive(Default)]
pub(crate) struct FrameReadState {
    prefix: [u8; STREAM_HEADER_SIZE],
    prefix_len: usize,
    frame: Option<PooledBuffer>,
    frame_len: usize,
}

impl FrameReadState {
    pub(crate) fn read_available<R>(
        &mut self,
        stream: &mut R,
        pool: &Arc<FrameBufferPool>,
        frames: &mut Vec<Frame>,
    ) -> io::Result<ReadOutcome>
    where
        R: Read + ?Sized,
    {
        self.read_up_to(stream, pool, frames, usize::MAX)
    }

    /// Read until one complete frame has been taken, or the stream has nothing
    /// more right now.
    pub(crate) fn read_one<R>(
        &mut self,
        stream: &mut R,
        pool: &Arc<FrameBufferPool>,
        frames: &mut Vec<Frame>,
    ) -> io::Result<ReadOutcome>
    where
        R: Read + ?Sized,
    {
        self.read_up_to(stream, pool, frames, 1)
    }

    fn read_up_to<R>(
        &mut self,
        stream: &mut R,
        pool: &Arc<FrameBufferPool>,
        frames: &mut Vec<Frame>,
        max_frames: usize,
    ) -> io::Result<ReadOutcome>
    where
        R: Read + ?Sized,
    {
        let mut taken = 0;
        loop {
            if self.frame.is_none() {
                while self.prefix_len < STREAM_HEADER_SIZE {
                    match stream.read(&mut self.prefix[self.prefix_len..]) {
                        Ok(0) if self.prefix_len == 0 => return Ok(ReadOutcome::Closed),
                        Ok(0) => {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "TCP stream closed in the frame header",
                            ));
                        }
                        Ok(read) => self.prefix_len += read,
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            return Ok(ReadOutcome::WouldBlock);
                        }
                        Err(error) => return Err(error),
                    }
                }

                let total_len = frame_length(&self.prefix)?;
                let mut owner = pool.take_owner(total_len);
                owner.data[..STREAM_HEADER_SIZE].copy_from_slice(&self.prefix);
                self.frame = Some(owner);
                self.frame_len = STREAM_HEADER_SIZE;
            }

            let frame_size = self.frame.as_ref().expect("frame initialized").data.len();
            while self.frame_len < frame_size {
                let read_result = {
                    let owner = self.frame.as_mut().expect("frame initialized");
                    stream.read(&mut owner.data[self.frame_len..])
                };
                match read_result {
                    Ok(0) => {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "TCP stream closed in the frame body",
                        ));
                    }
                    Ok(read) => self.frame_len += read,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        return Ok(ReadOutcome::WouldBlock);
                    }
                    Err(error) => return Err(error),
                }
            }

            let owner = self.frame.take().expect("complete frame");
            self.prefix_len = 0;
            self.frame_len = 0;
            frames.push(Frame::new(Bytes::from_owner(owner)));
            taken += 1;
            if taken == max_frames {
                return Ok(ReadOutcome::FrameLimit);
            }
        }
    }

    /// Take one chunk of an already-buffered stream. A frame that lies whole
    /// inside the chunk is handed out as a slice of it, with no copy; only a
    /// frame split across chunks is assembled in a pooled buffer.
    pub(crate) fn read_chunk(
        &mut self,
        mut chunk: Bytes,
        pool: &Arc<FrameBufferPool>,
        frames: &mut Vec<Frame>,
    ) -> io::Result<()> {
        while !chunk.is_empty() {
            let idle = self.prefix_len == 0 && self.frame.is_none();
            if idle && chunk.len() >= STREAM_HEADER_SIZE {
                let prefix = chunk[..STREAM_HEADER_SIZE].try_into().expect("stream header");
                let total_len = frame_length(prefix)?;
                if chunk.len() >= total_len {
                    frames.push(Frame::new(chunk.split_to(total_len)));
                    continue;
                }
            }

            // Only the bytes the frame in progress still lacks are offered, so
            // the frames after it return to the slicing path above.
            let wanted = match &self.frame {
                Some(owner) => owner.data.len() - self.frame_len,
                None if idle => chunk.len(),
                None => STREAM_HEADER_SIZE - self.prefix_len,
            };
            let mut reader = ChunkBytes { bytes: &chunk[..wanted.min(chunk.len())], read: 0 };
            self.read_available(&mut reader, pool, frames)?;
            let consumed = reader.read;
            let _ = chunk.split_to(consumed);
        }
        Ok(())
    }

    /// Whether the stream stopped inside a frame, which makes its end an error.
    pub(crate) fn is_mid_frame(&self) -> bool {
        self.prefix_len > 0 || self.frame.is_some()
    }
}

/// A slice that reports running dry as `WouldBlock` rather than as the end of
/// the stream, since more chunks may follow.
struct ChunkBytes<'a> {
    bytes: &'a [u8],
    read: usize,
}

impl Read for ChunkBytes<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let rest = &self.bytes[self.read..];
        if rest.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let len = rest.len().min(buf.len());
        buf[..len].copy_from_slice(&rest[..len]);
        self.read += len;
        Ok(len)
    }
}

impl Frame {
    fn new(payload: Bytes) -> Self {
        let kind = if carries_builtin_writer(&payload) {
            FrameKind::Discovery
        } else {
            FrameKind::UserData
        };
        Self { kind, payload }
    }
}

/// Validate a stream header and return the length of the whole frame it opens.
fn frame_length(prefix: &[u8; STREAM_HEADER_SIZE]) -> io::Result<usize> {
    if prefix[..PROTOCOL_RTPS.len()] != PROTOCOL_RTPS {
        return Err(transport_io_error(
            TransportErrorCode::TcpFrameInvalidMagic,
            format!("stream is not RTPS: {:02x?}", &prefix[..PROTOCOL_RTPS.len()]),
        ));
    }
    if prefix[RTPS_HEADER_SIZE] != SubmessageId::MSG_LEN.as_u8() {
        return Err(transport_io_error(
            TransportErrorCode::TcpFrameMissingMsgLen,
            format!("leading submessage is 0x{:02x}", prefix[RTPS_HEADER_SIZE]),
        ));
    }

    let length_bytes: [u8; 4] =
        prefix[RTPS_HEADER_SIZE + 4..].try_into().expect("four-byte length");
    let total_len = if prefix[RTPS_HEADER_SIZE + 1] & 0x01 != 0 {
        u32::from_le_bytes(length_bytes)
    } else {
        u32::from_be_bytes(length_bytes)
    } as usize;
    if total_len < STREAM_HEADER_SIZE {
        return Err(transport_io_error(
            TransportErrorCode::TcpFrameInvalidLength,
            format!("message too short: {total_len} bytes (minimum {STREAM_HEADER_SIZE})"),
        ));
    }
    validate_payload_size(total_len - MSG_LEN_SIZE)?;
    Ok(total_len)
}

pub(crate) fn validate_payload_size(size: usize) -> io::Result<()> {
    if size > MAX_PAYLOAD_SIZE {
        return Err(transport_io_error(
            TransportErrorCode::TcpFrameTooLarge,
            format!("payload too large: {size} bytes (max: {MAX_PAYLOAD_SIZE} bytes)"),
        ));
    }
    Ok(())
}

/// Append one complete message to `out` in wire form.
pub(crate) fn encode_frame(message: &[u8], out: &mut Vec<u8>) -> io::Result<()> {
    validate_payload_size(message.len())?;
    if message.len() < RTPS_HEADER_SIZE {
        return Err(transport_io_error(
            TransportErrorCode::TcpFrameInvalidLength,
            format!("message shorter than an RTPS header: {} bytes", message.len()),
        ));
    }

    let total_len = (message.len() + MSG_LEN_SIZE) as u32;
    out.reserve(message.len() + MSG_LEN_SIZE);
    out.extend_from_slice(&message[..RTPS_HEADER_SIZE]);
    out.push(SubmessageId::MSG_LEN.as_u8());
    out.push(MSG_LEN_FLAGS);
    out.extend_from_slice(&MSG_LEN_OCTETS_TO_NEXT_HEADER.to_le_bytes());
    out.extend_from_slice(&total_len.to_le_bytes());
    out.extend_from_slice(&message[RTPS_HEADER_SIZE..]);
    Ok(())
}

/// Builds a minimal RTPS message carrying a single DATA submessage whose
/// `writerId` has the given entity kind.
#[cfg(test)]
pub(crate) fn test_message(writer_kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut message = vec![0u8; RTPS_HEADER_SIZE];
    message[..PROTOCOL_RTPS.len()].copy_from_slice(&PROTOCOL_RTPS);
    message.extend_from_slice(&[SubmessageId::DATA.as_u8(), 0x01]);
    message.extend_from_slice(&((20 + payload.len()) as u16).to_le_bytes());
    message.extend_from_slice(&[0, 0, 16, 0]); // extraFlags, octetsToInlineQos
    message.extend_from_slice(&[0, 0, 0, 0]); // readerId
    message.extend_from_slice(&[0, 1, 0, writer_kind]);
    message.extend_from_slice(&[0; 8]); // writerSN
    message.extend_from_slice(payload);
    message
}

/// Wraps a message the way the wire carries it, for tests that compare against
/// what a listener hands out.
#[cfg(test)]
pub(crate) fn test_framed(message: &[u8]) -> Vec<u8> {
    let mut framed = Vec::from(&message[..RTPS_HEADER_SIZE]);
    framed.extend_from_slice(&[SubmessageId::MSG_LEN.as_u8(), MSG_LEN_FLAGS]);
    framed.extend_from_slice(&MSG_LEN_OCTETS_TO_NEXT_HEADER.to_le_bytes());
    framed.extend_from_slice(&((message.len() + MSG_LEN_SIZE) as u32).to_le_bytes());
    framed.extend_from_slice(&message[RTPS_HEADER_SIZE..]);
    framed
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Cursor, Write};
    use std::net::{Shutdown, TcpListener as StdTcpListener, TcpStream};
    use std::time::{Duration, Instant};

    const BUILTIN_WRITER: u8 = 0xC2;
    const USER_WRITER: u8 = 0x02;

    #[test]
    fn chunked_stream_yields_the_same_frames_at_every_split_point() {
        let discovery = test_framed(&test_message(BUILTIN_WRITER, b"discovery"));
        let user = test_framed(&test_message(USER_WRITER, &[7u8; 300]));
        let stream: Vec<u8> = [discovery.clone(), user.clone(), discovery.clone()].concat();
        let pool = FrameBufferPool::new();

        for first in 0..=stream.len() {
            for second in first..=stream.len() {
                let mut state = FrameReadState::default();
                let mut frames = Vec::new();
                let whole = Bytes::from(stream.clone());
                for chunk in
                    [whole.slice(..first), whole.slice(first..second), whole.slice(second..)]
                {
                    state.read_chunk(chunk, &pool, &mut frames).unwrap();
                }

                let payloads: Vec<&[u8]> = frames.iter().map(|f| f.payload.as_ref()).collect();
                assert_eq!(payloads, [&discovery[..], &user[..], &discovery[..]]);
                let kinds: Vec<FrameKind> = frames.iter().map(|f| f.kind).collect();
                assert_eq!(
                    kinds,
                    [FrameKind::Discovery, FrameKind::UserData, FrameKind::Discovery]
                );
                assert!(!state.is_mid_frame());
            }
        }
    }

    #[test]
    fn a_frame_whole_inside_a_chunk_is_handed_out_without_a_copy() {
        let user = test_framed(&test_message(USER_WRITER, b"user"));
        let chunk = Bytes::from([user.clone(), user[..10].to_vec()].concat());
        let pool = FrameBufferPool::new();
        let mut state = FrameReadState::default();
        let mut frames = Vec::new();

        state.read_chunk(chunk.clone(), &pool, &mut frames).unwrap();

        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].payload.as_ptr(), chunk.as_ptr());
        assert!(state.is_mid_frame());
    }

    #[test]
    fn chunk_reader_rejects_a_stream_that_is_not_rtps() {
        let mut garbage = test_framed(&test_message(USER_WRITER, b"user"));
        garbage[0] = b'X';
        let pool = FrameBufferPool::new();
        let mut state = FrameReadState::default();

        let error = state.read_chunk(Bytes::from(garbage), &pool, &mut Vec::new()).unwrap_err();

        assert!(error.to_string().contains("not RTPS"), "{error}");
    }

    #[test]
    fn nonblocking_reader_resumes_partial_frames_and_reports_stream_end() {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let mut client = TcpStream::connect(address).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        server.set_nonblocking(true).unwrap();

        let pool = FrameBufferPool::new();
        let mut state = FrameReadState::default();
        let mut frames = Vec::new();
        assert_eq!(
            state.read_available(&mut server, &pool, &mut frames).unwrap(),
            ReadOutcome::WouldBlock
        );

        let discovery = test_framed(&test_message(BUILTIN_WRITER, b"discovery"));
        let user = test_framed(&test_message(USER_WRITER, b"user"));
        client.write_all(&discovery[..10]).unwrap();
        assert_eq!(
            state.read_available(&mut server, &pool, &mut frames).unwrap(),
            ReadOutcome::WouldBlock
        );
        assert!(frames.is_empty());

        client.write_all(&discovery[10..]).unwrap();
        client.write_all(&user).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while frames.len() < 2 {
            assert!(Instant::now() < deadline, "timed out reading complete frames");
            assert_eq!(
                state.read_available(&mut server, &pool, &mut frames).unwrap(),
                ReadOutcome::WouldBlock
            );
            std::thread::yield_now();
        }
        assert_eq!(frames[0].kind, FrameKind::Discovery);
        assert_eq!(frames[0].payload.as_ref(), discovery.as_slice());
        assert_eq!(frames[1].kind, FrameKind::UserData);
        assert_eq!(frames[1].payload.as_ref(), user.as_slice());

        client.shutdown(Shutdown::Write).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        loop {
            assert!(Instant::now() < deadline, "timed out waiting for stream closure");
            match state.read_available(&mut server, &pool, &mut frames).unwrap() {
                ReadOutcome::WouldBlock => std::thread::yield_now(),
                ReadOutcome::Closed => break,
                ReadOutcome::FrameLimit => unreachable!("read_available takes every frame"),
            }
        }

        let mut partial_client = TcpStream::connect(address).unwrap();
        let (mut partial_server, _) = listener.accept().unwrap();
        partial_server.set_nonblocking(true).unwrap();
        partial_client.write_all(&discovery[..10]).unwrap();
        partial_client.shutdown(Shutdown::Write).unwrap();

        let mut partial_state = FrameReadState::default();
        let mut partial_frames = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(1);
        let error = loop {
            assert!(Instant::now() < deadline, "timed out waiting for partial-frame EOF");
            match partial_state.read_available(&mut partial_server, &pool, &mut partial_frames) {
                Ok(ReadOutcome::WouldBlock) => std::thread::yield_now(),
                Ok(ReadOutcome::Closed) => panic!("partial frame reported a clean closure"),
                Ok(ReadOutcome::FrameLimit) => unreachable!("read_available takes every frame"),
                Err(error) => break error,
            }
        };
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert!(partial_frames.is_empty());

        drop(partial_server);
        drop(partial_client);
        drop(server);
        drop(client);
        drop(listener);
    }

    /// Decode every frame a finished byte stream carries.
    fn decode_frames(wire: Vec<u8>) -> io::Result<Vec<Frame>> {
        let pool = FrameBufferPool::new();
        let mut state = FrameReadState::default();
        let mut frames = Vec::new();
        state.read_available(&mut Cursor::new(wire), &pool, &mut frames)?;
        Ok(frames)
    }

    #[test]
    fn round_trip_recovers_the_kind_from_the_message() {
        for (writer_kind, expected) in
            [(BUILTIN_WRITER, FrameKind::Discovery), (USER_WRITER, FrameKind::UserData)]
        {
            let message = test_message(writer_kind, b"payload");
            let mut wire = Vec::new();
            encode_frame(&message, &mut wire).unwrap();

            assert_eq!(&wire[..RTPS_HEADER_SIZE], &message[..RTPS_HEADER_SIZE]);
            assert_eq!(wire[RTPS_HEADER_SIZE], SubmessageId::MSG_LEN.as_u8());
            assert_eq!(wire[RTPS_HEADER_SIZE + 1], MSG_LEN_FLAGS);
            assert_eq!(&wire[RTPS_HEADER_SIZE + 2..RTPS_HEADER_SIZE + 4], &4u16.to_le_bytes());
            assert_eq!(
                &wire[RTPS_HEADER_SIZE + 4..STREAM_HEADER_SIZE],
                &((message.len() + MSG_LEN_SIZE) as u32).to_le_bytes()
            );
            assert_eq!(wire.len(), message.len() + MSG_LEN_SIZE);

            let frames = decode_frames(wire.clone()).unwrap();
            assert_eq!(frames.len(), 1);
            assert_eq!(frames[0].kind, expected);
            // The length submessage stays in what RTPS processing receives.
            assert_eq!(frames[0].payload.as_ref(), wire.as_slice());
        }
    }

    #[test]
    fn interleaved_messages_keep_stream_boundaries() {
        let messages = [
            test_message(BUILTIN_WRITER, b"one"),
            test_message(USER_WRITER, b"two"),
            test_message(BUILTIN_WRITER, b"three"),
        ];
        let mut wire = Vec::new();
        for message in &messages {
            encode_frame(message, &mut wire).unwrap();
        }

        let frames = decode_frames(wire).unwrap();
        assert_eq!(frames.len(), messages.len());
        for (frame, message) in frames.iter().zip(&messages) {
            assert_eq!(frame.payload.as_ref(), test_framed(message).as_slice());
        }
    }

    #[test]
    fn a_big_endian_length_submessage_is_accepted() {
        let message = test_message(USER_WRITER, b"payload");
        let mut wire = Vec::new();
        encode_frame(&message, &mut wire).unwrap();
        wire[RTPS_HEADER_SIZE + 1] = 0x00;
        wire[RTPS_HEADER_SIZE + 2..RTPS_HEADER_SIZE + 4].copy_from_slice(&4u16.to_be_bytes());
        let total_len = (message.len() + MSG_LEN_SIZE) as u32;
        wire[RTPS_HEADER_SIZE + 4..STREAM_HEADER_SIZE].copy_from_slice(&total_len.to_be_bytes());

        let frames = decode_frames(wire.clone()).unwrap();
        assert_eq!(frames[0].payload.as_ref(), wire.as_slice());
    }

    #[test]
    fn rejects_a_foreign_stream_and_a_broken_length() {
        let message = test_message(USER_WRITER, b"payload");
        let framed = |mutate: fn(&mut Vec<u8>)| {
            let mut wire = Vec::new();
            encode_frame(&test_message(USER_WRITER, b"payload"), &mut wire).unwrap();
            mutate(&mut wire);
            decode_frames(wire)
        };

        assert!(framed(|wire| wire[0] = b'X').is_err());
        assert!(framed(|wire| wire[RTPS_HEADER_SIZE] = SubmessageId::DATA.as_u8()).is_err());
        assert!(framed(|wire| {
            wire[RTPS_HEADER_SIZE + 4..RTPS_HEADER_SIZE + 8].copy_from_slice(&1u32.to_le_bytes())
        })
        .is_err());
        assert!(decode_frames(message).is_err());
    }

    #[test]
    fn message_limit_is_consistent_on_write_and_read() {
        // The cap must clear the largest message RTPS can hand down: a 65000-byte
        // payload stays a single DATA instead of fragmenting.
        let at_limit = test_message(USER_WRITER, &vec![0u8; 65_000]);
        assert!(at_limit.len() <= MAX_PAYLOAD_SIZE);
        let mut wire = Vec::new();
        encode_frame(&at_limit, &mut wire).unwrap();
        assert!(decode_frames(wire).is_ok());

        let oversized = test_message(USER_WRITER, &vec![0u8; MAX_PAYLOAD_SIZE]);
        assert!(encode_frame(&oversized, &mut Vec::new()).is_err());

        let mut prefix = Vec::from(&oversized[..RTPS_HEADER_SIZE]);
        prefix.extend_from_slice(&[SubmessageId::MSG_LEN.as_u8(), MSG_LEN_FLAGS]);
        prefix.extend_from_slice(&4u16.to_le_bytes());
        prefix.extend_from_slice(&((oversized.len() + MSG_LEN_SIZE) as u32).to_le_bytes());
        assert!(decode_frames(prefix).is_err());
    }

    #[test]
    fn pooled_payload_returns_after_last_bytes_clone_drops() {
        let pool = FrameBufferPool::new();
        let mut wire = Vec::new();
        encode_frame(&test_message(USER_WRITER, b"pooled"), &mut wire).unwrap();

        let mut state = FrameReadState::default();
        let mut frames = Vec::new();
        state.read_available(&mut Cursor::new(wire), &pool, &mut frames).unwrap();
        let frame = frames.pop().unwrap();

        let clone = frame.payload.clone();
        drop(frame);
        assert_eq!(pool.cached_count(), 0);
        drop(clone);
        assert_eq!(pool.cached_count(), 1);
    }
}
