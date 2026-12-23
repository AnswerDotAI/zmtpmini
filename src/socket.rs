//! Async ZMTP sockets: handshake, multipart send/receive, `Dealer` and `Sub`.

use bytes::{Bytes, BytesMut};
use std::{mem, sync::Arc};
use tokio::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::sync::{Mutex, MutexGuard, Notify};

use crate::wire::*;

/// Default cap on a single frame's body size (64 MiB).
pub const DEFAULT_MAX_FRAME: usize = 64 * 1024 * 1024;

/// A multipart message or subscription command from a ZMTP peer.
#[derive(Debug, PartialEq, Eq)]
pub enum Incoming {
    /// One complete multipart message.
    Message(Vec<Bytes>),
    /// The peer subscribed to a topic prefix.
    Subscribe(Bytes),
    /// The peer cancelled a topic-prefix subscription.
    Cancel(Bytes),
}

/// An accepted ZMTP peer after its NULL-security handshake has completed.
pub struct Peer<S> { reader: PeerReader<S>, peer_meta: Vec<(String, Bytes)> }

impl<S: AsyncRead + AsyncWrite + Unpin> Peer<S> {
    async fn handshake(mut s: S, server: bool, socket_type: &str, identity: Option<&[u8]>) -> Result<Self> {
        s.write_all(&encode_greeting(server)).await?;
        let mut greeting = [0; GREETING_LEN];
        s.read_exact(&mut greeting).await?;
        check_greeting(&greeting)?;
        let (r, w) = io::split(s);
        let mut frames = FrameReader { s: r, rbuf: BytesMut::new(), parts: vec![], max_frame: DEFAULT_MAX_FRAME };
        let mut writer = FrameWriter { s: w, wbuf: BytesMut::new() };
        writer.command(ready_command(socket_type, identity)).await?;
        let peer_meta = loop {
            let frame = frames.read_frame().await?;
            if !frame.command { return perr("message frame before handshake completed"); }
            match parse_command(&frame.body)? {
                Command::Ready(meta) => break meta, Command::Error(e) => return perr(format!("peer rejected handshake: {e}")),
                Command::Ping { context, .. } => writer.command(pong_command(&context)).await?,
                Command::Subscribe(_) | Command::Cancel(_) => return perr("subscription command during handshake"), Command::Other => {}
            }
        };
        if let Some((_, t)) = peer_meta.iter().find(|(k, _)| k.eq_ignore_ascii_case("socket-type")) {
            let theirs = String::from_utf8_lossy(t);
            if !compatible(socket_type, &theirs) { return perr(format!("peer socket type {theirs} is incompatible with {socket_type}")); }
        }
        let writer = PeerWriter(Arc::new(Outbound { writer: Mutex::new(writer), started: Notify::new() }));
        Ok(Self { reader: PeerReader { frames, writer, ping: None }, peer_meta })
    }

    async fn accept(s: S, socket_type: &str) -> Result<Self> { Self::handshake(s, true, socket_type, None).await }

    /// Accept a DEALER or REQ peer as a ROUTER endpoint.
    pub async fn router(s: S) -> Result<Self> { Self::accept(s, "ROUTER").await }

    /// Accept a SUB peer as a PUB endpoint.
    pub async fn publisher(s: S) -> Result<Self> { Self::accept(s, "PUB").await }

    /// Accept a SUB peer as an XPUB endpoint.
    pub async fn xpublisher(s: S) -> Result<Self> { Self::accept(s, "XPUB").await }

    /// Accept a REQ or DEALER peer as a REP endpoint.
    pub async fn reply(s: S) -> Result<Self> { Self::accept(s, "REP").await }

    /// Metadata properties from the peer's READY command.
    pub fn peer_meta(&self) -> &[(String, Bytes)] { &self.peer_meta }

    /// The peer's ZMTP identity, when it supplied one.
    pub fn identity(&self) -> Option<&[u8]> { self.peer_meta().iter().find(|(k, _)| k.eq_ignore_ascii_case("identity")).map(|(_, value)| &value[..]) }

    /// Cap the body size of each frame received after the handshake, `DEFAULT_MAX_FRAME` until set. `split` keeps the cap.
    pub fn with_max_frame(mut self, max_frame: usize) -> Self { self.reader.frames.max_frame = max_frame; self }

    /// Split this peer into independently driven receive and send halves.
    pub fn split(self) -> (PeerReader<S>, PeerWriter<S>) { let writer = PeerWriter(self.reader.writer.0.clone()); (self.reader, writer) }
}

struct FrameReader<R> { s: R, rbuf: BytesMut, parts: Vec<Bytes>, max_frame: usize }

impl<R: AsyncRead + Unpin> FrameReader<R> {
    async fn read_frame(&mut self) -> Result<RawFrame> {
        loop {
            if let Some(frame) = decode_frame(&mut self.rbuf, self.max_frame)? { return Ok(frame); }
            if self.s.read_buf(&mut self.rbuf).await? == 0 {
                if self.rbuf.is_empty() && self.parts.is_empty() { return Err(Error::Closed); }
                return perr("connection closed during a multipart message");
            }
        }
    }
}

/// Receive half of a ZMTP peer. It answers PINGs through the writer it shares with [`PeerWriter`].
pub struct PeerReader<S = TcpStream> { frames: FrameReader<ReadHalf<S>>, writer: PeerWriter<S>, ping: Option<Bytes> }

impl<S: AsyncRead + AsyncWrite + Unpin> PeerReader<S> {
    async fn read_frame(&mut self) -> Result<RawFrame> {
        let out = &self.writer.0;
        // A sender can be cancelled while this read is already waiting. Finish its bytes without blocking incoming data.
        tokio::select! { biased;
            failed = async { loop {
                out.writer.lock().await.flush().await?;
                out.started.notified().await;
            } } => failed,
            frame = self.frames.read_frame() => frame,
        }
    }

    /// Receive the next multipart message or subscription command, retaining partial frames and pending PONGs across cancellation.
    pub async fn recv(&mut self) -> Result<Incoming> {
        loop {
            if self.ping.is_some() {
                // Keep the PING until we can stage its PONG on the same writer as application messages.
                let mut writer = self.writer.0.writer.lock().await;
                writer.command(pong_command(&self.ping.take().expect("pending ping"))).await?;
            }
            let frame = self.read_frame().await?;
            if frame.command {
                match parse_command(&frame.body)? {
                    Command::Ping { context, .. } => self.ping = Some(context), Command::Subscribe(topic) => return Ok(Incoming::Subscribe(topic)),
                    Command::Cancel(topic) => return Ok(Incoming::Cancel(topic)), Command::Error(e) => return perr(format!("peer error: {e}")),
                    Command::Ready(_) | Command::Other => {}
                }
                continue;
            }
            self.frames.parts.push(frame.body);
            if !frame.more { return Ok(Incoming::Message(mem::take(&mut self.frames.parts))); }
        }
    }

    async fn message(&mut self) -> Result<Vec<Bytes>> { loop { if let Incoming::Message(msg) = self.recv().await? { return Ok(msg); } } }
}

/// Exclusive writer for one ZMTP connection, reached through [`PeerWriter::reserve`].
pub struct FrameWriter<W> { s: W, wbuf: BytesMut }

impl<W: AsyncWrite + Unpin> FrameWriter<W> {
    async fn flush(&mut self) -> Result<()> { self.s.write_all_buf(&mut self.wbuf).await?; Ok(()) }

    /// Send one multipart message.
    pub async fn send(&mut self, parts: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Result<()> {
        let mut parts = parts.into_iter().peekable();
        while let Some(part) = parts.next() { encode_frame(part.as_ref(), parts.peek().is_some(), false, &mut self.wbuf); }
        self.flush().await
    }

    async fn command(&mut self, body: Bytes) -> Result<()> { encode_frame(&body, false, true, &mut self.wbuf); self.flush().await }
}

struct Outbound<S> { writer: Mutex<FrameWriter<WriteHalf<S>>>, started: Notify }

/// Exclusive access to a socket's writer, acquired by [`PeerWriter::reserve`].
pub type PeerSend<'a, S = TcpStream> = MutexGuard<'a, FrameWriter<WriteHalf<S>>>;

/// Independently usable send half of a ZMTP socket. Concurrent writes are serialized.
pub struct PeerWriter<S = TcpStream>(Arc<Outbound<S>>);

impl<S: AsyncWrite + Unpin> PeerWriter<S> {
    /// Send one multipart message.
    pub async fn send(&self, parts: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Result<()> { self.reserve().await.send(parts).await }

    /// Wait for exclusive access without staging a message. Cancelling this wait sends nothing.
    pub async fn reserve(&self) -> PeerSend<'_, S> {
        let writer = self.0.writer.lock().await;
        self.0.started.notify_one();
        writer
    }
}

/// Receive half of a connected DEALER or SUB socket, with transparent PING/PONG.
pub struct ClientReader<S = TcpStream>(PeerReader<S>);

impl<S: AsyncRead + AsyncWrite + Unpin> ClientReader<S> {
    /// Receive one multipart message, retaining partial frames and pending PONGs across cancellation.
    pub async fn recv(&mut self) -> Result<Vec<Bytes>> { self.0.message().await }
}

/// DEALER socket connected to a ROUTER, REP, or DEALER peer (e.g. a Jupyter kernel channel).
pub struct Dealer<S = TcpStream>(Peer<S>);

impl Dealer<TcpStream> {
    /// Connect over TCP (with `TCP_NODELAY`), optionally carrying an Identity.
    pub async fn connect(addr: impl ToSocketAddrs, identity: Option<&[u8]>) -> Result<Self> {
        let s = TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        Self::from_stream(s, identity).await
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Dealer<S> {
    /// Handshake as DEALER over an established stream.
    pub async fn from_stream(s: S, identity: Option<&[u8]>) -> Result<Self> { Peer::handshake(s, false, "DEALER", identity).await.map(Self) }

    /// Split the socket. The reader answers PINGs, even when writes come from a different task.
    pub fn split(self) -> (ClientReader<S>, PeerWriter<S>) { let (rx, tx) = self.0.split(); (ClientReader(rx), tx) }

    /// Send one multipart message.
    pub async fn send(&mut self, parts: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Result<()> { self.0.reader.writer.send(parts).await }

    /// Receive one multipart message.
    pub async fn recv(&mut self) -> Result<Vec<Bytes>> { self.0.reader.message().await }

    /// Metadata properties from the peer's READY command.
    pub fn peer_meta(&self) -> &[(String, Bytes)] { self.0.peer_meta() }

    /// Cap the body size of each frame received after the handshake, `DEFAULT_MAX_FRAME` until set.
    pub fn with_max_frame(self, max_frame: usize) -> Self { Self(self.0.with_max_frame(max_frame)) }
}

/// SUB socket connected to an XPUB or PUB peer.
pub struct Sub<S = TcpStream>(Peer<S>);

impl Sub<TcpStream> {
    /// Connect over TCP (with `TCP_NODELAY`).
    pub async fn connect(addr: impl ToSocketAddrs) -> Result<Self> {
        let s = TcpStream::connect(addr).await?;
        s.set_nodelay(true)?;
        Self::from_stream(s).await
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> Sub<S> {
    /// Handshake as SUB over an established stream.
    pub async fn from_stream(s: S) -> Result<Self> { Peer::handshake(s, false, "SUB", None).await.map(Self) }

    /// Subscribe to messages whose first frame starts with `topic` (empty subscribes to everything).
    pub async fn subscribe(&mut self, topic: &[u8]) -> Result<()> { self.0.reader.writer.reserve().await.command(subscribe_command(topic)).await }

    /// Finish setting subscriptions and receive messages directly from this socket.
    pub fn into_reader(self) -> ClientReader<S> { ClientReader(self.0.reader) }

    /// Receive one multipart message.
    pub async fn recv(&mut self) -> Result<Vec<Bytes>> { self.0.reader.message().await }

    /// Metadata properties from the peer's READY command.
    pub fn peer_meta(&self) -> &[(String, Bytes)] { self.0.peer_meta() }

    /// Cap the body size of each frame received after the handshake, `DEFAULT_MAX_FRAME` until set.
    pub fn with_max_frame(self, max_frame: usize) -> Self { Self(self.0.with_max_frame(max_frame)) }
}
