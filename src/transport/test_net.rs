//! Test-only loopback transport that uses real OS TCP sockets when permitted
//! and transparently falls back to an in-memory `tokio::io::duplex` switchboard
//! when the execution sandbox denies TCP socket creation/binding (`EPERM` /
//! `ErrorKind::PermissionDenied`).
//!
//! Setting `CELEBORN_TEST_FORCE_DUPLEX=1` forces the in-memory fallback path
//! so both real-TCP and sandboxed-duplex execution can be verified explicitly.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::task::{Context, Poll};

use dashmap::DashMap;
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex as AsyncMutex};

const DUPLEX_BUF_SIZE: usize = 256 * 1024;
const LISTEN_PORT_START: u16 = 40_000;
const LISTEN_PORT_RANGE: u16 = 15_000;
const CLIENT_PORT_START: u16 = 20_000;
const CLIENT_PORT_RANGE: u16 = 19_000;

type PendingConn = (DuplexStream, SocketAddr);

struct ListenerEntry {
    id: u64,
    tx: mpsc::Sender<PendingConn>,
}

struct Switchboard {
    listeners: DashMap<SocketAddr, ListenerEntry>,
    next_listener_id: AtomicU64,
    next_listen_port: AtomicU16,
    next_client_port: AtomicU16,
}

impl Switchboard {
    fn new() -> Self {
        Self {
            listeners: DashMap::new(),
            next_listener_id: AtomicU64::new(1),
            next_listen_port: AtomicU16::new(0),
            next_client_port: AtomicU16::new(0),
        }
    }

    fn alloc_client_port(&self) -> u16 {
        let offset = self.next_client_port.fetch_add(1, Ordering::Relaxed) % CLIENT_PORT_RANGE;
        CLIENT_PORT_START + offset
    }

    fn bind(&self, bind_addr: SocketAddr, backlog: i32) -> io::Result<DuplexListener> {
        let queue_cap = backlog.clamp(16, 4096) as usize;
        let (tx, rx) = mpsc::channel(queue_cap);
        let id = self.next_listener_id.fetch_add(1, Ordering::Relaxed);

        let local_addr = if bind_addr.port() == 0 {
            let mut allocated = None;
            for _ in 0..LISTEN_PORT_RANGE {
                let offset =
                    self.next_listen_port.fetch_add(1, Ordering::Relaxed) % LISTEN_PORT_RANGE;
                let candidate = SocketAddr::new(bind_addr.ip(), LISTEN_PORT_START + offset);
                use dashmap::mapref::entry::Entry;
                if let Entry::Vacant(vacant) = self.listeners.entry(candidate) {
                    vacant.insert(ListenerEntry { id, tx: tx.clone() });
                    allocated = Some(candidate);
                    break;
                }
            }
            allocated.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    "in-memory test switchboard exhausted ephemeral ports",
                )
            })?
        } else {
            use dashmap::mapref::entry::Entry;
            match self.listeners.entry(bind_addr) {
                Entry::Vacant(vacant) => {
                    vacant.insert(ListenerEntry { id, tx });
                    bind_addr
                }
                Entry::Occupied(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        format!("in-memory test address already in use: {bind_addr}"),
                    ));
                }
            }
        };

        Ok(DuplexListener {
            id,
            local_addr,
            rx: AsyncMutex::new(rx),
        })
    }

    fn lookup(&self, addr: SocketAddr) -> Option<(SocketAddr, u64, mpsc::Sender<PendingConn>)> {
        if let Some(entry) = self.listeners.get(&addr) {
            return Some((addr, entry.id, entry.tx.clone()));
        }
        if addr.ip().is_loopback() {
            let wildcard = match addr {
                SocketAddr::V4(_) => {
                    SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), addr.port())
                }
                SocketAddr::V6(_) => {
                    SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), addr.port())
                }
            };
            if let Some(entry) = self.listeners.get(&wildcard) {
                return Some((wildcard, entry.id, entry.tx.clone()));
            }
        }
        None
    }

    fn remove_if_matching(&self, addr: SocketAddr, id: u64) {
        let _ = self.listeners.remove_if(&addr, |_, entry| entry.id == id);
    }
}

fn switchboard() -> &'static Switchboard {
    static INSTANCE: OnceLock<Switchboard> = OnceLock::new();
    INSTANCE.get_or_init(Switchboard::new)
}

fn force_duplex() -> bool {
    std::env::var_os("CELEBORN_TEST_FORCE_DUPLEX")
        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
}

fn bind_os_tcp_listener(bind_addr: SocketAddr, backlog: i32) -> io::Result<TcpListener> {
    let domain = match bind_addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    #[cfg(not(windows))]
    {
        socket.set_reuse_address(true)?;
    }
    socket.set_nonblocking(true)?;
    socket.bind(&SockAddr::from(bind_addr))?;
    socket.listen(backlog.max(1))?;

    let std_listener: std::net::TcpListener = socket.into();
    TcpListener::from_std(std_listener)
}

pub(crate) struct DuplexListener {
    id: u64,
    local_addr: SocketAddr,
    rx: AsyncMutex<mpsc::Receiver<PendingConn>>,
}

impl Drop for DuplexListener {
    fn drop(&mut self) {
        switchboard().remove_if_matching(self.local_addr, self.id);
    }
}

pub(crate) enum TestListener {
    Tcp(TcpListener),
    Duplex(DuplexListener),
}

impl TestListener {
    pub(crate) fn bind_socket_addr(bind_addr: SocketAddr, backlog: i32) -> io::Result<Self> {
        if !force_duplex() {
            match bind_os_tcp_listener(bind_addr, backlog) {
                Ok(listener) => return Ok(Self::Tcp(listener)),
                Err(err) if err.kind() == io::ErrorKind::PermissionDenied => {}
                Err(err) => return Err(err),
            }
        }
        Ok(Self::Duplex(switchboard().bind(bind_addr, backlog)?))
    }

    pub(crate) fn bind_local() -> io::Result<Self> {
        Self::bind_socket_addr(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), 128)
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(listener) => listener.local_addr(),
            Self::Duplex(listener) => Ok(listener.local_addr),
        }
    }

    pub(crate) async fn accept(&self) -> io::Result<(TestStream, SocketAddr)> {
        match self {
            Self::Tcp(listener) => {
                let (stream, peer) = listener.accept().await?;
                Ok((TestStream::Tcp(stream), peer))
            }
            Self::Duplex(listener) => {
                let mut rx = listener.rx.lock().await;
                let (io, peer_addr) = rx.recv().await.ok_or_else(|| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "in-memory test listener closed")
                })?;
                Ok((
                    TestStream::Duplex {
                        io,
                        local_addr: listener.local_addr,
                    },
                    peer_addr,
                ))
            }
        }
    }
}

#[derive(Debug)]
pub(crate) enum TestStream {
    Tcp(TcpStream),
    Duplex {
        io: DuplexStream,
        local_addr: SocketAddr,
    },
}

impl TestStream {
    pub(crate) async fn connect(addr: SocketAddr) -> io::Result<Self> {
        if let Some((key, id, tx)) = switchboard().lookup(addr) {
            let client_addr = SocketAddr::new(addr.ip(), switchboard().alloc_client_port());
            let (server_io, client_io) = tokio::io::duplex(DUPLEX_BUF_SIZE);
            if tx.send((server_io, client_addr)).await.is_err() {
                switchboard().remove_if_matching(key, id);
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    format!("in-memory test listener closed: {addr}"),
                ));
            }
            return Ok(Self::Duplex {
                io: client_io,
                local_addr: client_addr,
            });
        }

        if force_duplex() {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                format!("in-memory test loopback: connection refused to {addr}"),
            ));
        }

        match TcpStream::connect(addr).await {
            Ok(stream) => Ok(Self::Tcp(stream)),
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => Err(io::Error::new(
                io::ErrorKind::ConnectionRefused,
                format!("sandboxed test loopback: connection refused to {addr}"),
            )),
            Err(err) => Err(err),
        }
    }

    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Tcp(stream) => stream.local_addr(),
            Self::Duplex { local_addr, .. } => Ok(*local_addr),
        }
    }

    pub(crate) fn as_tcp(&self) -> Option<&TcpStream> {
        match self {
            Self::Tcp(stream) => Some(stream),
            Self::Duplex { .. } => None,
        }
    }
}

impl AsyncRead for TestStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Duplex { io, .. } => Pin::new(io).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TestStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Duplex { io, .. } => Pin::new(io).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::Duplex { io, .. } => Pin::new(io).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Duplex { io, .. } => Pin::new(io).poll_shutdown(cx),
        }
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Tcp(stream) => Pin::new(stream).poll_write_vectored(cx, bufs),
            Self::Duplex { io, .. } => Pin::new(io).poll_write_vectored(cx, bufs),
        }
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Self::Tcp(stream) => stream.is_write_vectored(),
            Self::Duplex { io, .. } => io.is_write_vectored(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn duplex_switchboard_roundtrip_and_drop_refusal() {
        let listener = TestListener::Duplex(
            switchboard()
                .bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), 16)
                .unwrap(),
        );
        let addr = listener.local_addr().unwrap();
        assert_ne!(addr.port(), 0);

        let (client_res, accept_res) = tokio::join!(TestStream::connect(addr), listener.accept());
        let mut client = client_res.unwrap();
        let (mut server, peer) = accept_res.unwrap();
        assert_eq!(client.local_addr().unwrap(), peer);
        assert_eq!(server.local_addr().unwrap(), addr);

        client.write_all(b"ping").await.unwrap();
        let mut buf = [0u8; 4];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");

        drop(listener);
        let err = TestStream::connect(addr).await.err().unwrap();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionRefused);
    }
}
