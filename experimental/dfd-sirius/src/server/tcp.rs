//! A TCP accept is not a gRPC connection. Give each socket an opaque local
//! serial so only the connection that initialized this rank may issue work.
//! A peer address is not sufficient: the OS can reuse its port.
use std::{
    io,
    pin::Pin,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tonic::transport::server::Connected;

pub(super) struct ControlSocket(TcpStream, ChannelId);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct ChannelId(u64);

impl From<TcpStream> for ControlSocket {
    fn from(stream: TcpStream) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(stream, ChannelId(NEXT.fetch_add(1, Ordering::Relaxed)))
    }
}

impl Connected for ControlSocket {
    type ConnectInfo = ChannelId;
    fn connect_info(&self) -> ChannelId {
        self.1
    }
}

impl AsyncRead for ControlSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for ControlSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}
