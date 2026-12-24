//! Mutual TLS for `erl_dist`, matching DeployEx's own OTP distribution mTLS
//! (see `rel/env.sh.eex` and `guides/docs/local-elixir/README.md`'s
//! "Enhancing OTP Distribution Security with mTLS" in the deployex repo).
//!
//! `erl_dist::handshake::ServerSideHandshake<T>` and `erl_dist::message::channel<T>`
//! are generic over `T: AsyncRead + AsyncWrite + Unpin` (`channel` additionally needs
//! `Clone`, since it hands the same connection to an independent `Sender` and
//! `Receiver`), both from the `futures` crate's io traits. This crate wraps a
//! `futures_rustls::TlsStream<T>` - not `Clone` on its own, since two clones
//! performing TLS reads/writes at once would race on the same cipher and record
//! state - behind `Arc<Mutex<_>>` to satisfy that bound, the same way a raw
//! `smol::net::TcpStream` is already safe to clone because each clone reaches the
//! same underlying file descriptor and the OS, not Rust, serializes the actual I/O.
//! A `std::sync::Mutex` is enough here (not an async one): the critical section is
//! only the synchronous, non-blocking `poll_*` call itself.
//!
//! DeployEx's own `inet_tls.conf` uses one cert/key pair and one CA for both
//! directions (`{server, [...]}` and `{client, [...]}` share the same
//! certfile/keyfile/cacertfile), so [`load_identity`] loads all three once and
//! [`server_config`]/[`client_config`] build a `rustls` config from them that
//! requires and verifies a peer certificate signed by that same CA - matching
//! Erlang's `{verify, verify_peer}`.

use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::io::{AsyncRead, AsyncWrite};
use futures_rustls::rustls::crypto::CryptoProvider;
use futures_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use futures_rustls::rustls::server::WebPkiClientVerifier;
use futures_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig};
pub use futures_rustls::{TlsAcceptor, TlsConnector, TlsStream};

/// `ring`, explicitly, rather than calling the deprecated provider-less `builder()`/
/// `default_provider()` and letting `rustls` pick whichever single provider happens to
/// be the only one compiled in - this crate enables only the `ring` Cargo feature, so
/// that is always what it would pick anyway, but naming it here keeps that dependency
/// visible at the call site instead of implicit in Cargo features.
// ring::default_provider() is deprecated in favor of aws-lc-rs, which also supports
// post-quantum key exchange - irrelevant here, since the Erlang side of this same
// connection (inet_tls_dist) does not negotiate one either, and ring avoids aws-lc-rs's
// extra build-time dependency on cmake, which the builder image this crate is compiled
// in (see devops/docker/publish-binary-app.sh in the deployex repo) may not have.
#[allow(deprecated)]
fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(futures_rustls::rustls::crypto::ring::default_provider())
}

/// A certificate chain, private key and trusted CA, read from the same three PEM
/// files DeployEx itself is configured with (`DEPLOYEX_OTP_TLS_CERT_PATH`, see the
/// deployex repo's `rel/env.sh.eex`): `<dir>/deployex.crt`, `<dir>/deployex.key` and
/// `<dir>/ca.crt`. A node using this crate against DeployEx's own cluster points at
/// the same directory, for the same reason: to be issued by, and trust, the one CA
/// every peer in that cluster already shares.
pub struct Identity {
    pub certs: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub ca: RootCertStore,
}

/// Reads `<dir>/deployex.crt`, `<dir>/deployex.key` and `<dir>/ca.crt`.
pub fn load_identity(dir: impl AsRef<Path>) -> io::Result<Identity> {
    let dir = dir.as_ref();
    let certs = load_certs(&dir.join("deployex.crt"))?;
    let key = load_key(&dir.join("deployex.key"))?;
    let ca_certs = load_certs(&dir.join("ca.crt"))?;

    let mut ca = RootCertStore::empty();
    for cert in ca_certs {
        ca.add(cert)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    }

    Ok(Identity { certs, key, ca })
}

fn load_certs(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let mut reader = io::BufReader::new(std::fs::File::open(path)?);
    rustls_pemfile::certs(&mut reader).collect()
}

fn load_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    let mut reader = io::BufReader::new(std::fs::File::open(path)?);
    rustls_pemfile::private_key(&mut reader)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "no private key in file"))
}

/// A `rustls::ServerConfig` that presents `identity`'s certificate and requires the
/// connecting peer to present one signed by `identity.ca` in return - the accepting
/// side of mutual TLS, matching `inet_tls.conf`'s `{server, [{verify, verify_peer}, ...]}`.
/// This is the role DeployEx's own node takes when it is the one calling `Node.connect/1`
/// into this process (the common case for a `non_beam_distribution_env: true` app).
pub fn server_config(identity: &Identity) -> io::Result<Arc<ServerConfig>> {
    let provider = crypto_provider();
    let client_verifier = WebPkiClientVerifier::builder_with_provider(
        Arc::new(identity.ca.clone()),
        provider.clone(),
    )
    .build()
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(identity.certs.clone(), identity.key.clone_key())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        .map(Arc::new)
}

/// A `rustls::ClientConfig` that presents `identity`'s certificate and verifies the
/// server against `identity.ca` - the connecting side of mutual TLS, matching
/// `inet_tls.conf`'s `{client, [{verify, verify_peer}, ...]}`. Only needed if this
/// process itself initiates a distribution connection rather than only accepting one.
pub fn client_config(identity: &Identity) -> io::Result<Arc<ClientConfig>> {
    ClientConfig::builder_with_provider(crypto_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?
        .with_root_certificates(identity.ca.clone())
        .with_client_auth_cert(identity.certs.clone(), identity.key.clone_key())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        .map(Arc::new)
}

/// Runs the TLS server handshake over an already-accepted connection (the raw TCP
/// accept, and the EPMD registration/listen it followed, still happen as before -
/// this only wraps what `erl_dist`'s own handshake and message channel then run over).
pub async fn accept<T>(acceptor: &TlsAcceptor, stream: T) -> io::Result<SharedTlsStream<T>>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let stream = acceptor.accept(stream).await?;
    Ok(SharedTlsStream::new(stream.into()))
}

/// Runs the TLS client handshake over an already-connected socket, before `erl_dist`'s
/// own `ClientSideHandshake` runs over the result. `server_name` has no real meaning for
/// node-to-node distribution (there is no DNS name to validate, only mutual trust in the
/// shared CA), but `rustls` requires one syntactically - any value accepted by
/// `ServerName::try_from` works, since `identity.ca`'s verifier is the one actually
/// deciding trust here, not a hostname match.
pub async fn connect<T>(
    connector: &TlsConnector,
    server_name: futures_rustls::pki_types::ServerName<'static>,
    stream: T,
) -> io::Result<SharedTlsStream<T>>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let stream = connector.connect(server_name, stream).await?;
    Ok(SharedTlsStream::new(stream.into()))
}

/// A `TlsStream<T>` made [`Clone`] by sharing it behind a mutex, so it satisfies
/// `erl_dist::message::channel`'s `T: AsyncRead + AsyncWrite + Unpin + Clone` bound.
/// See the module docs for why a plain (non-async) mutex is the right tool here.
pub struct SharedTlsStream<T> {
    inner: Arc<Mutex<TlsStream<T>>>,
}

impl<T> Clone for SharedTlsStream<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> SharedTlsStream<T> {
    pub fn new(stream: TlsStream<T>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(stream)),
        }
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncRead for SharedTlsStream<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Pin::new(&mut *guard).poll_read(cx, buf)
    }
}

impl<T: AsyncRead + AsyncWrite + Unpin> AsyncWrite for SharedTlsStream<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Pin::new(&mut *guard).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Pin::new(&mut *guard).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Pin::new(&mut *guard).poll_close(cx)
    }
}

/// Translates between `erl_dist::handshake`'s wire format for the handshake phase
/// (`send_name`/`recv_status`/`recv_challenge`/...) and what Erlang's `inet_tls_dist`
/// actually puts on the wire for that same phase.
///
/// `erl_dist::io::Connection` hardcodes a 2-byte big-endian length prefix for every
/// handshake message - correct for plain-TCP distribution, where the listening socket
/// is opened with `{packet, 2}` (see OTP's `inet_tcp_dist:gen_listen/2`) and only
/// switched to `{packet, 4}` by `f_setopts_pre_nodeup`, which `dist_util:connection/1`
/// calls *after* the whole handshake (send_name through challenge_ack) is already done.
/// `inet_tls_dist`, by contrast, configures the SSL socket with `{packet, 4}` from the
/// moment it is opened (`do_setup`'s `Opts`, `fam_listen`'s `ForcedOptions`) and its own
/// `f_setopts_pre_nodeup` is a no-op - so every handshake message is ALSO 4-byte-prefixed
/// on the wire when the transport is TLS. `erl_dist::message::channel`, used after the
/// handshake, already reads/writes a `u32` length (`read_u32`/`write_u32` in
/// `erl_dist::channel`) and needs no such translation - this wrapper is only for the
/// handshake itself.
///
/// Reads: the first 4 bytes of each message are the real length prefix: this struct
/// consumes those 4 bytes from `inner` and hands the caller the same length encoded as
/// the 2 bytes `erl_dist`'s handshake reader expects, then passes the payload through
/// unchanged. Writes: `erl_dist`'s handshake writer always does `write_u16(len)`,
/// `write_all(payload)`, `flush()` for one message (see
/// `erl_dist::io::HandshakeMessageWriter::finish`) - this struct buffers everything
/// written since the last flush and, on `poll_flush`, reads the 2-byte length back out
/// of that buffer, re-emits it as 4 bytes, and only then flushes `inner`.
pub struct HandshakeFraming<T> {
    inner: T,
    header_buf: [u8; 4],
    header_filled: u8,
    header_ready: bool,
    virtual_header: [u8; 2],
    virtual_served: u8,
    payload_remaining: usize,
    write_buf: Vec<u8>,
    flush_pending: Vec<u8>,
    flush_offset: usize,
}

impl<T> HandshakeFraming<T> {
    pub fn new(inner: T) -> Self {
        Self {
            inner,
            header_buf: [0; 4],
            header_filled: 0,
            header_ready: false,
            virtual_header: [0; 2],
            virtual_served: 2,
            payload_remaining: 0,
            write_buf: Vec::new(),
            flush_pending: Vec::new(),
            flush_offset: 0,
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for HandshakeFraming<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        loop {
            if (this.virtual_served as usize) < this.virtual_header.len() {
                if !this.header_ready {
                    while (this.header_filled as usize) < this.header_buf.len() {
                        let start = this.header_filled as usize;
                        match Pin::new(&mut this.inner)
                            .poll_read(cx, &mut this.header_buf[start..start + 1])
                        {
                            Poll::Ready(Ok(0)) => {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected eof reading handshake length header",
                                )));
                            }
                            Poll::Ready(Ok(n)) => this.header_filled += n as u8,
                            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                            Poll::Pending => return Poll::Pending,
                        }
                    }
                    let len = u32::from_be_bytes(this.header_buf) as usize;
                    this.virtual_header = (len as u16).to_be_bytes();
                    this.payload_remaining = len;
                    this.header_ready = true;
                }
                let avail = &this.virtual_header[this.virtual_served as usize..];
                let n = avail.len().min(buf.len());
                buf[..n].copy_from_slice(&avail[..n]);
                this.virtual_served += n as u8;
                return Poll::Ready(Ok(n));
            }

            if this.payload_remaining == 0 {
                this.header_filled = 0;
                this.header_ready = false;
                this.virtual_served = 0;
                continue;
            }

            let to_read = buf.len().min(this.payload_remaining);
            return match Pin::new(&mut this.inner).poll_read(cx, &mut buf[..to_read]) {
                Poll::Ready(Ok(0)) => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "unexpected eof reading handshake payload",
                ))),
                Poll::Ready(Ok(n)) => {
                    this.payload_remaining -= n;
                    Poll::Ready(Ok(n))
                }
                other => other,
            };
        }
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for HandshakeFraming<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.write_buf.extend_from_slice(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.flush_pending.is_empty() && !this.write_buf.is_empty() {
            if this.write_buf.len() < 2 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "handshake message shorter than its own length prefix",
                )));
            }
            let len = u16::from_be_bytes([this.write_buf[0], this.write_buf[1]]) as usize;
            if this.write_buf.len() != 2 + len {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "handshake message length prefix does not match its own body",
                )));
            }
            let mut transformed = Vec::with_capacity(4 + len);
            transformed.extend_from_slice(&(len as u32).to_be_bytes());
            transformed.extend_from_slice(&this.write_buf[2..]);
            this.write_buf.clear();
            this.flush_pending = transformed;
            this.flush_offset = 0;
        }
        while this.flush_offset < this.flush_pending.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.flush_pending[this.flush_offset..])
            {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "write returned 0",
                    )));
                }
                Poll::Ready(Ok(n)) => this.flush_offset += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.flush_pending.clear();
        this.flush_offset = 0;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        Pin::new(&mut this.inner).poll_close(cx)
    }
}
