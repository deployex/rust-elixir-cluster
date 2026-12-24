//! Stage A: a Rust process that joins an Erlang/Elixir cluster as a hidden
//! node, registers the local name "main", and replies to
//! `{:ping, from_pid, payload}` messages with `{:pong, payload}`.
//!
//! This is the minimal proof that a Rust process can be a real cluster
//! member - it shows up in `Node.list(:connected)` on the Elixir side - and
//! exchange plain Erlang messages, with no NIF and no HTTP layer involved.
//!
//! With `OTP_TLS_CERT_PATH` set, it instead speaks mutual TLS distribution -
//! matching DeployEx's own default when it is the one calling `Node.connect/1`
//! into this process - loading `<dir>/deployex.crt`, `<dir>/deployex.key` and
//! `<dir>/ca.crt` the same way DeployEx's own `rel/env.sh.eex` does (see
//! `erl_dist_tls`). Without it, this falls back to plain-TCP distribution as
//! before, which only works against a DeployEx configured with
//! `DEPLOYEX_OTP_TLS_ENABLED=false`.

use erl_dist::handshake::{HandshakeStatus, ServerSideHandshake};
use erl_dist::message::Message;
use erl_dist::node::{Creation, LocalNode, NodeName};
use erl_dist::term::{Atom, Pid, Term, Tuple};
use erl_dist_tls::TlsAcceptor;
use futures::io::{AsyncRead, AsyncWrite};
use futures::stream::StreamExt;

const REGISTERED_NAME: &str = "main";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::init();
    let node_name_arg = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "rust_echo@macbook-pro".to_string());
    let cookie = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "demo_cookie".to_string());

    let local_node: NodeName = node_name_arg.parse()?;
    println!("Starting echo agent as node: {local_node}");
    println!("Registered process name: {REGISTERED_NAME}");

    let tls_acceptor = match std::env::var("OTP_TLS_CERT_PATH") {
        Ok(dir) => {
            let identity = erl_dist_tls::load_identity(&dir)?;
            let config = erl_dist_tls::server_config(&identity)?;
            println!("mTLS enabled, cert dir: {dir}");
            Some(TlsAcceptor::from(config))
        }
        Err(_) => {
            println!("mTLS disabled (OTP_TLS_CERT_PATH not set), plain-TCP distribution");
            None
        }
    };

    smol::block_on(async {
        let listener = smol::net::TcpListener::bind("0.0.0.0:0").await?;
        let listening_port = listener.local_addr()?.port();
        println!("Listening on port: {listening_port}");

        let node_entry = erl_dist::epmd::NodeEntry::new_hidden(local_node.name(), listening_port);
        let epmd_addr = (local_node.host(), erl_dist::epmd::DEFAULT_EPMD_PORT);
        let stream = smol::net::TcpStream::connect(epmd_addr).await?;
        let epmd_client = erl_dist::epmd::EpmdClient::new(stream);
        let (keepalive_connection, creation) = epmd_client.register(node_entry).await?;
        println!("Registered with EPMD, creation={creation:?}");
        println!("Ready - waiting for Elixir nodes to connect...");

        let mut incoming = listener.incoming();
        while let Some(stream) = incoming.next().await.transpose()? {
            let local_node = LocalNode::new(local_node.clone(), creation);
            let cookie = cookie.clone();
            match tls_acceptor.clone() {
                Some(acceptor) => {
                    smol::spawn(async move {
                        let stream = match erl_dist_tls::accept(&acceptor, stream).await {
                            Ok(stream) => stream,
                            Err(e) => {
                                println!("TLS handshake error: {e}");
                                return;
                            }
                        };
                        match handle_connection(local_node, cookie, stream, true).await {
                            Ok(()) => println!("Peer disconnected"),
                            Err(e) => println!("Connection error: {e}"),
                        }
                    })
                    .detach();
                }
                None => {
                    smol::spawn(async move {
                        match handle_connection(local_node, cookie, stream, false).await {
                            Ok(()) => println!("Peer disconnected"),
                            Err(e) => println!("Connection error: {e}"),
                        }
                    })
                    .detach();
                }
            }
        }

        std::mem::drop(keepalive_connection);
        Ok::<(), Box<dyn std::error::Error>>(())
    })
}

async fn handle_connection<T>(
    local_node: LocalNode,
    cookie: String,
    stream: T,
    tls: bool,
) -> Result<(), Box<dyn std::error::Error>>
where
    T: AsyncRead + AsyncWrite + Unpin + Clone,
{
    // Over TLS, Erlang's `inet_tls_dist` frames even the handshake phase with a 4-byte
    // length prefix (its socket never switches to `{packet, 2}` the way plain-TCP
    // distribution's listening socket does - see `erl_dist_tls::HandshakeFraming`'s own
    // doc comment for the OTP source references). `erl_dist`'s handshake code only knows
    // the plain-TCP (2-byte) framing, so the TLS case runs it over a translating wrapper
    // built from a clone of the same shared connection; the message channel below always
    // uses the original `stream`, since `erl_dist::message::channel` already speaks
    // 4-byte-prefixed frames natively, matching both transports post-handshake.
    let peer_node = if tls {
        let mut handshake = ServerSideHandshake::new(
            erl_dist_tls::HandshakeFraming::new(stream.clone()),
            local_node.clone(),
            &cookie,
        );
        let status = if handshake.execute_recv_name().await?.is_some() {
            HandshakeStatus::Ok
        } else {
            HandshakeStatus::Named {
                name: "generated_name".to_owned(),
                creation: Creation::random(),
            }
        };
        let (_handshake_stream, peer_node) = handshake.execute_rest(status).await?;
        peer_node
    } else {
        let mut handshake = ServerSideHandshake::new(stream.clone(), local_node.clone(), &cookie);
        let status = if handshake.execute_recv_name().await?.is_some() {
            HandshakeStatus::Ok
        } else {
            HandshakeStatus::Named {
                name: "generated_name".to_owned(),
                creation: Creation::random(),
            }
        };
        let (_handshake_stream, peer_node) = handshake.execute_rest(status).await?;
        peer_node
    };
    println!("Handshake complete with peer: {peer_node:?}");

    let (mut tx, rx) = erl_dist::message::channel(stream, local_node.flags & peer_node.flags);
    let mut msg_future = Box::pin(rx.recv_owned());
    loop {
        let result = futures::future::select(
            msg_future,
            smol::Timer::after(std::time::Duration::from_secs(15)),
        )
        .await;
        match result {
            futures::future::Either::Left((result, _)) => {
                let (msg, rx) = result?;
                handle_message(msg, &mut tx).await?;
                msg_future = Box::pin(rx.recv_owned());
            }
            futures::future::Either::Right((_, f)) => {
                msg_future = f;
                tx.send(Message::Tick).await?;
            }
        }
    }
}

async fn handle_message<T>(
    msg: Message,
    tx: &mut erl_dist::message::Sender<T>,
) -> Result<(), Box<dyn std::error::Error>>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    match msg {
        Message::RegSend(reg_send) if reg_send.to_name.name == REGISTERED_NAME => {
            println!(
                "Received RegSend to '{REGISTERED_NAME}': {:?}",
                reg_send.message
            );
            if let Some(reply) = handle_ping(&reg_send.message) {
                tx.send(reply).await?;
            }
        }
        Message::Send(send) => {
            println!("Received Send to {:?}: {:?}", send.to_pid, send.message);
        }
        Message::Tick => {
            // keepalive, nothing to do
        }
        other => {
            println!("Received unhandled message: {other:?}");
        }
    }
    Ok(())
}

/// Matches `{:ping, from_pid, payload}` and builds the `Message::send` reply
/// `{:pong, payload}` addressed back to `from_pid`.
fn handle_ping(message: &Term) -> Option<Message> {
    let Term::Tuple(Tuple { elements }) = message else {
        return None;
    };
    if elements.len() != 3 {
        return None;
    }
    let Term::Atom(Atom { name }) = &elements[0] else {
        return None;
    };
    if name != "ping" {
        return None;
    }
    let Term::Pid(from_pid) = &elements[1] else {
        return None;
    };
    let payload = elements[2].clone();

    let reply = Tuple {
        elements: vec![Atom::from("pong").into(), payload],
    };
    println!("Replying {:?} -> pong", from_pid);
    Some(Message::send(from_pid.clone() as Pid, Term::Tuple(reply)))
}
