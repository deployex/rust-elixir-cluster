//! Stage B: a Rust process that loads a small local LLM (Qwen2-0.5B-Instruct,
//! GGUF, via candle) and joins an Erlang/Elixir cluster as a hidden node
//! under the name "main". On `{:generate, request_id, caller_pid, prompt,
//! max_tokens}` it runs generation and streams tokens back as
//! `{:token, request_id, token_text}`, finishing with `{:done, request_id}`.
//!
//! This is the point of the whole demo: a multi-hundred-MB model loaded and
//! run entirely inside a separate OS process, reachable from Elixir only
//! through cluster messages - a crash here never touches the BEAM.

use candle_core::quantized::gguf_file;
use candle_core::{Device, Tensor};
use candle_examples::token_output_stream::TokenOutputStream;
use candle_transformers::generation::{LogitsProcessor, Sampling};
use candle_transformers::models::quantized_qwen2::ModelWeights as Qwen2;
use erl_dist::handshake::{HandshakeStatus, ServerSideHandshake};
use erl_dist::message::Message;
use erl_dist::node::{Creation, LocalNode, NodeName};
use erl_dist::term::{Atom, FixInteger, Pid, Term, Tuple};
use erl_dist_tls::TlsAcceptor;
use futures::io::{AsyncRead, AsyncWrite};
use futures::stream::StreamExt;
use tokenizers::Tokenizer;

const REGISTERED_NAME: &str = "main";

/// A generation request decoded off the wire. `out_tx` is the *requesting connection's
/// own* channel, not a channel shared across connections: with more than one Elixir peer
/// connected (DeployEx itself, for the OTP-connected status, and the orchestrator), a
/// single shared out channel cloned into every `handle_connection` task would let any of
/// them race to dequeue a reply meant for another peer's pid - and Erlang distribution has
/// no multi-hop routing, so a reply sent out on the wrong connection is just silently
/// dropped by whichever node receives it. Tagging the request with the channel to reply on
/// keeps a reply on the connection it belongs to.
struct GenerateRequest {
    request_id: Term,
    caller_pid: Pid,
    prompt: String,
    max_tokens: usize,
    out_tx: async_channel::Sender<OutMsg>,
}

/// Outbound events the model-runner thread sends back to the connection task.
enum OutMsg {
    Token {
        caller_pid: Pid,
        request_id: Term,
        text: String,
    },
    Done {
        caller_pid: Pid,
        request_id: Term,
    },
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // DeployEx execs the release binary directly, with no CLI args - it sets RELEASE_NODE
    // and RELEASE_COOKIE as env vars instead (see Foundation.Language.Rust,
    // non_beam_distribution_env: true). Those take priority; CLI args and then the
    // hardcoded defaults are what the standalone demo (run by hand, no DeployEx involved) uses.
    let node_name_arg =
        ensure_full_node_name(env_or_arg("RELEASE_NODE", 1, "rust_llm@macbook-pro"));
    let cookie = env_or_arg("RELEASE_COOKIE", 2, "demo_cookie");
    let model_path = env_or_arg(
        "LLM_MODEL_PATH",
        3,
        "../models/qwen2-0_5b-instruct-q4_0.gguf",
    );
    let tokenizer_path = env_or_arg("LLM_TOKENIZER_PATH", 4, "../models/tokenizer.json");

    let local_node: NodeName = node_name_arg.parse()?;

    println!("Loading model from {model_path}...");
    let start = std::time::Instant::now();
    let mut file = std::fs::File::open(&model_path)?;
    let content = gguf_file::Content::read(&mut file).map_err(|e| e.with_path(&model_path))?;
    let device = Device::Cpu;
    let model = Qwen2::from_gguf(content, &mut file, &device)?;
    println!("Model loaded in {:.2}s", start.elapsed().as_secs_f32());

    let tokenizer = Tokenizer::from_file(&tokenizer_path).map_err(|e| format!("{e}"))?;

    // The model runs synchronously on a dedicated OS thread (candle inference is
    // CPU-bound, blocking code). Requests arrive over `req_rx`, shared by every
    // connection; token/done events go back out over the requesting connection's own
    // out_tx, carried on the request itself (see GenerateRequest). Both ends of
    // async_channel support blocking (sync) and async use, which is what lets this
    // bridge the sync model thread and the async cluster-connection tasks below.
    let (req_tx, req_rx) = async_channel::unbounded::<GenerateRequest>();
    std::thread::spawn(move || run_model(model, tokenizer, device, req_rx));

    println!("Starting LLM agent as node: {local_node}");
    println!("Registered process name: {REGISTERED_NAME}");

    // With OTP_TLS_CERT_PATH set, speak mutual TLS distribution instead of plain TCP -
    // matching DeployEx's own default when it is the one calling `Node.connect/1` into
    // this process (see erl_dist_tls and echo_agent's identical setup).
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
            let req_tx = req_tx.clone();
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
                        match handle_connection(local_node, cookie, stream, req_tx, true).await {
                            Ok(()) => println!("Peer disconnected"),
                            Err(e) => println!("Connection error: {e}"),
                        }
                    })
                    .detach();
                }
                None => {
                    smol::spawn(async move {
                        match handle_connection(local_node, cookie, stream, req_tx, false).await {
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

type MsgResult<T> = Result<(Message, erl_dist::message::Receiver<T>), erl_dist::message::RecvError>;
type BoxMsgFut<T> = std::pin::Pin<Box<dyn std::future::Future<Output = MsgResult<T>> + Send>>;

const TICK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(15);

async fn handle_connection<T>(
    local_node: LocalNode,
    cookie: String,
    stream: T,
    req_tx: async_channel::Sender<GenerateRequest>,
    tls: bool,
) -> Result<(), Box<dyn std::error::Error>>
where
    T: AsyncRead + AsyncWrite + Unpin + Clone + Send + 'static,
{
    // This connection's own channel for replies to the requests it sends in - never
    // shared with another connection, see GenerateRequest's out_tx field.
    let (out_tx, out_rx) = async_channel::unbounded::<OutMsg>();
    // Over TLS, Erlang's `inet_tls_dist` frames even the handshake phase with a 4-byte
    // length prefix instead of the 2-byte prefix `erl_dist` hardcodes for it - see
    // `erl_dist_tls::HandshakeFraming`'s doc comment (same reasoning as echo_agent's
    // handle_connection). The message channel below always uses the original `stream`,
    // since `erl_dist::message::channel` already speaks 4-byte-prefixed frames natively.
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
    let msg_future: BoxMsgFut<T> = Box::pin(rx.recv_owned());
    let mut incoming_or_tick =
        futures::future::select(msg_future, smol::Timer::after(TICK_INTERVAL));
    let mut out_future = Box::pin(out_rx.recv());
    loop {
        match futures::future::select(incoming_or_tick, out_future).await {
            // An incoming distribution message or the keepalive timer fired.
            futures::future::Either::Left((inner, pending_out_future)) => {
                out_future = pending_out_future;
                incoming_or_tick = match inner {
                    futures::future::Either::Left((result, _timer)) => {
                        let (msg, rx) = result?;
                        handle_incoming(msg, &req_tx, &out_tx).await;
                        let next_msg_future: BoxMsgFut<T> = Box::pin(rx.recv_owned());
                        futures::future::select(next_msg_future, smol::Timer::after(TICK_INTERVAL))
                    }
                    futures::future::Either::Right((_instant, pending_msg_future)) => {
                        tx.send(Message::Tick).await?;
                        futures::future::select(
                            pending_msg_future,
                            smol::Timer::after(TICK_INTERVAL),
                        )
                    }
                };
            }
            // A token or done event came back from the model thread.
            futures::future::Either::Right((out_result, pending_incoming_or_tick)) => {
                incoming_or_tick = pending_incoming_or_tick;
                if let Ok(out_msg) = out_result {
                    send_out_msg(&mut tx, out_msg).await?;
                }
                out_future = Box::pin(out_rx.recv());
            }
        }
    }
}

async fn handle_incoming(
    msg: Message,
    req_tx: &async_channel::Sender<GenerateRequest>,
    out_tx: &async_channel::Sender<OutMsg>,
) {
    match msg {
        Message::RegSend(reg_send) if reg_send.to_name.name == REGISTERED_NAME => {
            println!(
                "Received RegSend to '{REGISTERED_NAME}': {:?}",
                reg_send.message
            );
            match parse_generate_request(&reg_send.message, out_tx.clone()) {
                Some(req) => {
                    let _ = req_tx.send(req).await;
                }
                None => println!("Ignoring message: not a recognized {{:generate, ...}} tuple"),
            }
        }
        Message::Tick => {}
        other => println!("Received unhandled message: {other:?}"),
    }
}

async fn send_out_msg<T>(
    tx: &mut erl_dist::message::Sender<T>,
    out_msg: OutMsg,
) -> Result<(), Box<dyn std::error::Error>>
where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let (to_pid, term) = match out_msg {
        OutMsg::Token {
            caller_pid,
            request_id,
            text,
        } => {
            let tuple = Tuple {
                elements: vec![
                    Atom::from("token").into(),
                    request_id,
                    Term::Binary(erl_dist::term::Binary {
                        bytes: text.into_bytes(),
                    }),
                ],
            };
            (caller_pid, Term::Tuple(tuple))
        }
        OutMsg::Done {
            caller_pid,
            request_id,
        } => {
            let tuple = Tuple {
                elements: vec![Atom::from("done").into(), request_id],
            };
            (caller_pid, Term::Tuple(tuple))
        }
    };
    tx.send(Message::send(to_pid, term)).await?;
    Ok(())
}

/// Matches `{:generate, request_id, caller_pid, prompt, max_tokens}`.
fn parse_generate_request(
    message: &Term,
    out_tx: async_channel::Sender<OutMsg>,
) -> Option<GenerateRequest> {
    let Term::Tuple(Tuple { elements }) = message else {
        return None;
    };
    if elements.len() != 5 {
        return None;
    }
    let Term::Atom(Atom { name }) = &elements[0] else {
        return None;
    };
    if name != "generate" {
        return None;
    }
    let request_id = elements[1].clone();
    let Term::Pid(caller_pid) = &elements[2] else {
        return None;
    };
    let prompt = match &elements[3] {
        Term::Binary(b) => String::from_utf8(b.bytes.clone()).ok()?,
        _ => return None,
    };
    let max_tokens = match &elements[4] {
        Term::FixInteger(FixInteger { value }) => *value as usize,
        _ => return None,
    };

    Some(GenerateRequest {
        request_id,
        caller_pid: caller_pid.clone(),
        prompt,
        max_tokens,
        out_tx,
    })
}

/// Runs on its own OS thread: pulls requests, runs candle inference synchronously,
/// and streams decoded token text back out as it becomes available.
fn run_model(
    mut model: Qwen2,
    tokenizer: Tokenizer,
    device: Device,
    req_rx: async_channel::Receiver<GenerateRequest>,
) {
    while let Ok(req) = req_rx.recv_blocking() {
        if let Err(e) = generate(&mut model, &tokenizer, &device, &req) {
            println!("Generation error: {e}");
        }
        let _ = req.out_tx.send_blocking(OutMsg::Done {
            caller_pid: req.caller_pid,
            request_id: req.request_id,
        });
    }
}

fn generate(
    model: &mut Qwen2,
    tokenizer: &Tokenizer,
    device: &Device,
    req: &GenerateRequest,
) -> candle_core::Result<()> {
    model.clear_kv_cache();
    let mut tos = TokenOutputStream::new(tokenizer.clone());

    let prompt_str = format!(
        "<|im_start|>user\n{}<|im_end|>\n<|im_start|>assistant\n",
        req.prompt
    );
    let tokens = tos
        .tokenizer()
        .encode(prompt_str, true)
        .map_err(candle_core::Error::msg)?;
    let prompt_tokens = tokens.get_ids().to_vec();

    let eos_token = tos
        .tokenizer()
        .get_vocab(true)
        .get("<|im_end|>")
        .copied()
        .unwrap_or(0);

    let mut logits_processor =
        LogitsProcessor::from_sampling(299792458, Sampling::All { temperature: 0.8 });

    let input = Tensor::new(prompt_tokens.as_slice(), device)?.unsqueeze(0)?;
    let logits = model.forward(&input, 0)?.squeeze(0)?;
    let mut next_token = logits_processor.sample(&logits)?;
    let mut all_tokens = vec![next_token];
    if let Some(t) = tos
        .next_token(next_token)
        .map_err(candle_core::Error::msg)?
    {
        let _ = req.out_tx.send_blocking(OutMsg::Token {
            caller_pid: req.caller_pid.clone(),
            request_id: req.request_id.clone(),
            text: t,
        });
    }

    for index in 0..req.max_tokens.saturating_sub(1) {
        if next_token == eos_token {
            break;
        }
        let input = Tensor::new(&[next_token], device)?.unsqueeze(0)?;
        let logits = model
            .forward(&input, prompt_tokens.len() + index)?
            .squeeze(0)?;
        let logits = candle_transformers::utils::apply_repeat_penalty(&logits, 1.1, &all_tokens)?;
        next_token = logits_processor.sample(&logits)?;
        all_tokens.push(next_token);
        if let Some(t) = tos
            .next_token(next_token)
            .map_err(candle_core::Error::msg)?
        {
            let _ = req.out_tx.send_blocking(OutMsg::Token {
                caller_pid: req.caller_pid.clone(),
                request_id: req.request_id.clone(),
                text: t,
            });
        }
    }

    if let Some(rest) = tos.decode_rest().map_err(candle_core::Error::msg)? {
        let _ = req.out_tx.send_blocking(OutMsg::Token {
            caller_pid: req.caller_pid.clone(),
            request_id: req.request_id.clone(),
            text: rest,
        });
    }

    Ok(())
}

/// `env_var` if set (DeployEx's own env, when `non_beam_distribution_env: true`), else the
/// nth CLI arg (the standalone demo, run by hand), else `default`.
fn env_or_arg(env_var: &str, arg_index: usize, default: &str) -> String {
    std::env::var(env_var)
        .ok()
        .or_else(|| std::env::args().nth(arg_index))
        .unwrap_or_else(|| default.to_string())
}

/// `RELEASE_NODE`, when DeployEx sets it, is a bare sname with no `@host` - the BEAM gets
/// the host part from its own `-sname` flag, which a Rust binary has no equivalent of. Add
/// it ourselves when missing, by shelling out to `hostname -s` (avoids a new dependency for
/// one lookup).
fn ensure_full_node_name(name: String) -> String {
    if name.contains('@') {
        return name;
    }
    let host = std::process::Command::new("hostname")
        .arg("-s")
        .output()
        .ok()
        .and_then(|out| String::from_utf8(out.stdout).ok())
        .unwrap_or_else(|| "localhost".to_string());
    format!("{}@{}", name, host.trim())
}
