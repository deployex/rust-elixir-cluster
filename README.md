# Rust + Elixir clustering demo

A companion demo for [DeployEx](https://github.com/deployex/deployex), showing a Rust process joining an Erlang/Elixir cluster as a "hidden node" and being managed by DeployEx the same way a BEAM release is - see DeployEx's [Joining OTP distribution](https://github.com/deployex/deployex/blob/main/guides/docs/local-rust/README.md#7-joining-otp-distribution-non_beam_distribution_env) guide for the DeployEx-side half of this.

The idea: a Rust binary runs as its own OS process and joins the Erlang/Elixir cluster as a "hidden node" over the standard distribution protocol, exchanging plain Erlang messages with it - the same clustering mechanism DeployEx already relies on to reach BEAM nodes, just with Rust on one end.

This is the opposite tradeoff from Rustler, which compiles the Rust code as a NIF into the same OS process as the BEAM. Rustler buys in-process call speed and zero-copy term sharing at the cost of sharing everything else too: one process, one memory space, one crash domain, one build. A clustered Rust node gives up that speed to keep the two sides fully separate - separate OS process, separate memory, separate crash domain, each with its own dependencies and release cadence. A panic on either side cannot take the other down with it. Each side deploys, restarts, rolls back and scales on its own, which also happens to be exactly the shape DeployEx manages: every application in its config, Rust or BEAM, is its own independent unit.

Two stages, two Rust binaries:

- `echo_agent` - proves the clustering mechanism works: joins the cluster, replies to a `{:ping, ...}` message with `{:pong, ...}`.
- `llm_agent` - loads a small local LLM (Qwen2-0.5B-Instruct, GGUF) with [`candle`](https://github.com/huggingface/candle) and streams generated tokens back over the cluster connection as they're produced.

## Layout

```
rust-elixir-cluster/
  rust_agent/        # Cargo workspace
    echo_agent/      # stage A
    llm_agent/       # stage B
    erl_dist_tls/    # mutual TLS for erl_dist, shared by both agents - see "Mutual TLS" below
    models/          # gitignored - model weights go here, see below
  elixir_app/        # Phoenix app (mix project rust_elixir_cluster_demo)
    lib/              # Cluster.Rust (drives llm_agent) and the chat UI it backs - see "Running under DeployEx" below
    scripts/          # standalone demo scripts for stages A and B, run with `elixir --sname ... --cookie ... script.exs`
    rel/              # release config, used when running under DeployEx
  docker/            # DeployEx-managed version of this demo, see "Running under DeployEx" below
```

## Prerequisites

- Rust toolchain (`cargo`, `rustc`).
- `epmd` running (`epmd -daemon` if it isn't already - it usually is, as a side effect of any past `iex` session).
- Elixir/Erlang - matching DeployEx's own pinned versions (see the `deployex` repo's `.tool-versions`) if you want to join a cluster DeployEx itself is part of; any reasonably recent OTP otherwise.

## Crate choices and gotchas

- `erl_dist` (EPMD registration + the distribution protocol handshake) and its own pinned `eetf` (Erlang term encoding, pulled in transitively - importing terms via `erl_dist::term::*` rather than adding `eetf` as a direct dependency avoids a duplicate-crate-version type mismatch).
- `llm_agent` pins `tokenizers = "=0.23.2"` to match the version `candle-examples` depends on internally - same duplicate-crate-version trap, different pair of crates. If you bump `candle-examples`, re-check this pin.
- `candle` was picked over `llama-cpp-2`/`llama-cpp-rs` because it's pure Rust - no C++ llama.cpp to compile - and `candle-transformers` ships native GGUF loading for Qwen2 (`models::quantized_qwen2`).
- `erl_dist_tls` uses `futures-rustls`, not `tokio-rustls`: `erl_dist`'s own I/O traits (`futures::io::{AsyncRead, AsyncWrite}`) are `futures`', not tokio's, and neither agent otherwise depends on tokio. It picks `rustls`'s `ring` crypto provider over the default-recommended `aws-lc-rs` specifically to avoid a `cmake` build-time dependency when cross-compiling for a container's OS/arch; see its own doc comment for the full reasoning.

## Getting the model

Not checked into git (`rust_agent/.gitignore` excludes `/models`) - it's ~340 MB of weights.
Download Qwen2-0.5B-Instruct, GGUF, Q4_0 quantization:

```bash
cd rust_agent/models
curl -L -o qwen2-0_5b-instruct-q4_0.gguf \
  https://huggingface.co/Qwen/Qwen2-0.5B-Instruct-GGUF/resolve/main/qwen2-0_5b-instruct-q4_0.gguf
curl -L -o tokenizer.json \
  https://huggingface.co/Qwen/Qwen2-0.5B-Instruct/resolve/main/tokenizer.json
```

## Stage A - cluster membership + echo

`echo_agent` and `llm_agent` are members of one Cargo workspace (`rust_agent/`), so built binaries land in `rust_agent/target/`, not inside each member's own directory - run `cargo build` and the binary both from `rust_agent/`.

Terminal 1:
```bash
cd rust_agent
cargo build -p echo_agent
./target/debug/echo_agent rust_echo@macbook-pro demo_cookie
```
(swap `macbook-pro` for whatever `hostname -s` prints on your machine, or whatever short name you want the node to have)

Terminal 2:
```bash
cd elixir_app
elixir --sname elixir_test --cookie demo_cookie scripts/stage_a_echo.exs
```

Expect to see `Node.list(:connected)` print the Rust node name, and two `:pong` replies.

## Stage B - local LLM streaming over the cluster

Terminal 1:
```bash
cd rust_agent
cargo build --release -p llm_agent
./target/release/llm_agent rust_llm@macbook-pro demo_cookie \
  models/qwen2-0_5b-instruct-q4_0.gguf models/tokenizer.json
```

Terminal 2 - single prompt, tokens print as they stream in:
```bash
cd elixir_app
elixir --sname elixir_llm_test --cookie demo_cookie scripts/stage_b_single_prompt.exs
```

Or two sequential prompts over the same connection (exercises the per-request KV-cache reset):
```bash
elixir --sname elixir_llm_test2 --cookie demo_cookie scripts/stage_b_two_prompts.exs
```

## Mutual TLS

Both agents can speak mutual TLS distribution instead of plain-TCP, via the shared `erl_dist_tls` crate - matching DeployEx's own default when it is the one connecting in (`DEPLOYEX_OTP_TLS_ENABLED`, on by default).

Generate a cert/key/CA set with DeployEx's own script (adjust the path to wherever the `deployex` repo is checked out):

```bash
mkdir -p /tmp/demo-certs && cd /tmp/demo-certs
elixir /path/to/deployex/devops/scripts/certificates/otp-28/tls-distribution-certs
```

That writes `deployex.crt`, `deployex.key` and `ca.crt`. Point either agent at that directory:

```bash
cd rust_agent
OTP_TLS_CERT_PATH=/tmp/demo-certs ./target/debug/echo_agent rust_echo@macbook-pro demo_cookie
```

On the Elixir side, write an `inet_tls.conf` naming the same three files for both `{server, [...]}` and `{client, [...]}` (see DeployEx's own [local-elixir guide](https://github.com/deployex/deployex/blob/main/guides/docs/local-elixir/README.md) for the exact shape), then:

```bash
ELIXIR_ERL_OPTIONS="-proto_dist inet_tls -ssl_dist_optfile /tmp/demo-certs/inet_tls.conf" \
  elixir --sname elixir_test --cookie demo_cookie scripts/stage_a_echo.exs
```

Erlang's `inet_tls_dist` frames the handshake phase (`send_name`/`recv_status`/...) with a 4-byte length prefix, unlike the 2-byte prefix `erl_dist` hardcodes for it, matching plain-TCP distribution's own handshake framing instead - `erl_dist_tls::HandshakeFraming` translates between the two; see its doc comment for the OTP source references behind this. The message channel used after the handshake already reads and writes a 4-byte prefix on both transports and needs no such translation.

## Running under DeployEx

`docker/` runs this demo as a real DeployEx-managed deployment, with mTLS on by default: `elixir_app` released as `myorchestrator`, next to `myllmagent`. `elixir_app` is a small Phoenix app, not just the Stage A/B scripts - `ChatLive` is a chat box that sends whatever is typed into it to `llm_agent` over OTP distribution (via `Cluster.Rust`, the same module an operator could drive by hand from DeployEx's own Terminal page with `iex --remsh`) and streams the reply back token by token. That's what `myorchestrator`'s own port serves under DeployEx.

It builds DeployEx's image from a checkout of the `deployex` repo - a sibling of this one by default, or point `DEPLOYEX_PATH` at it - and needs `devops/docker/bucket` in that checkout to already hold a release tarball for each application (see DeployEx's own [guides/docs/docker/README.md](https://github.com/deployex/deployex/blob/main/guides/docs/docker/README.md) for the general shape, and `devops/docker/publish-binary-app.sh` there for building `myllmagent`'s - its tarball must also bundle `models/`, which that script's own plain `bin`-only tar does not do, so build it by hand instead). Then, from `docker/`:

```bash
docker compose up
```

## Known limitations

> [!NOTE]
> `llm_agent` runs generation on a single dedicated OS thread, so requests from more than one connection queue up rather than running in parallel - each reply still reaches the right caller on the right connection (see `GenerateRequest`'s own doc comment), they just arrive one request at a time.

> [!IMPORTANT]
> Neither agent supervises or restarts itself - a crash stays down until started again by hand. DeployEx fills exactly that gap; see "Running under DeployEx" above.

> [!NOTE]
> Message shapes (`{:generate, request_id, caller_pid, prompt, max_tokens}`, `{:token, ...}`, `{:done, ...}`) are informal, not a versioned contract.
