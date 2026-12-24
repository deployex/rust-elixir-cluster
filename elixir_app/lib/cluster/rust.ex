defmodule Cluster.Rust do
  @moduledoc """
  A helper for driving the Rust LLM agent from an IEx session attached to this app -
  DeployEx's own Terminal page, or `iex --remsh`. Both this app and the Rust one join the
  same cluster because DeployEx exports the same `RELEASE_COOKIE` to each (automatically
  for this Elixir app, and for the Rust one because its `deployex.yaml` entry sets
  `non_beam_distribution_env: true` - see `Foundation.Language.Rust`).

  ## Usage

      iex> Cluster.Rust.ask("What's a fun fact about Rust?")
  """

  # DeployEx names each instance "myllmagent-<random>", a different suffix every full
  # deployment (replicas: 1 with no fixed sname) - there is no stable literal name to
  # dial, so the actual registered name is looked up at the local EPMD instead, see
  # node_name/1.
  @sname_prefix "myllmagent"

  @spec ask(String.t(), keyword()) :: String.t()
  def ask(prompt, opts \\ []) do
    {request_id, _node} = send_request(prompt, opts)
    collect(request_id, "")
  end

  @doc """
  Sends the prompt and returns right away with the request's reference and the node it went
  to, instead of blocking for the reply - for a caller, such as a LiveView process, that wants
  to receive the `{:token, ref, text}` / `{:done, ref}` messages itself (in `handle_info/2`)
  rather than collect them inline.
  """
  @spec send_request(String.t(), keyword()) :: {reference(), node()}
  def send_request(prompt, opts \\ []) do
    node = node_name(opts[:sname])

    unless node in Node.list(:connected) do
      Node.connect(node)
    end

    request_id = make_ref()
    max_tokens = Keyword.get(opts, :max_tokens, 80)
    send({:main, node}, {:generate, request_id, self(), prompt, max_tokens})

    {request_id, node}
  end

  defp collect(request_id, acc) do
    receive do
      {:token, ^request_id, text} ->
        IO.write(text)
        collect(request_id, acc <> text)

      {:done, ^request_id} ->
        IO.puts("")
        acc
    after
      30_000 -> acc <> " [timeout: no reply from the Rust node]"
    end
  end

  defp node_name(nil) do
    {:ok, host} = :inet.gethostname()

    {:ok, names} = :net_adm.names()

    sname =
      names
      |> Enum.map(fn {name, _port} -> List.to_string(name) end)
      |> Enum.find(&String.starts_with?(&1, @sname_prefix))

    sname || raise "no #{@sname_prefix}-* node registered with the local EPMD"

    :"#{sname}@#{host}"
  end

  defp node_name(sname) do
    {:ok, host} = :inet.gethostname()
    :"#{sname}@#{host}"
  end
end
