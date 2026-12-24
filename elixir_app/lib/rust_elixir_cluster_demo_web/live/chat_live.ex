defmodule RustElixirClusterDemoWeb.ChatLive do
  @moduledoc """
  A chat box: what is typed here is routed, over OTP distribution, to the Rust LLM agent
  (`Cluster.Rust`), which streams its reply back token by token.
  """

  use RustElixirClusterDemoWeb, :live_view

  @reply_timeout_ms 30_000

  @impl true
  def mount(_params, _session, socket) do
    {:ok, assign(socket, messages: [], draft: "", pending_ref: nil)}
  end

  @impl true
  def handle_event("update_draft", %{"message" => draft}, socket) do
    {:noreply, assign(socket, draft: draft)}
  end

  def handle_event("send", %{"message" => message}, socket) do
    message = String.trim(message)

    if message == "" or socket.assigns.pending_ref do
      {:noreply, socket}
    else
      # Longer than this risks the known issue where a long generation blocks the Rust
      # agent's own OTP distribution tick handling for long enough that DeployEx's node
      # drops the connection as unresponsive mid-reply - see
      # guides/docs/local-rust/README.md's "Joining OTP distribution" section.
      {ref, _node} = Cluster.Rust.send_request(message, max_tokens: 80)
      Process.send_after(self(), {:llm_timeout, ref}, @reply_timeout_ms)

      messages =
        socket.assigns.messages ++
          [%{role: :user, text: message}, %{role: :assistant, text: ""}]

      {:noreply, assign(socket, messages: messages, draft: "", pending_ref: ref)}
    end
  end

  @impl true
  def handle_info({:token, ref, text}, %{assigns: %{pending_ref: ref}} = socket) do
    {:noreply, assign(socket, messages: append_to_last(socket.assigns.messages, text))}
  end

  def handle_info({:done, ref}, %{assigns: %{pending_ref: ref}} = socket) do
    {:noreply, assign(socket, pending_ref: nil)}
  end

  def handle_info({:llm_timeout, ref}, %{assigns: %{pending_ref: ref}} = socket) do
    text = "[no reply from the Rust node]"

    {:noreply,
     assign(socket, messages: append_to_last(socket.assigns.messages, text), pending_ref: nil)}
  end

  # A token, done or timeout for a request that is no longer the pending one - a stray late
  # reply after a new message was already sent, or after this one already timed out.
  def handle_info({tag, _ref}, socket) when tag in [:done, :llm_timeout], do: {:noreply, socket}
  def handle_info({:token, _ref, _text}, socket), do: {:noreply, socket}

  defp append_to_last(messages, text) do
    List.update_at(messages, -1, &Map.update!(&1, :text, fn t -> t <> text end))
  end

  @impl true
  def render(assigns) do
    ~H"""
    <main class="chat">
      <header class="chat-header">
        <h1>myorchestrator</h1>
        <p>Talking to the Rust LLM agent over OTP distribution</p>
      </header>
      <div class="chat-log" id="chat-log">
        <p :if={@messages == []} class="chat-empty">Say something below to start.</p>
        <div :for={msg <- @messages} class={"chat-bubble chat-bubble--#{msg.role}"}>
          <span class="chat-bubble-role">{if msg.role == :user, do: "You", else: "myllmagent"}</span>
          <p class="chat-bubble-text">
            {msg.text}<span
              :if={msg.role == :assistant and msg.text == "" and @pending_ref}
              class="chat-cursor"
            ></span>
          </p>
        </div>
      </div>
      <form class="chat-form" phx-submit="send" phx-change="update_draft">
        <textarea
          name="message"
          placeholder="Ask the Rust agent something..."
          disabled={@pending_ref != nil}
        >{@draft}</textarea>
        <button type="submit" disabled={@pending_ref != nil or String.trim(@draft) == ""}>
          {if @pending_ref, do: "Thinking...", else: "Send"}
        </button>
      </form>
    </main>
    """
  end
end
