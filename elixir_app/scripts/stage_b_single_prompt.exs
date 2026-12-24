rust_node = :"rust_llm@macbook-pro"

IO.puts("Connecting to #{rust_node}...")
connected = Node.connect(rust_node)
IO.inspect(connected, label: "Node.connect result")

Process.sleep(500)
IO.inspect(Node.list(:connected), label: "Node.list(:connected)")

request_id = make_ref()
prompt = "What is the capital of France?"
max_tokens = 60

send({:main, rust_node}, {:generate, request_id, self(), prompt, max_tokens})

IO.puts("\nPrompt: #{prompt}\n")
IO.write("Streaming response: ")

defmodule Collector do
  def loop(request_id, acc) do
    receive do
      {:token, ^request_id, text} ->
        IO.write(text)
        loop(request_id, acc <> text)

      {:done, ^request_id} ->
        acc
    after
      30_000 ->
        IO.puts("\nTIMEOUT waiting for tokens")
        acc
    end
  end
end

full_text = Collector.loop(request_id, "")
IO.puts("\n\n--- Full assembled response ---")
IO.puts(full_text)
