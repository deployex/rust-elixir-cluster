rust_node = :"rust_echo@macbook-pro"

IO.puts("Connecting to #{rust_node}...")
connected = Node.connect(rust_node)
IO.inspect(connected, label: "Node.connect result")

Process.sleep(500)

IO.inspect(Node.list(:connected), label: "Node.list(:connected)")

send({:main, rust_node}, {:ping, self(), "hello"})

receive do
  {:pong, payload} ->
    IO.inspect(payload, label: "Got :pong reply with payload")
after
  5000 ->
    IO.puts("TIMEOUT: no reply received")
end

send({:main, rust_node}, {:ping, self(), "second message works too"})

receive do
  {:pong, payload} ->
    IO.inspect(payload, label: "Got second :pong reply with payload")
after
  5000 ->
    IO.puts("TIMEOUT: no reply received")
end
