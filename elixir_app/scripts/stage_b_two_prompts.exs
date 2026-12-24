rust_node = :"rust_llm@macbook-pro"
Node.connect(rust_node)
Process.sleep(300)

defmodule Collector2 do
  def loop(request_id, acc) do
    receive do
      {:token, ^request_id, text} -> loop(request_id, acc <> text)
      {:done, ^request_id} -> acc
    after
      30_000 -> acc
    end
  end
end

for prompt <- [
      "Name one planet in our solar system.",
      "What color is the sky on a clear day?"
    ] do
  request_id = make_ref()
  send({:main, rust_node}, {:generate, request_id, self(), prompt, 40})
  text = Collector2.loop(request_id, "")
  IO.puts("Q: #{prompt}")
  IO.puts("A: #{text}\n")
end
