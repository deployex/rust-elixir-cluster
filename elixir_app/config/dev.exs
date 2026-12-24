import Config

# Only for `iex -S mix` against this app on its own, outside DeployEx - the release always
# gets its own port and secret from config/runtime.exs instead.
config :rust_elixir_cluster_demo, RustElixirClusterDemoWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4500],
  check_origin: false,
  secret_key_base: String.duplicate("a", 64),
  debug_errors: true

config :logger, :default_formatter, format: "[$level] $message\n"
