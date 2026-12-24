import Config

if config_env() == :prod do
  port = String.to_integer(System.get_env("PORT") || "4500")
  secret_key_base = System.get_env("SECRET_KEY_BASE") || raise "SECRET_KEY_BASE is not set"

  config :rust_elixir_cluster_demo, RustElixirClusterDemoWeb.Endpoint,
    # This release only ever runs as this one web server, never as a one-off task, so there
    # is no other case to gate on: always start it.
    server: true,
    secret_key_base: secret_key_base,
    check_origin: false,
    http: [ip: {0, 0, 0, 0}, port: port]
end
