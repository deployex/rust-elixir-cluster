defmodule RustElixirClusterDemoWeb.Endpoint do
  use Phoenix.Endpoint, otp_app: :rust_elixir_cluster_demo

  @session_options [
    store: :cookie,
    key: "_rust_elixir_cluster_demo_key",
    signing_salt: "f3K2r9zQ",
    same_site: "Lax"
  ]

  socket "/live", Phoenix.LiveView.Socket, websocket: [connect_info: [session: @session_options]]

  plug Plug.Static,
    at: "/",
    from: :rust_elixir_cluster_demo,
    gzip: false,
    only: RustElixirClusterDemoWeb.static_paths()

  plug Plug.RequestId
  plug Plug.Telemetry, event_prefix: [:phoenix, :endpoint]

  plug Plug.Parsers,
    parsers: [:urlencoded, :multipart, :json],
    pass: ["*/*"],
    json_decoder: Phoenix.json_library()

  plug Plug.MethodOverride
  plug Plug.Head
  plug Plug.Session, @session_options
  plug RustElixirClusterDemoWeb.Router
end
