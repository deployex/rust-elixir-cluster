import Config

# This app only publishes its own OTP/VM metrics; DeployEx's own dashboard
# (apps/deployex_web, apps/sentinel) is what renders the Observer Web page from them. See
# guides/docs/local-elixir/README.md "Configuring your app as broadcast mode".
config :observer_web,
  mode: :broadcast

config :rust_elixir_cluster_demo, RustElixirClusterDemoWeb.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  url: [host: "localhost"],
  render_errors: [
    formats: [html: RustElixirClusterDemoWeb.ErrorHTML],
    layout: false
  ],
  pubsub_server: RustElixirClusterDemo.PubSub,
  live_view: [signing_salt: "rust-elixir-cluster-demo"]

config :esbuild,
  version: "0.25.4",
  default: [
    args: ~w(js/app.js --bundle --target=es2022 --outdir=../priv/static/assets --alias:@=.),
    cd: Path.expand("../assets", __DIR__),
    env: %{"NODE_PATH" => [Path.expand("../deps", __DIR__), Mix.Project.build_path()]}
  ],
  css: [
    args: ~w(css/app.css --bundle --outdir=../priv/static/assets),
    cd: Path.expand("../assets", __DIR__)
  ]

config :phoenix, :json_library, Jason

import_config "#{config_env()}.exs"
