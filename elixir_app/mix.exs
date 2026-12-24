defmodule RustElixirClusterDemo.MixProject do
  use Mix.Project

  def project do
    [
      app: :rust_elixir_cluster_demo,
      version: "0.1.0",
      elixir: "~> 1.19",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      # DeployEx execs "bin/<app name from deployex.yaml>" - naming the release
      # "myorchestrator" here, decoupled from the :app above, is what makes that path exist.
      # Jellyfish.generate/1 writes the appup DeployEx needs for a hot upgrade into this
      # version - see guides/docs/local-elixir/README.md "Configuring your app to allow Hot
      # upgrades".
      releases: [
        myorchestrator: [
          steps: [:assemble, &Jellyfish.generate/1, :tar],
          include_executables_for: [:unix]
        ]
      ],
      aliases: aliases()
    ]
  end

  defp deps do
    [
      {:jellyfish, "~> 1.1"},
      {:observer_web, "~> 1.4"},
      {:jason, "~> 1.4"},
      {:phoenix, "~> 1.8.0"},
      {:phoenix_html, "~> 4.1"},
      {:phoenix_live_view, "~> 1.2"},
      {:bandit, "~> 1.5"},
      {:esbuild, "~> 0.10", runtime: Mix.env() == :dev}
    ]
  end

  def application do
    # :runtime_tools is what DeployEx's Observer Web page needs to trace this node - see
    # guides/docs/local-elixir/README.md "Configuring your app to allow Hot upgrades".
    [
      mod: {RustElixirClusterDemo.Application, []},
      extra_applications: [:logger, :runtime_tools]
    ]
  end

  defp aliases do
    [
      "assets.setup": ["esbuild.install --if-missing"],
      "assets.build": ["esbuild default", "esbuild css"],
      "assets.deploy": ["esbuild default --minify", "esbuild css --minify", "phx.digest"]
    ]
  end
end
