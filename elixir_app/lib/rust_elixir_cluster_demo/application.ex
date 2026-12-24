defmodule RustElixirClusterDemo.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Phoenix.PubSub, name: RustElixirClusterDemo.PubSub},
      RustElixirClusterDemoWeb.Endpoint
    ]

    Supervisor.start_link(children,
      strategy: :one_for_one,
      name: RustElixirClusterDemo.Supervisor
    )
  end

  @impl true
  def config_change(changed, _new, removed) do
    RustElixirClusterDemoWeb.Endpoint.config_change(changed, removed)
    :ok
  end
end
