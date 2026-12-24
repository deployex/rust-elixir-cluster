defmodule RustElixirClusterDemoWeb.Router do
  use RustElixirClusterDemoWeb, :router

  pipeline :browser do
    plug :accepts, ["html"]
    plug :fetch_session
    plug :protect_from_forgery
    plug :put_root_layout, html: {RustElixirClusterDemoWeb.Layouts, :root}
  end

  scope "/", RustElixirClusterDemoWeb do
    pipe_through :browser

    live "/", ChatLive
  end
end
