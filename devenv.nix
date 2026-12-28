{ pkgs, config, inputs, ... }:

{
  packages = with pkgs; [
    git
    uv
    ruff
    trivy
    apacheKafka
    postgresql
    prometheus
    prometheus.cli # promtool
    prometheus-alertmanager
    prometheus-pushgateway
  ]
  # Grafana 12 still bundles the Prometheus datasource
  ++ [ (import inputs.nixpkgs-stable { system = pkgs.stdenv.system; }).grafana ];

  languages.python = {
    enable = true;
    package = pkgs.python312;
    venv.enable = true;
    uv.enable = true;
  };

  # keep the uv cache inside the project state folder
  env.UV_CACHE_DIR = "${config.devenv.state}/uv-cache";

  # the only place Python packages are downloaded: devenv shell labsense-sync
  scripts.labsense-sync.exec = ''
    cd "$DEVENV_ROOT" && uv sync
  '';
}
