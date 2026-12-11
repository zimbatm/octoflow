{ pkgs, inputs }:
pkgs.mkShell {
  packages = [
    pkgs.cargo
    pkgs.rustc
    pkgs.clippy
    pkgs.rustfmt
    pkgs.rust-analyzer
    pkgs.pkg-config
    pkgs.nixfmt

    # to run the units by hand: Procfile
    pkgs.hivemind
    pkgs.rustfs
    pkgs.openssl
    pkgs.curl
    pkgs.jq
    pkgs.duckdb
    # a public address for a local receiver
    pkgs.cloudflared
  ];

  # aws-lc-sys and zstd-sys link the system libraries
  buildInputs = [
    pkgs.aws-lc
    pkgs.zstd
  ];

  shellHook = ''
    # .env has the settings of the local units; see .env.example
    if [ -f .env ]; then
      set -a
      . ./.env
      set +a
    fi
  '';
}
