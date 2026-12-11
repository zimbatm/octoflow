{ pkgs, ... }:
pkgs.rustPlatform.buildRustPackage {
  pname = "octoflow-rs";
  version = "0.1.0";
  src = pkgs.lib.fileset.toSource {
    root = ../../rs;
    fileset = pkgs.lib.fileset.unions [
      ../../rs/Cargo.toml
      ../../rs/Cargo.lock
      ../../rs/src
    ];
  };
  cargoLock.lockFile = ../../rs/Cargo.lock;
  # a newer nixpkgs makes aws-lc-sys and zstd-sys link the system
  # libraries: its cargo setup hook sets their variables. An older one
  # builds the copies in the crates and does not look at these.
  nativeBuildInputs = [ pkgs.pkg-config ];
  buildInputs = [
    pkgs.aws-lc
    pkgs.zstd
  ];
  meta = {
    mainProgram = "octoflow-rs";
    license = pkgs.lib.licenses.mit;
  };
}
