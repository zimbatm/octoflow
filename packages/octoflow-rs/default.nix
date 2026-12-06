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
  meta.mainProgram = "octoflow-rs";
}
