{
  description = "octoflow: the events of GitHub webhooks as SSE streams, Atom feeds and Parquet files";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs?ref=nixos-unstable";
    blueprint.url = "github:numtide/blueprint";
    blueprint.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs =
    inputs:
    let
      # checks are built by nixbot.numtide.com, which has x86_64-linux
      # builders; the VM test needs Linux anyway
      blueprintOutputs = inputs.blueprint {
        inherit inputs;
        systems = [ "x86_64-linux" ];
      };
    in
    # nix-eval-jobs calls a flake that has __functor, and blueprint adds one
    # that needs a lib/ this repository does not have
    removeAttrs blueprintOutputs [ "__functor" ]
    // {
      devShells = inputs.nixpkgs.lib.genAttrs [ "x86_64-linux" "aarch64-linux" "aarch64-darwin" ] (
        system:
        let
          pkgs = inputs.nixpkgs.legacyPackages.${system};
        in
        {
          default = import ./devshell.nix { inherit pkgs inputs; };
        }
      );
    };
}
