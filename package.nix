# the default package of the flake: the one binary
{ pkgs, ... }@args: import ./packages/octoflow-rs/default.nix args
