{
  description = "Hearth Rust development tools; install encore-alpha separately";
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };
  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
        up = pkgs.writeShellApplication {
          name = "hearth-up";
          runtimeInputs = with pkgs; [ python3 cargo rustc pkg-config ];
          text = ''
            command -v encore-alpha >/dev/null || { echo "Install Encore alpha with Rust support first." >&2; exit 1; }
            python3 scripts/setup.py
            exec encore-alpha run "$@"
          '';
        };
        down = pkgs.writeShellApplication {
          name = "hearth-down";
          text = ''exec encore-alpha stop "$@"'';
        };
      in {
        apps = {
          default = { type = "app"; program = "${up}/bin/hearth-up"; };
          up = { type = "app"; program = "${up}/bin/hearth-up"; };
          down = { type = "app"; program = "${down}/bin/hearth-down"; };
        };
        devShells.default = pkgs.mkShell {
          packages = with pkgs; [ python3 cargo rustc clippy rustfmt rust-analyzer pkg-config ];
          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
        };
      });
}
