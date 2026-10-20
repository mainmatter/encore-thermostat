{
  description = "Hearth dev shell with docker-compose for use with Podman";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};

        # Shared by the apps: make sure Podman's Docker-compatible API is up
        # so docker-compose can talk to it.
        ensurePodman = ''
          if [ ! -f compose.yaml ]; then
            echo "Run this from the repository root (compose.yaml not found)" >&2
            exit 1
          fi

          runtime_dir="''${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
          socket="$runtime_dir/podman/podman.sock"
          export DOCKER_HOST="unix://$socket"

          if ! curl -fsS --unix-socket "$socket" http://d/_ping >/dev/null 2>&1; then
            echo "Starting podman API service on $socket"
            mkdir -p "$runtime_dir/podman"
            rm -f "$socket"
            setsid podman system service --time=0 "unix://$socket" >/dev/null 2>&1 &
            for _ in $(seq 1 50); do
              curl -fsS --unix-socket "$socket" http://d/_ping >/dev/null 2>&1 && break
              sleep 0.2
            done
            if ! curl -fsS --unix-socket "$socket" http://d/_ping >/dev/null 2>&1; then
              echo "podman API service did not become ready on $socket" >&2
              exit 1
            fi
          fi
        '';

        runtimeInputs = with pkgs; [ docker-compose podman python3 curl coreutils util-linux ];

        up = pkgs.writeShellApplication {
          name = "hearth-up";
          inherit runtimeInputs;
          # Images are only built when missing; pass --build to force a rebuild:
          #   nix run . -- --build
          text = ''
            ${ensurePodman}
            python3 scripts/setup.py
            docker-compose --profile observability up --wait "$@"
            python3 scripts/demo.py
          '';
        };

        down = pkgs.writeShellApplication {
          name = "hearth-down";
          inherit runtimeInputs;
          text = ''
            ${ensurePodman}
            docker-compose --profile observability down "$@"
          '';
        };
      in
      {
        apps = {
          default = { type = "app"; program = "${up}/bin/hearth-up"; };
          up = { type = "app"; program = "${up}/bin/hearth-up"; };
          down = { type = "app"; program = "${down}/bin/hearth-down"; };
        };

        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            docker-compose
            podman
            python3
            cargo
            rustc
            clippy
            rustfmt
            rust-analyzer
            pkg-config
          ];

          RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";

          # Point docker-compose at Podman's Docker-compatible socket.
          shellHook = ''
            export DOCKER_HOST="unix://''${XDG_RUNTIME_DIR:-/run/user/$(id -u)}/podman/podman.sock"
          '';
        };
      });
}
