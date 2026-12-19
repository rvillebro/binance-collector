{
  description = "A very basic flake";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";

  outputs =
    { self, nixpkgs }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
    in
    {
      devShells = forAllSystems (
        system:
        let
          pkgs = import nixpkgs { inherit system; };
        in
        {
          default = pkgs.mkShell {
            buildInputs = with pkgs; [
              pre-commit
              python3
              uv
              go
              golangci-lint
            ];
            LD_LIBRARY_PATH = "${pkgs.stdenv.cc.cc.lib}/lib";
            # Prevent the shell's python packages (e.g. pytest) from leaking
            # into uv-managed venvs via PYTHONPATH and shadowing pinned versions.
            # A shellHook is required because python setup hooks re-export
            # PYTHONPATH after `env.*` values are applied.
            shellHook = ''
              export PYTHONPATH=""
            '';
          };
        }
      );
    };
}
