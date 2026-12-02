{
  description = "Forgejo Actions cache server";
  inputs.nixpkgs.url = "github:nixos/nixpkgs?ref=nixos-unstable";
  outputs =
    { self, ... }@inputs:
    let
      goVersion = 26; # Change this to update the whole stack
      supportedSystems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forEachSupportedSystem =
        f:
        inputs.nixpkgs.lib.genAttrs supportedSystems (
          system:
          f {
            inherit system;
            pkgs = import inputs.nixpkgs {
              inherit system;
              overlays = [ inputs.self.overlays.default ];
            };
          }
        );
    in
    {
      overlays.default = final: _: {
        go = final."go_1_${toString goVersion}";
      };

      packages = forEachSupportedSystem (
        { pkgs, ... }:
        {
          default = pkgs.buildGoModule {
            pname = "acs";
            version = "0.1.0";
            src = self;
            vendorHash = "sha256-yb9ons1/UroR33G4qvWTaBUS2LsYcdHWsEhAZHJQ2Kw=";
            postInstall = ''
              ln -s acs "$out/bin/acsctl"
            '';
            meta.mainProgram = "acs";
          };
        }
      );

      devShells = forEachSupportedSystem (
        { pkgs, ... }:
        {
          default = pkgs.mkShell {
            CGO_ENABLED = "1";
            packages = with pkgs; [
              go
              gopls
              gotools
              golangci-lint
              bash
              zsh

              nixfmt
              prek
              actionlint
            ];
          };
        }
      );
    };
}
