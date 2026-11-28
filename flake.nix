{
  description = "QQMusicApi-rs & qqm (hardened personal fork for NixOS)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = forAllSystems (pkgs:
        let
          qqmusic-tui = pkgs.rustPlatform.buildRustPackage {
            pname = "qqmusic-tui";
            version = "0.0.5";
            src = ./.;
            cargoLock.lockFile = ./Cargo.lock;

            buildAndTestSubdir = "crates/qqmusic-tui";
            buildNoDefaultFeatures = true;
            buildFeatures = [ "media-controls" ];

            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.alsa-lib ];

            meta = with pkgs.lib; {
              description = "go-musicfox style terminal QQ Music player (qqm)";
              homepage = "https://github.com/xeronsh/QQMusicApi-rs";
              license = licenses.gpl3Only;
              platforms = platforms.linux;
              mainProgram = "qqm";
            };
          };
        in
        {
          inherit qqmusic-tui;
          default = qqmusic-tui;
        }
      );

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [
            rustc
            cargo
            rustfmt
            clippy
            pkg-config
            alsa-lib
          ];
        };
      });
    };
}
