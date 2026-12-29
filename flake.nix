{
  description = "parqscope — Visualize what SQL and dataframe queries actually download from Parquet over HTTP";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
      in {
        packages.default = pkgs.rustPlatform.buildRustPackage {
          pname = "parqscope";
          version = "0.2.1";
          src = self;
          cargoLock.lockFile = ./Cargo.lock;
          meta = with pkgs.lib; {
            description = "Visualize, compare, and CI-gate Parquet HTTP downloads";
            homepage = "https://dfbustosus.github.io/parqscope/";
            license = licenses.asl20;
            mainProgram = "parqscope";
          };
        };
      });
}
