{
  pkgs,
  inputs,
  lib,
  ...
}:
let
  cargoToml = fromTOML (builtins.readFile ./Cargo.toml);
  version = cargoToml.workspace.package.version;
  rustVersion = "1.100.1";

  # Use pkgs-mod's mkBuildEnv to get properly configured musl/mingw packages
  buildEnv = inputs.pkgs-mod.lib.mkBuildEnv pkgs.system;
  mingwBuildEnv = inputs.pkgs-mod.lib.mkBuildEnvMingwCross pkgs.system { };

  pkgsMusl = buildEnv.pkgsStaticMusl;
  pkgsMingw = mingwBuildEnv.pkgsMingw;

  # Cross-compilation setup for MinGW
  pkgsCross = pkgsMingw.pkgsCross.mingwW64;

  mkRustTool =
    {
      pname,
      useMusl ? false,
      useMingw ? false,
    }:
    let
      platformPkgs =
        if useMusl then
          pkgs.pkgsStatic
        else if useMingw then
          pkgsCross
        else
          pkgs;
      buildInputsPkgs =
        if useMusl then
          pkgsMusl
        else if useMingw then
          pkgsMingw
        else
          pkgs;
      targetTriple =
        if useMusl then
          "x86_64-unknown-linux-musl"
        else if useMingw then
          "x86_64-pc-windows-gnu"
        else
          null;
      rustToolchain = pkgs.rust-bin.stable.${rustVersion}.minimal.override {
        targets = lib.optional (targetTriple != null) targetTriple;
      };
      rustPlatform = platformPkgs.makeRustPlatform {
        cargo = rustToolchain;
        rustc = rustToolchain;
      };

    in
    rustPlatform.buildRustPackage {
      inherit pname version;
      src = ./.;

      cargoDeps =
        (rustPlatform.importCargoLock.override {
          fetchgit =
            args:
            if args.url == "https://github.com/georust/gdal.git" then
              # Link to Nix's GDAL, not gdal-src; omit its unused C/C++ submodule.
              # An archive also avoids platform-dependent Git checkout hashes.
              pkgs.fetchFromGitHub {
                owner = "georust";
                repo = "gdal";
                inherit (args) rev;
                hash = args.sha256;
              }
            else
              pkgs.fetchgit args;
        })
          {
            lockFile = ./Cargo.lock;
            outputHashes = {
              # gdal-sys shares this Git source and does not need a separate hash.
              "gdal-0.19.0" = "sha256-oMiHIi6v5vlVu/gpp5GVK+Y2Rzf9clCG0+OWbHJj9Dc=";
              "tiff-0.11.3" = "sha256-lwtmCvF6TgtFKLh6BqArS48OjJoiP20IzmMWzAalrNU=";
            };
          };

      nativeBuildInputs = with pkgs; [
        pkg-config
      ];

      buildInputs = with buildInputsPkgs; [
        pkg-mod-openssl
        pkg-mod-gdal
        pkg-mod-proj
      ];

      # The static stdenv's link flags also reach Cargo's GNU build scripts
      # and proc macros. Leave static CRT selection to the musl target.
      preConfigure = lib.optionalString useMusl ''
        unset NIX_CFLAGS_LINK
      '';

      # Build bundled AWS-LC on Darwin and for static cross builds after Cargo's setup hook.
      postConfigure =
        lib.optionalString
          (pname == "tiles2raster" && (platformPkgs.stdenv.hostPlatform.isDarwin || useMusl || useMingw))
          ''
            export AWS_LC_SYS_USE_SYSTEM=0
          '';

      # Override RUSTFLAGS for musl and mingw
      RUSTFLAGS =
        if useMusl then
          lib.concatStringsSep " " [
            "-Crelocation-model=static"
          ]
        else if useMingw then
          lib.concatStringsSep " " [
            "-Clink-arg=-L${pkgsCross.stdenv.cc.cc}/x86_64-w64-mingw32/lib"
            "-Clink-arg=-static"
            "-Clink-arg=-lmcfgthread"
            "-Clink-arg=-lkernel32"
            "-Clink-arg=-lntdll"
            "-Clink-arg=-ladvapi32"
          ]
        else
          "";

      cargoBuildFlags = [
        "-p"
        pname
      ]
      ++ lib.optionals (targetTriple != null) [
        "--target"
        targetTriple
      ];

      cargoTestFlags = [
        "-p"
        pname
      ]
      ++ lib.optionals (targetTriple != null) [
        "--target"
        targetTriple
      ];

      # Only install the specific binary we're building
      postInstall = ''
        # Remove any binaries that aren't the one we want
        for bin in $out/bin/*; do
          if [ "$(basename $bin)" != "${pname}" ]${lib.optionalString useMingw " && [ \"$(basename $bin)\" != \"${pname}.exe\" ]"}; then
            rm "$bin"
          fi
        done
      '';

      meta = with lib; {
        description = "Workspace tool: ${pname}";
        homepage = "https://github.com/VITO-RMA/infra-rs";
        license = licenses.mit;
      };
    };
in
{
  cachix.pull = [ "geo-overlay" ];

  enterShell = ''
    skill_dir="$DEVENV_ROOT/.agents/skills/rust-best-practices"

    ${pkgs.coreutils}/bin/mkdir -p "$DEVENV_ROOT/.agents/skills"
    ${pkgs.coreutils}/bin/rm -rf -- "$skill_dir"
    ${pkgs.coreutils}/bin/cp -rL --no-preserve=mode -- \
      "${inputs.s-stack}/skills/rust-best-practices" \
      "$skill_dir"
  '';

  overlays = [
    (inputs.pkgs-mod.lib.mkOverlay {
      static = true;
    })
    inputs.rust-overlay.overlays.default
  ];

  profiles = {
    nightly.module = {
      languages.rust = {
        channel = "nightly";
        version = "latest";
        components = [
          "rustc"
          "cargo"
          "rust-src"
          "rust-std"
          "rustfmt"
          "clippy"
          "miri"
        ];
      };
      packages = [ pkgs.stdenv.cc.cc.lib ];
      env = {
        ENVIRONMENT = "nightly";
      };
    };

    musl.module = {
      languages.rust = {
        channel = "stable";
        version = "latest";
        targets = [ "x86_64-unknown-linux-musl" ];
      };

      env = {
        ENVIRONMENT = "musl";
        CARGO_BUILD_TARGET = "x86_64-unknown-linux-musl";
        CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER = "x86_64-unknown-linux-musl-gcc";
      };

      packages = with pkgs.pkgsStatic; [
        stdenv.cc
      ];
    };

    mingw.module = {
      languages.rust = {
        channel = "stable";
        version = "latest";
        targets = [ "x86_64-pc-windows-gnu" ];
      };

      env = {
        ENVIRONMENT = "mingw";
        CARGO_BUILD_TARGET = "x86_64-pc-windows-gnu";
        CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER = "x86_64-w64-mingw32-gcc";
      };

      packages = [
        pkgsCross.stdenv.cc
        pkgsCross.windows.pthreads
      ];
    };
  };

  languages.rust = {
    enable = true;
    channel = "stable";
    version = rustVersion;
  };

  packages = with pkgs; [
    just
    # Use the wrapped ld.lld so Linux binaries get Nix runtime search paths.
    (if stdenv.hostPlatform.isLinux then llvmPackages.bintools else lld)
    cargo-nextest
    sccache
    trivy
    just
    pkg-config
    python3
    python3Packages.pyarrow
    pkg-mod-openssl
    pkg-mod-gdal
    pkg-mod-proj
    stdenv.cc.cc.lib
  ];

  env = {
    CARGO_TERM_COLOR = "always";
    RUSTC_WRAPPER = "${pkgs.sccache}/bin/sccache";
  };

  scripts.createcog.exec = ''
    cargo run -p createcog -- "$@"
  '';

  tasks."ci:checks".exec = ''
    set -e
    just build_ci
    just test_ci
    just doc
  '';

  outputs = {
    createcog = mkRustTool { pname = "createcog"; };
    tiles2raster = mkRustTool { pname = "tiles2raster"; };
    tileserver = mkRustTool { pname = "tileserver"; };

    # Static musl binaries
    createcog-musl = mkRustTool {
      pname = "createcog";
      useMusl = true;
    };
    tiles2raster-musl = mkRustTool {
      pname = "tiles2raster";
      useMusl = true;
    };
    tileserver-musl = mkRustTool {
      pname = "tileserver";
      useMusl = true;
    };
  }
  // lib.optionalAttrs (pkgs.system == "x86_64-linux") {
    # MinGW binaries for Windows
    createcog-mingw = mkRustTool {
      pname = "createcog";
      useMingw = true;
    };
    tiles2raster-mingw = mkRustTool {
      pname = "tiles2raster";
      useMingw = true;
    };
    tileserver-mingw = mkRustTool {
      pname = "tileserver";
      useMingw = true;
    };
  };

}
