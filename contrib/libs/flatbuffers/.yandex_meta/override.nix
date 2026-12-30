pkgs: attrs: with pkgs; with attrs; rec {
  pname = "flatbuffers";
  version = "24.12.23";

  src = fetchFromGitHub {
    owner = "google";
    repo = "flatbuffers";
    rev = "v${version}";
    hash = "sha256-6L6Eb+2xGXEqLYITWsNNPW4FTvfPFSmChK4hLusk5gU=";
  };

  cmakeFlags = [
    "-DFLATBUFFERS_BUILD_FLATHASH=OFF"
    "-DFLATBUFFERS_BUILD_TESTS=OFF"
  ];

  patches = [];
}
