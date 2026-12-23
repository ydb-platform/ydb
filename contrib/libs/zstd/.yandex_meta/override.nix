pkgs: attrs: with pkgs; with attrs; rec {
  version = "1.6.0";

  src = fetchFromGitHub {
    owner = "facebook";
    repo = "zstd";
    rev = "v${version}";
    hash = "sha256-bzIcrgp7uYeJ+LEv6Nb9Nd41jGfJvUvDZ0nxQBu5Tvo=";
  };

  patches= [];

  cmakeFlags = [
    "-DZSTD_BUILD_SHARED=ON"
    "-DZSTD_BUILD_STATIC=OFF"
    "-DZSTD_BUILD_TESTS=OFF"
    "-DZSTD_LEGACY_LEVEL:INT=1"
    "-DZSTD_LEGACY_SUPPORT=ON"
    "-DZSTD_PROGRAMS_LINK_SHARED=ON"
  ];
}
