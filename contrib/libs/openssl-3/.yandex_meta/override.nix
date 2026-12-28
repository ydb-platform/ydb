pkgs: attrs: with pkgs; rec {
  version = "3.5.8";

  src = fetchFromGitHub {
    owner = "openssl";
    repo = "openssl";
    rev = "openssl-${version}";
    hash = "sha256-+nGZI7TmmVJWRspbXQqpbDZFS/EkOFYXilQ6YCXqJ9s=";
  };

  buildInputs = [
    zlib
  ];

  configureFlags = [
    # Shared libraries outputs are in conflict with static ones,
    # keep only the latter.
    "no-shared"
    "no-ct"
    "enable-ktls"
    "disable-tests"
    "zlib"

    "--openssldir=etc/ssl"

    # Lower security level to support legacy cipher suites.
    "-DOPENSSL_TLS_SECURITY_LEVEL=0"

    # Enable some legacy algorithms to reduce override.nix migration footprint.
    "enable-ec_nistp_64_gcc_128"
    "enable-legacy"
    "no-module"
  ];
}
