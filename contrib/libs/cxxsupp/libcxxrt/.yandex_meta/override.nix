pkgs: attrs: with pkgs; rec {
  version = "2026-12-20";
  revision = "d0e7548cfebc49d9f5ed3419276968d529ef4ffb";

  src = fetchFromGitHub {
    owner = "libcxxrt";
    repo = "libcxxrt";
    rev = "${revision}";
    hash = "sha256-BBLCYKiGRtglJTz/u0BcbRMzQ/ezN3P2OOvYrGhIfgw=";
  };

  nativeBuildInputs = [ cmake ];
}
