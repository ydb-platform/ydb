pkgs: attrs: with pkgs; with attrs; rec {
  version = "1.4";

  src = fetchFromGitHub {
    owner = "madler";
    repo = "zlib";
    rev = "v${version}";
    hash = "sha256-o76Z0bX0K9gEm83ANQaEmlac6WfeBg4hLRzfJESU5sg=";
  };
}
