pkgs: attrs: with pkgs; with attrs; rec {
  version = "3.13.18";

  src = fetchFromGitHub {
    owner = "python";
    repo = "cpython";
    rev = "v${version}";
    hash = "sha256-9QLZXycCGcRkY+qf+bC9QapZfNo97NMi4yDxbenu48s=";
  };

  patches = [];
  postPatch = "";
}
