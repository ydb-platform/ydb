pkgs: attrs: with pkgs; with attrs; rec {
  pname = "pillow";
  version = "13.0.0";

  src = fetchPypi {
    inherit pname version;
    hash = "sha256-zc0bolgXj3NW10FwyagbpOq2pdVXSLxAKloqb+a+NRA=";
  };

  patches = [];

  # Keep the existing set of codecs and use Arcadia's zlib.
  buildInputs = [ freetype lcms2 libimagequant libjpeg libtiff libwebp openjpeg zlib ];
  pypaBuildFlags = [
    "--config-setting=platform-guessing=disable"
    "--config-setting=avif=disable"
    "--config-setting=raqm=disable"
    "--config-setting=xcb=disable"
  ];
}
