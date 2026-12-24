#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
here=$PWD
root=$(git rev-parse --show-toplevel)
mkdir -p bin
(cd "$root" && ./ya make --build relwithdebinfo ydb/tests/tools/discovery_long_polling/cpp)
install -s cpp/lp-cpp bin/lp-cpp
(cd go && go build -mod=readonly -o ../bin/lp-go .)
(cd java && mvn -B -q package dependency:copy-dependencies)
dotnet publish dotnet -c Release -o "$here/bin/net"

if command -v uv >/dev/null; then
    uv venv --allow-existing --python 3.12 .venv
    uv pip install --python .venv/bin/python -r requirements.txt
else
    python3.12 -m venv .venv
    .venv/bin/python -m pip install -r requirements.txt
fi
.venv/bin/python - <<'PY'
import json
from pathlib import Path
import subprocess
from xml.etree import ElementTree

import ydb

java = ElementTree.parse("java/pom.xml").findtext(".//{*}dependency/{*}version")
dotnet = ElementTree.parse("dotnet/Probe.csproj").find(".//PackageReference").get("Version")
go = subprocess.check_output(["go", "list", "-m", "-f", "{{.Version}}", "github.com/ydb-platform/ydb-go-sdk/v3"],
                             cwd="go", text=True).strip()
cpp = subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], text=True).strip()
versions = dict(cpp=cpp, go=go, java=java, dotnet=dotnet, python=ydb.__version__, aio=ydb.__version__)
Path("bin/versions.json").write_text(json.dumps(versions) + "\n")
PY
