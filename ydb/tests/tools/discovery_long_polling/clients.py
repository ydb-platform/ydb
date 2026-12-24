import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parent


COMMANDS = {
    "cpp": ["bin/lp-cpp"],
    "go": ["bin/lp-go"],
    "java": ["java", "-cp", "java/target/classes:java/target/dependency/*", "Probe"],
    "dotnet": ["dotnet", "bin/net/Probe.dll"],
    "python": [sys.executable, "python_probe.py", "sync"],
    "aio": [sys.executable, "python_probe.py", "aio"],
}


def environment(address, database, ca, token):
    return dict(os.environ, LP_ADDR=address, LP_DB=database, LP_CA=str(ca), YDB_TOKEN=token,
                DOTNET_CLI_TELEMETRY_OPTOUT="1")
