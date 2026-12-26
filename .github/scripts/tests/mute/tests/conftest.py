import sys
from pathlib import Path

mute = Path(__file__).resolve().parents[1]
scripts = mute.parents[1]
sys.path[:0] = [str(scripts / "analytics"), str(scripts), str(mute.parent), str(mute)]
