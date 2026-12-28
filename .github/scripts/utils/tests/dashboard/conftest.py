import sys
from pathlib import Path

dashboard = Path(__file__).resolve().parents[2] / "dashboard"
sys.path[:0] = [str(dashboard / "test_metrics"), str(dashboard)]
