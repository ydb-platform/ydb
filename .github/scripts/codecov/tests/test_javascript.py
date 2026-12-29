import subprocess
import unittest
from pathlib import Path


class JavaScriptTest(unittest.TestCase):
    def test_node(self):
        scripts = sorted(Path(__file__).resolve().parent.glob("test_*.js"))
        self.assertTrue(scripts)
        subprocess.run(["node", "--test", *scripts], check=True)
