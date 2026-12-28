import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import yatest.common


class KqpRunTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="kqprun-", dir=yatest.common.output_path())
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.config = self.root / "configuration" / "app_config.conf"
        self.config.parent.mkdir()
        self.config.write_text("LogConfig { DefaultLevel: 4 }\n")
        self.binary = yatest.common.binary_path("ydb/tests/tools/kqprun/kqprun")

    def command(self, *args):
        return [self.binary, "--log-file", str(self.root / "server.log"), *map(str, args)]

    def invoke(self, *args, success=True, env=None):
        result = subprocess.run(
            self.command(*args),
            cwd=self.root,
            env={**os.environ, **(env or {})},
            capture_output=True,
            text=True,
            timeout=90,
        )
        output = result.stdout + result.stderr
        if success:
            self.assertEqual(result.returncode, 0, output[-6000:])
        else:
            self.assertGreater(result.returncode, 0, output[-6000:])
        return output
