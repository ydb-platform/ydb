import unittest
from types import SimpleNamespace
from unittest.mock import patch

from ydb.apps.bridge_skipper.acceptance.lib import harness


class TestWait(unittest.IsolatedAsyncioTestCase):
    async def test_rejects_result_after_deadline(self):
        now = 0.0

        async def predicate():
            nonlocal now
            now = 2.0
            return "ready"

        with patch.object(harness, "time", SimpleNamespace(monotonic=lambda: now)):
            with self.assertRaisesRegex(AssertionError, "timed out waiting for readiness"):
                await harness.wait(predicate, "readiness", timeout=1.0)

    async def test_returns_result_before_deadline(self):
        async def predicate():
            return "ready"

        self.assertEqual(await harness.wait(predicate, "readiness"), "ready")
