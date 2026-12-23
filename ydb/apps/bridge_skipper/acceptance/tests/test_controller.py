"""Process cleanup in the Skipper acceptance harness."""
import io
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call

from ydb.apps.bridge_skipper.acceptance.lib.harness import Controller


class ControllerStopTest(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_timeout_closes_output_after_killing_controller(self):
        process = Mock(spec=subprocess.Popen)
        process.poll.return_value = None
        process.wait.side_effect = [subprocess.TimeoutExpired("skipper", 0.1), -9]
        with io.BytesIO() as output:
            controller = SimpleNamespace(process=process, output=output)
            with self.assertRaisesRegex(AssertionError, "skipper failed to stop"):
                await Controller.stop(controller, timeout=0.1)
            self.assertTrue(output.closed)
            self.assertIsNone(controller.output)
        self.assertEqual(process.mock_calls, [call.poll(), call.terminate(), call.wait(timeout=0.1),
                                              call.kill(), call.wait(timeout=5)])
