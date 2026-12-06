from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import graph_compare


class GraphCompareTest(unittest.TestCase):
    def test_graph_command_preserves_user_overrides(self):
        with patch.object(graph_compare, 'PROFILE_PATH', Path('/nonexistent-build-profiles.py')), patch.object(
            graph_compare, 'exec'
        ) as execute:
            graph_compare.main('./ya make -DHARDENING=no', 'graph.json', 'context.json', 'base', 'head', 'release')
        for call in (execute.call_args_list[1], execute.call_args_list[3]):
            args = call.args[0]
            self.assertLess(args.index('-DHARDENING=yes'), args.index('-DHARDENING=no'))
