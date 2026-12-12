from pathlib import Path
import os
import runpy
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import graph_compare
profiles_path = Path(__file__).resolve().parents[3] / 'ydb/ci/build_profiles/build_profiles.py'
resolve_build = runpy.run_path(str(profiles_path))['resolve_build']


class GraphCompareTest(unittest.TestCase):
    def test_graph_command_preserves_user_overrides(self):
        with patch.object(
            graph_compare, 'resolve_graph_profile', return_value=(Path('/nonexistent-build-profiles.py'), resolve_build)
        ), patch.object(graph_compare, 'exec') as execute:
            graph_compare.main('./ya make --build=debug', 'graph.json', 'context.json', 'base', 'head', 'release')
        for call in (execute.call_args_list[1], execute.call_args_list[3]):
            args = call.args[0]
            self.assertLess(args.index('--build=release'), args.index('--build=debug'))

    def test_graph_uses_profile_from_each_checkout(self):
        with tempfile.TemporaryDirectory() as workdir:
            profile_path = Path(workdir) / 'build_profiles.py'

            def execute_command(command):
                if command[:2] == ['git', 'checkout']:
                    revision = command[2]
                    profile_path.write_text(f"def get_profile(name): return ('-DREVISION={revision}',)")

            with patch.object(
                graph_compare, 'resolve_graph_profile', return_value=(profile_path, resolve_build)
            ), patch.object(graph_compare, 'exec', side_effect=execute_command) as execute:
                graph_compare.main('./ya make', 'graph.json', 'context.json', 'base', 'head', 'release')

            self.assertIn('-DREVISION=base', execute.call_args_list[1].args[0])
            self.assertIn('-DREVISION=head', execute.call_args_list[3].args[0])


    def test_loads_snapshot_by_exact_path(self):
        with tempfile.TemporaryDirectory() as workdir:
            snapshot = Path(workdir) / 'ci_profiles_snapshot.py'
            snapshot.write_text(
                "PROFILE_PATH = 'checkout_profiles.py'\n"
                "def resolve_build(*args, **kwargs): return {'args': ['--build=debug']}\n"
            )
            with patch.dict(os.environ, {'BUILD_PROFILES_SNAPSHOT': str(snapshot)}):
                profile_path, resolve_snapshot = graph_compare.resolve_graph_profile()

            self.assertEqual(profile_path, 'checkout_profiles.py')
            self.assertEqual(resolve_snapshot('ci-tests')['args'], ['--build=debug'])
