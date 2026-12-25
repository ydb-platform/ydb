import copy
import os
import runpy
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import graph_compare
from graph_compare import use_directory_outputs


class DirectoryOutputsTest(unittest.TestCase):
    def setUp(self):
        directory = '$(BUILD_ROOT)/suite/testing_out_stuff'
        archive = directory + '.tar.zstd'
        self.node = {
            'uid': 'test-1', 'self_uid': 'self-1', 'node-type': 'test',
            'stable_dir_outputs': True, 'cache': True, 'deps': ['binary'],
            'outputs': ['meta.json', archive], 'dir_outputs': [directory],
            'cmds': [{'cmd_args': [
                'test_tool', 'run_test', '--dir-outputs', '--should-tar-dir-outputs',
                '--tar', archive, 'test_tool', 'run_ut',
            ]}],
        }
        self.graph = {'graph': [{'uid': 'binary'}, self.node], 'result': ['binary', 'test-1']}

    def test_graph_identity_and_runner_arguments(self):
        expected = copy.deepcopy(self.graph)
        node = expected['graph'][1]
        node.update(cache=False, stable_dir_outputs=False, outputs=['meta.json'])
        del node['self_uid']
        node['cmds'][0]['cmd_args'] = ['test_tool', 'run_test', '--dir-outputs', 'test_tool', 'run_ut']
        self.assertEqual(use_directory_outputs(self.graph), 1)
        self.assertEqual(use_directory_outputs(self.graph), 0)
        self.assertEqual(self.graph, expected)

    def test_archive_consumer(self):
        self.graph['graph'].append({'uid': 'merge', 'deps': ['test-1']})
        original = copy.deepcopy(self.graph)
        self.assertEqual(use_directory_outputs(self.graph), 0)
        self.assertEqual(self.graph, original)

    def test_unrecognized_output_contract(self):
        for change in ({'dir_outputs': []}, {'outputs': []}, {'stable_dir_outputs': False},
                       {'node-type': 'build'}, {'cmds': [{'cmd_args': ['tool', 'other']}]}):
            graph = copy.deepcopy(self.graph)
            graph['graph'][1].update(change)
            original = copy.deepcopy(graph)
            self.assertEqual(use_directory_outputs(graph), 0)
            self.assertEqual(graph, original)

    def add_accumulator(self):
        directory = self.node['dir_outputs'][0]
        archive = self.node['outputs'][1]
        accumulator = {
            'uid': 'acc', 'node-type': 'test', 'deps': ['test-1'],
            'cache': True, 'self_uid': 'acc-self',
            'inputs': ['meta.json', archive], 'outputs': ['trace', archive],
            'dir_outputs': [directory],
            'cmds': [{'cmd_args': [
                'test_tool', 'results_accumulator', '--keep-paths',
                '--skip-file', 'testing_out_stuff.tar.zstd', '--skip-dir', 'testing_out_stuff',
            ]}],
        }
        self.graph['graph'].append(accumulator)
        self.graph['result'] = ['acc']
        return accumulator

    def test_split_suite(self):
        accumulator = self.add_accumulator()
        chunk = copy.deepcopy(self.node)
        chunk['uid'] = 'test-2'
        directory = '$(BUILD_ROOT)/chunk2/testing_out_stuff'
        archive = directory + '.tar.zstd'
        chunk['dir_outputs'] = [directory]
        chunk['outputs'] = ['meta2.json', archive]
        chunk['cmds'][0]['cmd_args'][5] = archive
        self.graph['graph'].append(chunk)
        accumulator['deps'].append('test-2')
        accumulator['dir_outputs'].append(directory)
        accumulator['inputs'].extend(['meta2.json', archive])
        accumulator['outputs'].extend(['coverage.tar', archive])
        expected = copy.deepcopy(accumulator)
        expected.update(inputs=['meta.json', 'meta2.json'], outputs=['trace', 'coverage.tar'], cache=False)
        del expected['self_uid']

        self.assertEqual(use_directory_outputs(self.graph), 2)
        self.assertEqual(use_directory_outputs(self.graph), 0)
        self.assertEqual(accumulator, expected)
        for node in (self.node, chunk):
            self.assertFalse(node['cache'])
            self.assertNotIn('--tar', node['cmds'][0]['cmd_args'])
            self.assertEqual(len(node['outputs']), 1)

    def test_preserve_archives_for_other_consumers(self):
        self.add_accumulator()
        for uid in ('test-1', 'acc'):
            graph = copy.deepcopy(self.graph)
            graph['graph'].append({'uid': 'other', 'deps': [uid]})
            original = copy.deepcopy(graph)
            self.assertEqual(use_directory_outputs(graph), 0)
            self.assertEqual(graph, original)

    def test_preserve_archives_for_other_accumulator_modes(self):
        accumulator = self.add_accumulator()
        args = accumulator['cmds'][0]['cmd_args']
        for change in (
            {'dir_outputs': []}, {'outputs': []}, {'cmds': accumulator['cmds'] * 2},
            {'cmds': [{'cmd_args': args[:-2]}]}, {'cmds': [{'cmd_args': args[:3] + args[5:]}]},
            {'tared_outputs': [self.node['outputs'][1]]},
        ):
            graph = copy.deepcopy(self.graph)
            graph['graph'][-1].update(change)
            original = copy.deepcopy(graph)
            self.assertEqual(use_directory_outputs(graph), 0)
            self.assertEqual(graph, original)

    def test_empty_selection(self):
        self.assertEqual(use_directory_outputs({'graph': [], 'result': []}), 0)


profiles_path = Path(__file__).resolve().parents[3] / 'ydb/ci/build_profiles/build_profiles.py'
resolve_build = runpy.run_path(str(profiles_path))['resolve_build']


class GraphCompareTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.graph_path = str(Path(tmp.name) / 'graph.json')
        env = patch.dict(os.environ, {'workdir': tmp.name})
        env.start()
        self.addCleanup(env.stop)

    @staticmethod
    def fake_ygdiff(command):
        if command[1:3] == ['tool', 'ygdiff']:
            Path(command[command.index('--cut') + 1]).write_text('{"graph":[],"result":[]}')

    def test_graph_command_preserves_user_overrides(self):
        with patch.object(
            graph_compare, 'resolve_graph_profile', return_value=(Path('/nonexistent-build-profiles.py'), resolve_build)
        ), patch.object(graph_compare, 'exec', side_effect=self.fake_ygdiff) as execute:
            graph_compare.main('./ya make --build=debug', self.graph_path, 'context.json', 'base', 'head', 'release')
        for call in (execute.call_args_list[1], execute.call_args_list[3]):
            args = call.args[0]
            self.assertLess(args.index('--build=release'), args.index('--build=debug'))

    def test_graph_uses_profile_from_each_checkout(self):
        with tempfile.TemporaryDirectory() as workdir:
            profile_path = Path(workdir) / 'build_profiles.py'

            def execute_command(command):
                self.fake_ygdiff(command)
                if command[:2] == ['git', 'checkout']:
                    revision = command[2]
                    profile_path.write_text(f"def get_profile(name): return ('-DREVISION={revision}',)")

            with patch.object(
                graph_compare, 'resolve_graph_profile', return_value=(profile_path, resolve_build)
            ), patch.object(graph_compare, 'exec', side_effect=execute_command) as execute:
                graph_compare.main('./ya make', self.graph_path, 'context.json', 'base', 'head', 'release')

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


if __name__ == '__main__':
    unittest.main()
