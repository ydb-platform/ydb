import copy
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from graph_compare import use_directory_outputs  # noqa: E402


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


if __name__ == '__main__':
    unittest.main()
