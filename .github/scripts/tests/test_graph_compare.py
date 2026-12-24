import copy
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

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

    def test_empty_selection(self):
        self.assertEqual(use_directory_outputs({'graph': [], 'result': []}), 0)


if __name__ == '__main__':
    unittest.main()
