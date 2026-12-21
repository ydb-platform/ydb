"""Run with Ya's Python to include the real graph codec and dependency closure."""

import json
import pickle
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import graph_compare_execution as helper

try:
    from devtools.ya.yalibrary import sjson
except ImportError:
    sjson = None


class Suite:
    def __init__(self, path, kind, filters=(), outputs=()):
        self.project_path = path
        self.kind = kind
        self.filters = filters
        self.output_uids = outputs

    def get_type(self):
        return self.kind

    def get_additional_filters(self):
        return self.filters


class ExecutionGraphTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def write(self, name, data):
        path = self.root / name
        path.write_text(json.dumps(data))
        return str(path)

    def context(self, name, suites):
        return self.write(name, {'tests': {
            str(index): pickle.dumps(suite).decode('latin-1')
            for index, suite in enumerate(suites)
        }})

    def test_whitelist_preserves_per_test_filters_and_exact_type(self):
        context = self.context('context.json', [
            Suite('ydb/example', 'pytest', ['Example::selected*']),
            Suite('ydb/example', 'pytest', ['Example::other*']),
            Suite('ydb/example', 'py3test'),
        ])
        output = str(self.root / 'whitelist.json')
        helper.export(context, output)
        rows = json.loads(Path(output).read_text())
        self.assertEqual(rows, [
            {'path': 'ydb/example', 'suite_type': '+py3test', 'test_filter': []},
            {'path': 'ydb/example', 'suite_type': '+pytest', 'test_filter': ['Example::other*']},
            {'path': 'ydb/example', 'suite_type': '+pytest', 'test_filter': ['Example::selected*']},
        ])

    def test_build_only_selection_exports_no_tests(self):
        output = str(self.root / 'whitelist.json')
        helper.export(self.context('context.json', []), output)
        self.assertEqual(json.loads(Path(output).read_text()), [])

    def graphs(self, old_results=None):
        selected = self.write('selected.json', {'result': old_results or ['compile', 'old-test']})
        old_context = self.context('old-context.json', [Suite('ydb/example', 'unittest', outputs=['old-test'])])
        new_context = self.context('new-context.json', [Suite('ydb/example', 'unittest', outputs=['new-test'])])
        fresh = {
            'result': ['compile', 'new-test', 'unrelated'],
            'graph': [
                {'uid': 'compile', 'deps': [], 'outputs': ['app'], 'cmds': [{'cmd_args': ['compiler', 'source.cpp']}]},
                {'uid': 'context', 'deps': [], 'outputs': ['test.context'], 'cmds': []},
                {'uid': 'new-test', 'deps': ['compile', 'context'], 'node-type': 'test', 'cache': False,
                 'outputs': ['meta.json', 'ytest.report.trace'], 'dir_outputs': ['testing_out_stuff'],
                 'cmds': [{'cmd_args': ['test_tool', 'run_test', '--dir-outputs']}]},
                {'uid': 'unrelated', 'deps': [], 'outputs': ['unrelated'], 'cmds': []},
            ],
            'conf': {'resources': []},
            'inputs': {},
            'metadata': {'unicode': 'résultat'},
        }
        fresh_path = self.write('fresh.json', fresh)
        output = str(self.root / 'result.json')
        return [selected, old_context, fresh_path, new_context, output], fresh

    @unittest.skipIf(sjson is None, 'Requires Ya Python: Y_PYTHON_ENTRY_POINT=:main ya-bin test_graph_compare.py')
    def test_cut_preserves_outputs_commands_and_dependencies(self):
        arguments, fresh = self.graphs()
        helper.cut(*arguments)
        result = json.loads(Path(arguments[-1]).read_text())
        self.assertEqual(set(result['result']), {'compile', 'new-test'})
        self.assertEqual({node['uid'] for node in result['graph']}, {'compile', 'context', 'new-test'})
        expected = {node['uid']: node for node in fresh['graph']}
        for node in result['graph']:
            self.assertEqual(node, expected[node['uid']])
        self.assertEqual(result['metadata'], fresh['metadata'])

    @unittest.skipIf(sjson is None, 'Requires Ya Python')
    def test_cut_rejects_a_selected_suite_without_an_execution_root(self):
        arguments, fresh = self.graphs(['compile', 'old-test', 'old-missing'])
        fresh['graph'].append({'uid': 'new-missing', 'deps': [], 'node-type': 'test'})
        arguments[2] = self.write('fresh.json', fresh)
        arguments[1] = self.context('old-context.json', [
            Suite('ydb/example', 'unittest', outputs=['old-test']),
            Suite('ydb/missing', 'exectest', outputs=['old-missing']),
        ])
        for missing_from_context in (True, False):
            with self.subTest(missing_from_context=missing_from_context):
                fresh_suites = [Suite('ydb/example', 'unittest', outputs=['new-test'])]
                if not missing_from_context:
                    fresh_suites.append(Suite('ydb/missing', 'exectest', outputs=['new-missing']))
                arguments[3] = self.context('new-context.json', fresh_suites)
                with self.assertRaisesRegex(ValueError, 'ydb/missing'):
                    helper.cut(*arguments)

    @unittest.skipIf(sjson is None, 'Requires Ya Python')
    def test_cut_rejects_an_unselected_suite_with_an_execution_root(self):
        arguments, fresh = self.graphs()
        fresh['graph'][-1]['node-type'] = 'test'
        arguments[2] = self.write('fresh.json', fresh)
        for path, kind in (('ydb/unrelated', 'unittest'), ('ydb/example', 'exectest')):
            with self.subTest(path=path, kind=kind):
                arguments[3] = self.context('new-context.json', [
                    Suite('ydb/example', 'unittest', outputs=['new-test']),
                    Suite(path, kind, outputs=['unrelated']),
                ])
                with self.assertRaisesRegex(ValueError, 'Unselected suites have execution roots'):
                    helper.cut(*arguments)
                self.assertFalse(Path(arguments[-1]).exists())

    @unittest.skipIf(sjson is None, 'Requires Ya Python')
    def test_cut_allows_filter_groups_for_one_suite_to_merge(self):
        arguments, _ = self.graphs(['compile', 'old-test', 'other-old-test'])
        arguments[1] = self.context('old-context.json', [
            Suite('ydb/example', 'unittest', ['Example::first*'], ['old-test']),
            Suite('ydb/example', 'unittest', ['Example::second'], ['other-old-test']),
        ])
        arguments[3] = self.context('new-context.json', [
            Suite('ydb/example', 'unittest', ['Example::first', 'Example::second'], ['new-test']),
        ])
        helper.cut(*arguments)
        result = json.loads(Path(arguments[-1]).read_text())
        self.assertEqual(set(result['result']), {'compile', 'new-test'})

    @unittest.skipIf(sjson is None, 'Requires Ya Python')
    def test_cut_rejects_missing_build_result(self):
        arguments, _ = self.graphs(['missing-build', 'old-test'])
        with self.assertRaisesRegex(ValueError, 'missing-build'):
            helper.cut(*arguments)

    @unittest.skipIf(sjson is None, 'Requires Ya Python')
    def test_cut_rejects_test_result_missing_from_context(self):
        arguments, _ = self.graphs(['compile', 'new-test', 'old-test'])
        with self.assertRaisesRegex(ValueError, 'missing from the suite context'):
            helper.cut(*arguments)


if __name__ == '__main__':
    unittest.main()
