"""Verify that CI diagnostics consume directories without an intermediate test tar."""

import json
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import transform_build_results  # noqa: E402


class DirectoryArtifactsTest(unittest.TestCase):
    def test_failed_chunk_files_reach_zip_and_report_links(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / 'ya-out'
            logs = root / 'public/logs'
            archives = root / 'public/test_artifacts'
            logs.mkdir(parents=True)
            archives.mkdir()
            results = []
            expected = {}
            for index, status in enumerate(('FAILED', 'FAILED', 'OK')):
                relative = 'unittest/chunk{}/testing_out_stuff/stdout.txt'.format(index)
                stdout = output / 'ydb/example/test-results' / relative
                stdout.parent.mkdir(parents=True)
                payload = 'chunk {} stdout\n'.format(index)
                stdout.write_text(payload)
                (stdout.parent / 'process.core').write_text('not published')
                results.append({
                    'path': 'ydb/example', 'name': 'Example', 'subtest_name': 'case' + str(index),
                    'type': 'test', 'status': status,
                    'links': {'logsdir': [str(stdout.parent)], 'stdout': [str(stdout)]},
                })
                if status == 'FAILED':
                    expected[relative] = payload
            results.append({
                'path': 'ydb/example', 'name': 'Example', 'subtest_name': 'unlaunched', 'type': 'test',
                'status': 'NOT_LAUNCHED', 'links': {'logsdir': results[1]['links']['logsdir'][:]},
            })
            report = root / 'report.json'
            report.write_text(json.dumps({'results': results}))
            transform_build_results.transform(
                str(report), lambda *args: False, str(output), 'https://example.invalid/logs/',
                str(logs), 0, str(archives), 'https://example.invalid/test_artifacts/', None,
            )
            with zipfile.ZipFile(archives / 'ydb-example.zip') as archive:
                self.assertEqual(set(archive.namelist()), set(expected))
                for name, payload in expected.items():
                    self.assertEqual(archive.read(name).decode(), payload)
            updated = json.loads(report.read_text())['results']
            self.assertEqual(updated[2]['status'], 'PASSED')
            self.assertEqual(updated[2]['links'], {})
            for index in (0, 1, 3):
                self.assertEqual(updated[index]['links']['logsdir'],
                                 ['https://example.invalid/test_artifacts/ydb-example.zip'])
            self.assertEqual(list(root.rglob('*.tar*')), [])


if __name__ == '__main__':
    unittest.main()
