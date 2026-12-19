#!/usr/bin/env python3
"""Fast-unmute counts come from live test_runs rows, not the daily summary."""
import sys
import unittest
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_MUTE_DIR = _HERE.parent
_TESTS_DIR = _MUTE_DIR.parent
_SCRIPTS_DIR = _TESTS_DIR.parent
for _p in (str(_TESTS_DIR), str(_SCRIPTS_DIR), str(_SCRIPTS_DIR / 'analytics')):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import create_new_muted_ya as cnm  # noqa: E402


class FastUnmuteLiveCountsTest(unittest.TestCase):
    def test_two_passes_and_a_late_mute_do_not_unmute(self):
        name = 'ydb/tests/functional/tpc/large/test_tpcds.py.TestTpcdsS0_1.test_tpcds[1]'
        muted = cnm.rows_from_status_counts([name], [
            {'suite_folder': 'ydb/tests/functional/tpc/large', 'test_name': 'test_tpcds.py.TestTpcdsS0_1.test_tpcds[1]', 'status': 'passed', 'n': 2},
            {'suite_folder': 'ydb/tests/functional/tpc/large', 'test_name': 'test_tpcds.py.TestTpcdsS0_1.test_tpcds[1]', 'status': 'mute', 'n': 1},
        ])
        row = muted[0]
        self.assertEqual(row['pass_count'], 2)
        self.assertEqual(row['mute_count'], 1)
        self.assertFalse(cnm.fast_unmute_is_stable(
            row['pass_count'], row['fail_count'], row['mute_count'], 2,
        ))

        clean = cnm.rows_from_status_counts([name], [
            {'full_name': name, 'status': 'passed', 'n': 2},
        ])
        row = clean[0]
        self.assertTrue(cnm.fast_unmute_is_stable(
            row['pass_count'], row['fail_count'], row['mute_count'], 2,
        ))

    def test_chunk_word_in_the_name_is_not_a_ya_chunk(self):
        plain = 'ydb/core/tablet_flat/ut_util/memtable_allocation_ut/TMemTable.LargeStringChunkGrowth'
        chunk = 'ydb/tests/functional/suite/unittest.sole chunk'
        rows = {row['full_name']: row for row in cnm.rows_from_status_counts([plain, chunk], [])}
        self.assertFalse(cnm.is_chunk_test(rows[plain]))
        self.assertTrue(cnm.is_chunk_test(rows[chunk]))


if __name__ == '__main__':
    unittest.main()
