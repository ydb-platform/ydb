#!/usr/bin/env python3
# The Python XXH3_64bits of the script against the reference values of contrib/libs/xxhash (XXH3_64bits) on inputs of
# length 0..240, the range used for a serialized NKikimrBridge::TClusterState. xxh3_ref.txt has "<length> <hash>" lines;
# the input of length n is bytes((i * 131 + n * 7 + 3) & 0xFF for i in range(n)).
import importlib.util
import os
import unittest

try:
    import yatest.common
    REF = yatest.common.source_path('ydb/tools/bridge_offline_failover/ut/xxh3_ref.txt')
    SOURCE = yatest.common.source_path('ydb/tools/bridge_offline_failover/bridge_offline_failover.py')
except ImportError:
    HERE = os.path.dirname(os.path.abspath(__file__))
    REF = os.path.join(HERE, 'xxh3_ref.txt')
    SOURCE = os.path.join(HERE, '..', 'bridge_offline_failover.py')

spec = importlib.util.spec_from_file_location('bridge_offline_failover', SOURCE)
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)


class TestXxh3(unittest.TestCase):
    def test_reference_values(self):
        with open(REF) as f:
            rows = [line.split() for line in f if line.strip()]
        self.assertEqual(len(rows), 241)
        for n, expected in rows:
            n = int(n)
            data = bytes(((i * 131 + n * 7 + 3) & 0xFF) for i in range(n))
            self.assertEqual(m.xxh3_64bits(data), int(expected), 'length %d' % n)


if __name__ == '__main__':
    unittest.main()
