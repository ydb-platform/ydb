import threading
import time

import ydb

from ydb.tests.datashard.lib.vector_index import wait_for_index
from ydb.tests.stress.common.common import WorkloadBase


class WorkloadIndexTtl(WorkloadBase):
    # 288 expired keys per shard force multiple erases with the default 256-key batch limit.
    ROW_COUNT = 768

    def __init__(self, client, prefix, stop, *, unsupported_ttl=()):
        super().__init__(client, prefix, "index_ttl", stop)
        self.unsupported_ttl = unsupported_ttl
        self.iterations = 0

    def _populate_and_build_indexes(self, table, stop):
        self.client.query(
            f"""
            $rows = ListMap(ListFromRange(0ul, {self.ROW_COUNT}ul), ($key) -> {{
                RETURN AsStruct($key AS pk, "shared token"u || CAST($key AS Utf8) AS text,
                    Untag(Knn::ToBinaryStringFloat([
                        Unwrap(CAST($key AS Float)), 1.0f
                    ]), "FloatVector") AS embedding,
                    IF($key % 4ul = 0ul, CurrentUtcTimestamp(), Timestamp("2000-01-01T00:00:00Z")) AS ts);
            }});
            UPSERT INTO `{table}` SELECT * FROM AS_TABLE($rows);
            """,
            False,
        )
        if stop.is_set():
            return
        self.client.query(
            f"""
            ALTER TABLE `{table}` ADD INDEX ft GLOBAL USING fulltext_plain ON (text)
                WITH (tokenizer=standard);
            """,
            True,
        )
        if stop.is_set():
            return
        self.client.query(
            f"""
            ALTER TABLE `{table}` ADD INDEX vec GLOBAL USING vector_kmeans_tree
                ON (embedding) COVER (embedding)
                WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=4);
            """,
            True,
        )

    def _checked_posting_keys(self, table):
        def check_snapshot(tx):
            def read(query):
                with tx.execute(query) as results:
                    return [row for result in results for row in result.rows]

            # TTL can commit between batches. Read the primary and both posting tables at one snapshot.
            primary = sorted(row.pk for row in read(f"SELECT pk FROM `{table}` VIEW PRIMARY KEY;"))
            vector = sorted(row.pk for row in read(f"SELECT pk FROM `{table}/vec/indexImplPostingTable`;"))
            if vector != primary:
                raise AssertionError(f"Vector posting keys on {table}: {vector}, expected {primary}")

            # Each token<pk> has one document. Its addition and deletion have the same encoded segment.
            fulltext = read(f"""
                SELECT __ydb_token AS term, SUM(IF(__ydb_added, 1, -1)) AS balance
                FROM `{table}/ft/indexImplTable`
                WHERE __ydb_token != "shared"u
                GROUP BY __ydb_token, __ydb_segment
                HAVING SUM(IF(__ydb_added, 1, -1)) != 0;
            """)
            postings = sorted((row.term, row.balance) for row in fulltext)
            expected = sorted((f"token{key}", 1) for key in primary)
            if postings != expected:
                raise AssertionError(f"Compact fulltext postings on {table}: {postings}, expected {expected}")
            return primary

        return self.client.session_pool.retry_tx_sync(check_snapshot, ydb.QuerySnapshotReadOnly())

    def _check_searches(self, table, expected):
        # Visit every vector leaf and read the covered embedding.
        fulltext, marker, vector = self.client.query(
            f"""
            PRAGMA ydb.KMeansTreeSearchTopSize = "4";
            SELECT pk FROM `{table}` VIEW ft WHERE FulltextMatch(text, "shared");
            SELECT pk FROM `{table}` VIEW ft WHERE FulltextMatch(text, "token4");
            SELECT pk FROM `{table}` VIEW vec
            ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([1.0f, 1.0f]))
            LIMIT {self.ROW_COUNT};
            """,
            False,
        )
        for name, result, expected_keys in (
            ("Fulltext", fulltext, expected),
            ("Fulltext token4", marker, [4]),
            ("Vector", vector, expected),
        ):
            keys = sorted(row.pk for row in result.rows)
            if keys != expected_keys:
                raise AssertionError(f"{name} search keys on {table}: {keys}, expected {expected_keys}")

    def _enable_ttl(self, table):
        try:
            self.client.query(f'ALTER TABLE `{table}` SET (TTL = Interval("P1D") ON ts);', True)
        except ydb.BadRequest as error:
            expected = {f"Table with {index} index doesn't support TTL" for index in self.unsupported_ttl}
            pending = list(error.issues or ())
            messages = set()
            while pending:
                issue = pending.pop()
                if issue.issues:
                    pending.extend(issue.issues)
                else:
                    messages.add(issue.message)
            if not messages or not messages.issubset(expected):
                raise
            print(f"Verified server rejection of unsupported index TTL on {table}: {error}")
            return False
        if self.unsupported_ttl:
            raise AssertionError(f"Server accepted TTL on {table} despite disabled index TTL for {self.unsupported_ttl}")
        return True

    def _run_once(self, stop):
        table = self.get_table_path("docs")
        self.client.query(
            f"""
            CREATE TABLE `{table}` (
                pk Uint64 NOT NULL, text Utf8, embedding String, ts Timestamp, PRIMARY KEY (pk)
            ) WITH (PARTITION_AT_KEYS = ({self.ROW_COUNT // 2}));
            """,
            True,
        )
        try:
            self._populate_and_build_indexes(table, stop)
            initial = list(range(self.ROW_COUNT))
            wait_for_index(lambda: self._check_searches(table, initial), stop_event=stop)
            if stop.is_set():
                return
            if self._checked_posting_keys(table) != initial:
                raise AssertionError(f"Expected all {self.ROW_COUNT} keys before enabling TTL on {table}")
            if not self._enable_ttl(table):
                self.iterations += 1
                return
            survivors = list(range(0, self.ROW_COUNT, 4))
            deadline = time.monotonic() + 180
            while (keys := self._checked_posting_keys(table)) != survivors:
                if time.monotonic() >= deadline:
                    raise AssertionError(f"TTL on {table} left {keys}, expected {survivors}")
                if stop.wait(2):
                    return
            self._check_searches(table, survivors)
            self.iterations += 1
        finally:
            self.client.drop_table(table)

    def _loop(self):
        # Always verify one complete TTL cycle, even on a short run.
        self._run_once(threading.Event())
        # A disabled feature has one expected rejection to verify. Rebuilding
        # both indexes again cannot exercise TTL erasure in this configuration.
        if self.unsupported_ttl:
            return
        while not self.is_stop_requested():
            self._run_once(self.stop)

    def get_workload_thread_funcs(self):
        return [self._loop]

    def get_stat(self):
        return f"Completed TTL iterations: {self.iterations}"
