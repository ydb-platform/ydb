import pytest
import yatest.common
import ydb as ydbs

from ydb.tests.datashard.lib.vector_index import wait_for_index
from ydb.tests.library.common.wait_for import wait_for, wait_for_and_assert
from ydb.tests.library.compatibility.fixtures import RollingUpgradeAndDowngradeFixture
from ydb.tests.library.harness.param_constants import ydb_cli_path
from ydb.tests.oss.ydb_sdk_import import ydb


class TestVectorIndex(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        if min(self.versions) < (25, 1):
            pytest.skip("Only available since 25-1")
        # A two-level tree with two clusters needs enough rows in each prefix
        # to keep both clusters populated at every level. Sparse branches are
        # handled differently by older versions during DML.
        self.rows_count = 12
        self.rows_per_user = 3
        self.index_name = "vector_idx"
        self.vector_dimension = 3
        self.clusters = 2
        # vector type: [ data type, conversion function ]
        self.vector_types = {
            "Uint8": ["Uint8", "Knn::ToBinaryStringUint8"],
            "Int8": ["Int8", "Knn::ToBinaryStringInt8"],
            "Float": ["Float", "Knn::ToBinaryStringFloat"],
        }
        if min(self.versions) >= (26, 1):
            self.vector_types["Bit"] = ["Float", "Knn::ToBinaryStringBit"]
        self.targets = {
            "similarity": {"inner_product": "Knn::InnerProductSimilarity", "cosine": "Knn::CosineSimilarity"},
            "distance": {
                "cosine": "Knn::CosineDistance",
                "manhattan": "Knn::ManhattanDistance",
                "euclidean": "Knn::EuclideanDistance",
            },
        }

        yield from self.setup_cluster(extra_feature_flags=["enable_vector_index"])

    def get_vector(self, data_type, numb):
        if data_type == "Float":
            values = [float(i) for i in range(self.vector_dimension - 1)]
            values.append(float(numb))
            return ",".join(f'{val}f' for val in values)

        values = [i for i in range(self.vector_dimension - 1)]
        values.append(numb)
        return ",".join(str(val) for val in values)

    def _create_index_sql(self, vector_type, table_name, target, prefixed, overlap):
        prefix = ""
        if prefixed:
            prefix = "user, "
        if overlap:
            overlap = f", overlap_clusters={overlap}"
        else:
            overlap = ""
        return f"""
            ALTER TABLE {table_name}
            ADD INDEX `{self.index_name}` GLOBAL USING vector_kmeans_tree
            ON ({prefix}vec)
            WITH ({target},
                  vector_type={vector_type},
                  vector_dimension={self.vector_dimension},
                  levels=2,
                  clusters={self.clusters}
                  {overlap}
            );
        """

    def _drop_index_sql(self, table_name):
        return f"""
            ALTER TABLE {table_name} DROP INDEX `{self.index_name}`;
        """

    def _write_data(self, vector_type, table_name):
        [data_type, converter] = self.vector_types[vector_type]
        values = []
        for key in range(self.rows_count):
            vector = self.get_vector(data_type, key + 1)
            user = 1 + (key % self.rows_per_user)
            values.append(f'({key}, {user}, Untag({converter}([{vector}]), "{vector_type}Vector"))')

        sql_upsert = f"""
                UPSERT INTO `{table_name}` (key, user, vec)
                VALUES {",".join(values)};
            """
        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries(sql_upsert)

    def _get_knn_queries(self):
        """Get KNN search queries without vector index (brute force with pushdown)."""
        queries = []
        for prefixed in ['', '_pfx']:
            for vector_type in self.vector_types.keys():
                [data_type, converter] = self.vector_types[vector_type]
                for distance in self.targets.keys():
                    for distance_func in self.targets[distance].keys():
                        table_name = f"{vector_type}_{distance}_{distance_func}{prefixed}_"
                        order = "ASC" if distance != "similarity" else "DESC"
                        vector = self.get_vector(data_type, 1)
                        where = ""
                        if prefixed:
                            where = "WHERE user=1"
                        queries.append([
                            True, f"""
                            $Target = {converter}(Cast([{vector}] AS List<{data_type}>));
                            SELECT key, vec, {self.targets[distance][distance_func]}(vec, $Target) as target
                            FROM `{table_name}`
                            {where}
                            ORDER BY {self.targets[distance][distance_func]}(vec, $Target) {order}
                            LIMIT {self.rows_count};"""
                        ])
        return queries

    def _get_queries_for(self, prefixed, vector_type, distance, distance_func, overlap):
        queries = []
        [data_type, converter] = self.vector_types[vector_type]
        table_name = f"{vector_type}_{distance}_{distance_func}{prefixed}_{overlap}"
        order = "ASC" if distance != "similarity" else "DESC"
        vector = self.get_vector(data_type, 1)
        where = ""
        if prefixed:
            where = "WHERE user=1"
        queries.append([
            True, f"""
            $Target = {converter}(Cast([{vector}] AS List<{data_type}>));
            SELECT key, vec, {self.targets[distance][distance_func]}(vec, $Target) as target
            FROM `{table_name}`
            VIEW `{self.index_name}`
            {where}
            ORDER BY {self.targets[distance][distance_func]}(vec, $Target) {order}
            LIMIT {self.rows_count};"""
        ])
        # Insert, update, upsert, delete
        key = self.rows_count+1
        vector = self.get_vector(data_type, key+1)
        queries.append([
            False, f"""
            INSERT INTO `{table_name}` (key, user, vec)
            VALUES ({key}, {1 + (key) % self.rows_per_user},
                Untag({converter}([{vector}]), "{vector_type}Vector"))
            """
        ])
        vector = self.get_vector(data_type, key+2)
        queries.append([
            False, f"""
            UPDATE `{table_name}` SET user=user+1,
                vec=Untag({converter}([{vector}]), "{vector_type}Vector")
            WHERE key={key}
            """
        ])
        vector = self.get_vector(data_type, key+3)
        queries.append([
            False, f"""
            UPSERT INTO `{table_name}` (key, user, vec)
            VALUES ({key}, {1 + (key) % self.rows_per_user},
                Untag({converter}([{vector}]), "{vector_type}Vector"))
            """
        ])
        queries.append([
            False, f"""
            DELETE FROM `{table_name}` WHERE key={key}
            """
        ])
        return queries

    def _all_variants(self):
        overlaps = ['']
        if min(self.versions) >= (25, 4):
            overlaps = ['', '2']
        res = []
        for prefixed in ['', '_pfx']:
            for vector_type in self.vector_types.keys():
                for distance in self.targets.keys():
                    for distance_func in self.targets[distance].keys():
                        for overlap in overlaps:
                            res.append([prefixed, vector_type, distance, distance_func, overlap])
        return res

    def _do_queries(self, session_pool, queries):
        for [is_select, query] in queries:
            result_sets = session_pool.execute_with_retries(query)
            if is_select:
                assert len(result_sets[0].rows) > 0, "Query returned an empty set"
                rows = result_sets[0].rows
                for row in rows:
                    assert row['target'] is not None, "the distance is None"

    def _indexed_search(self, variants):
        queries = []

        def predicate():
            try:
                session_pool.execute_with_retries(queries[0][1])
            except ydbs.issues.SchemeError as ex:
                if "Required global index not found, index name" in str(ex):
                    return False
                raise ex
            return True

        with ydb.QuerySessionPool(self.driver) as session_pool:
            for [prefixed, vector_type, distance, distance_func, overlap] in variants:
                table_name = f"{vector_type}_{distance}_{distance_func}{prefixed}_{overlap}"
                session_pool.execute_with_retries(self._create_index_sql(
                    table_name=table_name,
                    vector_type=vector_type,
                    target=f"{distance}={distance_func}",
                    prefixed=prefixed,
                    overlap=overlap,
                ))
                queries = self._get_queries_for(prefixed, vector_type, distance, distance_func, overlap)
                assert wait_for(predicate, timeout_seconds=100, step_seconds=1), "Error getting index status"
                self._do_queries(session_pool, queries)
                session_pool.execute_with_retries(self._drop_index_sql(table_name))

    def _knn_search(self):
        """Perform KNN search without vector index during rolling upgrade/downgrade."""
        queries = self._get_knn_queries()
        with ydb.QuerySessionPool(self.driver) as session_pool:
            self._do_queries(session_pool, queries)

    def _create_table(self, table_name):
        query = f"""
                CREATE TABLE {table_name} (
                    key Int64 NOT NULL,
                    user Uint64 NOT NULL,
                    vec String NOT NULL,
                    PRIMARY KEY (key)
                )
                """
        with ydb.QuerySessionPool(self.driver) as session_pool:
            session_pool.execute_with_retries(query)

    def test_vector_index(self):
        variants = self._all_variants()
        for [prefixed, vector_type, distance, distance_func, overlap] in variants:
            table_name = f"{vector_type}_{distance}_{distance_func}{prefixed}_{overlap}"
            self._create_table(table_name)
            self._write_data(
                vector_type=vector_type,
                table_name=table_name,
            )

        roll_steps = 1 + 2 * (len(self.cluster.nodes) + len(self.cluster.slots))
        tested_variants = 0
        for step, _ in enumerate(self.roll()):
            self._knn_search()

            # Exercise indexed DDL and DML at every rolling state without
            # rebuilding the complete variant matrix at every state.
            step_variants = variants[step::roll_steps]
            self._indexed_search(step_variants)
            tested_variants += len(step_variants)

        assert tested_variants == len(variants), "Not all vector index variants were tested"


class TestVectorIndexTTL(RollingUpgradeAndDowngradeFixture):
    @pytest.fixture(autouse=True)
    def setup(self):
        if min(self.versions) < (27, 1):
            pytest.skip("Vector index TTL requires 27.1 or newer")
        yield from self.setup_cluster(extra_feature_flags=["enable_vector_index", "enable_vector_index_ttl"])

    def test_ttl_with_vector_index(self):
        with ydb.QuerySessionPool(self.driver) as pool:
            pool.execute_with_retries("""
                CREATE TABLE ttl_vectors (
                    key Uint64 NOT NULL, embedding String, expires Timestamp, PRIMARY KEY (key)
                );
            """)
            pool.execute_with_retries("""
                $vec = ($x) -> { RETURN Untag(Knn::ToBinaryStringFloat([$x, 0.0f]), "FloatVector"); };
                UPSERT INTO ttl_vectors (key, embedding, expires) VALUES
                    (1, $vec(1.0f), Timestamp("2000-01-01T00:00:00Z")),
                    (2, $vec(2.0f), CurrentUtcTimestamp() + Interval("P1D")),
                    (3, $vec(3.0f), NULL),
                    (4, $vec(4.0f), NULL);
            """)
            pool.execute_with_retries("""
                ALTER TABLE ttl_vectors ADD INDEX by_embedding GLOBAL USING vector_kmeans_tree
                    ON (embedding) COVER (embedding)
                    WITH (distance=euclidean, vector_type=float, vector_dimension=2, levels=1, clusters=2);
            """)

        # Cover the distance column and visit both clusters so stale posting rows are visible.
        index_query = """
            PRAGMA ydb.KMeansTreeSearchTopSize = "2";
            SELECT key FROM ttl_vectors VIEW by_embedding
            ORDER BY Knn::EuclideanDistance(embedding, Knn::ToBinaryStringFloat([0.0f, 0.0f]))
            LIMIT 10;
        """

        def keys(pool, query):
            return sorted(row.key for row in pool.execute_with_retries(query)[0].rows)

        base_query = "SELECT key FROM ttl_vectors"
        posting_query = "SELECT key FROM `ttl_vectors/by_embedding/indexImplPostingTable`"
        expected = [1, 2, 3, 4]
        fully_upgraded = len(self.cluster.nodes)
        for step, _ in enumerate(self.roll()):
            with ydb.QuerySessionPool(self.driver) as pool:
                assert keys(pool, base_query) == expected
                if step == 0:
                    assert wait_for_index(lambda: keys(pool, index_query)) == expected
                    continue
                if step in (fully_upgraded, 2 * fully_upgraded):
                    assert keys(pool, posting_query) == expected
                if step == fully_upgraded:
                    cli = [ydb_cli_path(), "-e", self.endpoint, "-d", self.database_path]
                    yatest.common.execute(
                        cli + ["table", "ttl", "set", "--column", "expires", "--run-interval", "15m", "ttl_vectors"]
                    )
                    expected = [2, 3, 4]
                elif step == 2 * fully_upgraded:
                    pool.execute_with_retries("""
                        UPDATE ttl_vectors SET expires = Timestamp("2000-01-01T00:00:00Z") WHERE key = 2ul;
                    """)
                    expected = [3, 4]
                if step in (fully_upgraded, 2 * fully_upgraded):
                    wait_for_and_assert(
                        lambda: keys(pool, base_query),
                        expected,
                        timeout_seconds=180 if step == fully_upgraded else 20 * 60,
                    )
                    assert keys(pool, posting_query) == expected
                assert keys(pool, index_query) == expected
