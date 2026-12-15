# -*- coding: utf-8 -*-
import os
import threading
from unittest.mock import patch

import ydb
import pytest
import yatest
from ydb.tests.library.common.types import Erasure

from ydb.tests.library.stress.fixtures import StressFixture
from ydb.tests.stress.common.instrumented_client import InstrumentedYdbClient
from ydb.tests.stress.olap_workload.workload.type.rename_tables import WorkloadRenameTables
from ydb.tests.stress.olap_workload.workload.type.transactions import WorkloadTransactions


class TestYdbWorkload(StressFixture):
    @pytest.fixture(autouse=True, scope="function")
    def setup(self):
        yield from self.setup_cluster(
            erasure=Erasure.NONE,
            extra_feature_flags={
                "enable_move_column_table": True,
                "enable_columnshard_bool": True,
                "enable_cs_dictionary_encoding": True,
                "enable_columnshard_interval": True,
                "enable_columnshard_uuid": True,
                "enable_columnshard_dy_number": True,
            },
            column_shard_config={
                "allow_nullable_columns_in_pk": True,
                "generate_internal_path_id": True

            }
        )

    @pytest.mark.parametrize("outcome", ["committed", "renamed", "unconfirmed"])
    def test_undetermined_write(self, outcome):
        stop = threading.Event()
        client = InstrumentedYdbClient(self.endpoint, self.database, use_query_service=True)
        try:
            workload = WorkloadRenameTables(client, "test_undetermined", stop, count=1)
            original = workload.get_table_path("tbl_0")
            target = workload.get_table_path("tbl_1") if outcome == "renamed" else original
            query = client.query
            insert_calls = []
            lost_reply = ydb.Undetermined("lost response")

            def lose_insert_reply(statement, is_ddl, **kwargs):
                if "INSERT INTO" not in statement:
                    return query(statement, is_ddl, **kwargs)
                insert_calls.append(statement)
                stop.set()
                if outcome != "unconfirmed":
                    query(statement, is_ddl, **kwargs)
                if outcome == "renamed":
                    query(f"ALTER TABLE `{original}` RENAME TO `{target}`", True)
                raise lost_reply

            with patch.object(client, "query", side_effect=lose_insert_reply), patch(
                "ydb.tests.stress.olap_workload.workload.type.rename_tables.random.randint", return_value=0
            ):
                if outcome == "unconfirmed":
                    with pytest.raises(ydb.Undetermined) as error:
                        workload._write_loop()
                    assert error.value is lost_reply
                else:
                    workload._write_loop()

            assert len(insert_calls) == 1
            assert workload.writes == (0 if outcome == "unconfirmed" else 1)
            rows = query(f"SELECT COUNT(*) AS n FROM `{target}`", False)[0].rows
            assert rows[0].n == 1 + workload.writes
        finally:
            client.close()

    @pytest.mark.parametrize("committed", [True, False])
    def test_undetermined_transaction(self, committed):
        stop = threading.Event()
        client = InstrumentedYdbClient(self.endpoint, self.database, use_query_service=True)
        try:
            workload = WorkloadTransactions(client, "test_transaction", stop)
            query = client.query
            insert_calls = []
            lost_reply = ydb.Undetermined("lost commit response")

            def lose_insert_reply(statement, is_ddl, **kwargs):
                if "INSERT INTO" not in statement:
                    return query(statement, is_ddl, **kwargs)
                insert_calls.append(statement)
                stop.set()
                if committed:
                    query(statement, is_ddl, **kwargs)
                raise lost_reply

            with patch.object(client, "query", side_effect=lose_insert_reply):
                if committed:
                    workload._loop(0)
                else:
                    with pytest.raises(ydb.Undetermined) as error:
                        workload._loop(0)
                    assert error.value is lost_reply

            assert len(insert_calls) == 1
            assert workload.inserts == int(committed)
            rows = query(f"SELECT COUNT(*) AS n FROM `{workload.table_path}`", False)[0].rows
            assert rows[0].n == 1 + workload.inserts
        finally:
            client.close()

    def test(self):
        yatest.common.execute([
            yatest.common.binary_path(os.environ["YDB_WORKLOAD_PATH"]),
            "--endpoint", self.endpoint,
            "--database", self.database,
            "--duration", self.base_duration,
            "--enable-create-drop",
        ])
