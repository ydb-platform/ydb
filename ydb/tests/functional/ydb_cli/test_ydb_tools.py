# -*- coding: utf-8 -*-

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import BaseCliTestWithDatabase, ydb_bin
from ydb.tests.oss.ydb_sdk_import import ydb

import os

import yatest


def test_convert_pg_dump_from_file_and_stdin(tmp_path):
    dump = tmp_path / "orders.sql"
    dump.write_text(
        "CREATE TABLE public.orders (id integer PRIMARY KEY, amount numeric(12, 2));\n"
        "INSERT INTO public.orders VALUES (1, 25.50);\n"
    )
    convert = [ydb_bin(), "tools", "pg-convert"]
    result = yatest.common.execute(convert + ["--input", str(dump)])
    assert result.std_out.decode() == (
        "CREATE TABLE orders (id integer PRIMARY KEY, amount numeric(12, 2));\n"
        "INSERT INTO orders VALUES (1, 25.50);\n"
    )

    # A dump piped from pg_dump may contain PostgreSQL-specific ownership statements.
    owner = "ALTER TABLE public.orders OWNER TO shop;\n"
    with dump.open("a") as out:
        out.write(owner)
    with dump.open("rb") as stream:
        piped = yatest.common.execute(convert + ["--ignore-unsupported"], stdin=stream)
    assert piped.std_out == result.std_out + ("-- " + owner).encode()


class TestToolsTableOperations(BaseCliTestWithDatabase):

    @classmethod
    def setup_class(cls):
        super().setup_class()
        cls.session = cls.driver.table_client.session().create()

    def create_table_with_indexes_and_data(self, path, rows):
        self.session.create_table(
            path,
            ydb.TableDescription()
            .with_columns(
                ydb.Column('key', ydb.OptionalType(ydb.PrimitiveType.Uint32)),
                ydb.Column('id', ydb.OptionalType(ydb.PrimitiveType.Uint64)),
                ydb.Column('value', ydb.OptionalType(ydb.PrimitiveType.String))
            )
            .with_primary_keys('key')
            .with_indexes(
                ydb.TableIndex('by_id').with_index_columns('id'),
                ydb.TableIndex('by_value').with_index_columns('value')
            )
        )

        self.upsert_rows(path, rows)

    def upsert_rows(self, path, rows):
        query = self.session.prepare(
            f"""
            DECLARE $rows AS List<Struct<key: Uint32, id: Uint64, value: String>>;
            UPSERT INTO `{path}` SELECT * FROM AS_TABLE($rows);
            """
        )
        self.session.transaction().execute(
            query,
            {'$rows': [
                {'key': key, 'id': row_id, 'value': value.encode('utf-8')}
                for key, row_id, value in rows
            ]},
            commit_tx=True,
        )

    def verify_table(self, path, expected_rows, with_indexes=True):
        description = self.session.describe_table(path)
        actual_indexes = sorted((index.name, list(index.index_columns)) for index in description.indexes)
        expected_indexes = [('by_id', ['id']), ('by_value', ['value'])] if with_indexes else []
        assert actual_indexes == expected_indexes, f"Indexes at {path}: {actual_indexes}"

        # Read through each index as well as the table: metadata alone does not prove
        # that a copied or renamed index still points at the right data.
        views = [''] + [f' VIEW `{name}`' for name, _ in expected_indexes]
        for view in views:
            result = self.session.transaction().execute(
                f"SELECT `key`, `id`, `value` FROM `{path}`{view} ORDER BY `key`;",
                commit_tx=True,
            )
            actual_rows = [
                (row.key, row.id, row.value.decode('utf-8') if isinstance(row.value, bytes) else row.value)
                for row in result[0].rows
            ]
            assert actual_rows == expected_rows, f"Data at {path}{view}: {actual_rows}"

    def verify_table_names(self, directory, expected_names):
        actual_names = {entry.name for entry in self.driver.scheme_client.list_directory(directory).children}
        assert actual_names == expected_names

    def test_copy_multiple_tables_mixed_indexes(self, tmp_path):
        """Copy a working dataset with indexes and an archive without indexes."""
        directory = os.path.join(self.root_dir, tmp_path.name)
        self.driver.scheme_client.make_directory(directory)
        customers = os.path.join(directory, 'customers')
        events = os.path.join(directory, 'events')
        customers_copy = os.path.join(directory, 'customers_copy')
        events_copy = os.path.join(directory, 'events_copy')
        customer_rows = [(1, 101, 'Alice'), (2, 102, 'Bob')]
        event_rows = [(7, 701, 'created'), (9, 901, 'updated')]
        self.create_table_with_indexes_and_data(customers, customer_rows)
        self.create_table_with_indexes_and_data(events, event_rows)

        # A directory accidentally selected as a source must not leave the first copy behind.
        copy = ['tools', 'copy', '--item', f'source={customers},destination={tmp_path.name}/customers_copy']
        rejected = self.execute_ydb_cli_command(
            copy + ['--item', f'source={directory},destination={events_copy}'], check_exit_code=False,
        )
        assert rejected.exit_code != 0
        assert directory in rejected.stderr and 'Only row tables' in rejected.stderr
        self.verify_table_names(directory, {'customers', 'events'})
        self.execute_ydb_cli_command(copy + [
            '--item', f'source={tmp_path.name}/events,destination={events_copy},omit-indexes=true',
        ])

        self.verify_table(customers_copy, customer_rows)
        self.verify_table(events_copy, event_rows, with_indexes=False)
        self.verify_table(events, event_rows)

        # The working table can keep changing without changing the copied snapshot.
        new_customer = [(3, 103, 'Carol')]
        self.upsert_rows(customers, new_customer)
        self.verify_table(customers, customer_rows + new_customer)
        self.verify_table(customers_copy, customer_rows)

    def test_rename_rollout_and_rollback(self, tmp_path):
        """Publish a staged table, retain a backup, then roll back the release."""
        directory = os.path.join(self.root_dir, tmp_path.name)
        self.driver.scheme_client.make_directory(directory)
        production = os.path.join(directory, 'production')
        staging = os.path.join(directory, 'staging')
        backup = os.path.join(directory, 'backup')
        original_rows = [(1, 101, 'old-one'), (2, 102, 'old-two')]
        staged_rows = [(1, 201, 'new-one'), (3, 203, 'new-three')]
        self.create_table_with_indexes_and_data(production, original_rows)
        self.create_table_with_indexes_and_data(staging, staged_rows)

        # An ordinary rename must not silently overwrite the live table.
        rejected = self.execute_ydb_cli_command([
            'tools', 'rename', '--item', f'src={staging},dst={production}',
        ], check_exit_code=False)
        assert rejected.exit_code != 0, rejected.stdout
        assert 'SCHEME_ERROR' in rejected.stderr, rejected.stderr
        self.verify_table(production, original_rows)
        self.verify_table(staging, staged_rows)
        self.verify_table_names(directory, {'production', 'staging'})

        # A missing release source must also roll back the move to backup.
        rejected = self.execute_ydb_cli_command([
            'tools', 'rename',
            '--item', f'src={production},dst={tmp_path.name}/backup',
            '--item', f'src={tmp_path.name}/missing,dst={production}',
        ], check_exit_code=False)
        assert rejected.exit_code != 0, rejected.stdout
        assert 'SCHEME_ERROR' in rejected.stderr, rejected.stderr
        self.verify_table_names(directory, {'production', 'staging'})
        self.verify_table(production, original_rows)
        self.verify_table(staging, staged_rows)

        self.execute_ydb_cli_command([
            'tools', 'rename',
            '--item', f'src={production},dst={tmp_path.name}/backup',
            '--item', f'src={tmp_path.name}/staging,dst={production}',
        ])
        self.verify_table(production, staged_rows)
        self.verify_table(backup, original_rows)
        self.verify_table_names(directory, {'production', 'backup'})

        self.execute_ydb_cli_command([
            'tools', 'rename',
            '--item', f'source={backup},destination={production},replace=true',
        ])
        self.verify_table(production, original_rows)
        self.verify_table_names(directory, {'production'})
