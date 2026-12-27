from ydb.tests.stress.s3_backups.tests.table_checksums import TableChecksumStress


class TestTableChecksums(TableChecksumStress):
    def test_concurrent_exports_imports(self):
        self.run_concurrent_exports_imports("fs")
