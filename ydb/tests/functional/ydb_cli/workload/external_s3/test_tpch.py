from datetime import date
import json
import os

import boto3
import pyarrow as pa
import pyarrow.parquet as pq

from ydb.tests.functional.tpc.lib.conftest import FunctionalTestBase


class TestExternalTpch(FunctionalTestBase):
    @classmethod
    def setup_class(cls):
        cls.setup_cluster_ext(
            extra_feature_flags=['enable_external_data_sources'],
            query_service_config={'available_external_data_sources': ['ObjectStorage']},
        )

    @classmethod
    def teardown_class(cls):
        if cls.cluster is not None:
            cls.cluster.stop()

    def test_run(self, tmp_path):
        endpoint = os.environ['S3_ENDPOINT']
        s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1',
                          aws_access_key_id='test', aws_secret_access_key='test')
        s3.create_bucket(Bucket='tpch')
        # Q6 reads only lineitem. The workload also inspects l_tax to choose the numeric type.
        rows = pa.table({
            'l_shipdate': [date(1994, 1, 2)],
            'l_quantity': [1.0],
            'l_discount': [0.06],
            'l_extendedprice': [100.0],
            'l_tax': [0.01],
        })
        data = pa.BufferOutputStream()
        pq.write_table(rows, data)
        s3.put_object(Bucket='tpch', Key='h/s1/parquet/lineitem/rows.parquet',
                      Body=data.getvalue().to_pybytes(), ACL='public-read')

        workload = ['workload', 'tpch', '--path', 's1/']
        self.run_cli(workload + [
            'init', '--store', 'external-s3',
            '--external-s3-endpoint', f'{endpoint}/tpch/', '--external-s3-prefix', '/h/s1/parquet',
        ])
        report = tmp_path / 'report.json'
        ministat = tmp_path / 'report.mst'
        self.run_cli(workload + [
            'run', '--iterations', '1', '--include', '6', '--output', str(tmp_path / 'results'),
            '--json', str(report), '--ministat', str(ministat),
        ])
        metrics = {
            s['sensor']: s['value'] for s in json.loads(report.read_text()) if s['labels']['query'] == 'Query06'
        }
        assert metrics['SuccessCount'] == 1
        assert int(ministat.read_text().strip()) >= 0
