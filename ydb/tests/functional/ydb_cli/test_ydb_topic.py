import base64
import csv
import json
from datetime import timedelta

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import BaseCliTestWithDatabase
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator


class TestTopicArchive(BaseCliTestWithDatabase):
    @staticmethod
    def partition_stats(output):
        rows = [
            [cell.strip() for cell in line.split("│")[1:-1]]
            for line in output.splitlines() if line.startswith("│")
        ]
        partition, = [dict(zip(header, row)) for header, row in zip(rows, rows[1:]) if "End offset" in header]
        return partition

    def test_export_resumes_from_committed_offset(self, tmp_path):
        topic = "orders"
        topic_path = f"{self.root_dir}/{topic}"
        consumer = "archive-exporter"
        producer = "order-import"
        cli = self.execute_ydb_cli_command

        cli(["topic", "create", topic, "--retention-period", "12h", "--supported-codecs", "raw,gzip"])
        cli(["topic", "consumer", "add", topic, "--consumer", consumer])

        # Read one base64-encoded message per line of the input archive and publish
        # the original bytes with compression. The first two records exercise CSV quoting.
        messages = [b'42,"placed"', b"43,ship to:\nMain Street", b"44,shipped", b"45,delivered"]
        archive = tmp_path / "orders.b64"
        archive.write_bytes(b"\n".join(base64.b64encode(message) for message in messages) + b"\n")
        cli([
            "topic", "write", topic_path, "--file", str(archive), "--format", "newline-delimited",
            "--transform", "base64", "--codec", "gzip", "--message-group-id", producer,
        ])

        # Keep the archive available for longer while exporting it.
        cli(["topic", "alter", topic, "--retention-period", "24h", "--partition-write-speed-kbps", "512"])
        description = self.driver.topic_client.describe_topic(topic_path)
        assert description.retention_period == timedelta(hours=24)
        assert description.partition_write_speed_bytes_per_second == 512 * 1024
        topic_stats = cli(["scheme", "describe", topic, "--stats", "--partition-stats"]).stdout
        assert "PartitionWriteSpeed: 512 KB" in topic_stats and "Topic stats:" in topic_stats, topic_stats
        partition = self.partition_stats(topic_stats)
        assert (partition["#"], partition["Start offset"], partition["End offset"]) == ("0", "0", "4")

        read = ["topic", "read", topic, "--consumer", consumer, "--limit", "2"]
        fields = "body,offset,partition_id,producer_id,seq_no"
        first_batch = tmp_path / "first-batch.csv"
        output = cli(read + [
            "--file", str(first_batch), "--format", "csv", "--metadata-fields", fields, "--commit", "1",
        ])
        assert output.stdout == ""
        with first_batch.open(encoding="utf-8", newline="") as stream:
            assert list(csv.DictReader(stream)) == [
                {"body": message.decode(), "offset": str(i), "partition_id": "0", "producer_id": producer, "seq_no": str(i + 1)}
                for i, message in enumerate(messages[:2])
            ]

        # The next process resumes from the saved offset. This time checkpoint only
        # after validating the exported JSON batch.
        second_batch = cli(read + [
            "--format", "json-array", "--transform", "base64", "--metadata-fields", fields, "--commit", "0",
        ])
        assert json.loads(second_batch.stdout) == [
            {"body": base64.b64encode(message).decode(), "offset": i, "partition_id": 0, "producer_id": producer, "seq_no": i + 1}
            for i, message in enumerate(messages[2:], start=2)
        ]

        stats = cli(["topic", "consumer", "describe", topic, "--consumer", consumer, "--partition-stats"])
        assert f"Consumer {consumer}:" in stats.stdout
        offsets = self.partition_stats(stats.stdout)
        assert offsets["#"] == "0"
        assert offsets["End offset"] == "4"
        assert offsets["Committed offset"] == "2"
        cli([
            "topic", "consumer", "offset", "commit", topic, "--consumer", consumer,
            "--partition", "0", "--offset", "4",
        ])
        assert json.loads(cli(read + ["--format", "json-array"]).stdout) == []

        # A support engineer can still inspect the last message by offset without
        # affecting the exporter's checkpoint.
        replay = cli([
            "topic", "read", topic, "--partitions", "0", "--start-offset", "3", "--limit", "1",
            "--format", "pretty", "--metadata-fields", fields,
        ])
        header, message = [
            [cell.strip() for cell in line.split("│")[1:-1]]
            for line in replay.stdout.splitlines() if line.startswith("│")
        ]
        assert dict(zip(header, message)) == {
            "body": messages[-1].decode(), "offset": "3", "partition_id": "0", "producer_id": producer, "seq_no": "4",
        }

        cli(["topic", "consumer", "drop", topic, "--consumer", consumer])
        assert not self.driver.topic_client.describe_topic(topic_path).consumers
        cli(["topic", "drop", topic])
        assert topic not in {entry.name for entry in self.driver.scheme_client.list_directory(self.root_dir).children}


class TestSqsWorkload(BaseCliTestWithDatabase):
    @classmethod
    def get_cluster_configurator(cls):
        return KikimrConfigGenerator(
            extra_feature_flags=["enable_topic_message_level_parallelism"],
            http_proxy_config={
                "enabled": True, "sqs_topic_enabled": True, "yandex_cloud_service_region": ["ru-central1"],
            },
        )

    def test_write_and_consume_batches(self):
        cli = self.execute_ydb_cli_command
        topic = "shipments"
        topic_path = f"{self.root_dir}/{topic}"
        consumer = "dispatch"
        cli(["workload", "sqs", "init", "--topic-path", topic_path, "--consumer", consumer,
             "--keep-messages-order", "--default-processing-timeout", "30s"])
        endpoint = f"http://localhost:{self.cluster.nodes[1].http_proxy_port}{self.root_dir}"
        queue = ["--sqs-endpoint", endpoint, "--topic", topic, "--consumer", consumer, "--aws-region", "ru-central1",
                 "--batch-size", "2", "--seconds", "3", "--warmup", "0"]

        written = cli(["workload", "sqs", "run", "write", *queue, "--message-groups-amount", "2",
                       "--with-messages-order"])
        assert "Send ok" in written.stdout, written.stdout
        partition, = self.driver.topic_client.describe_topic(topic_path, include_stats=True).partitions
        assert partition.partition_stats.partition_end >= 2

        received = cli(["workload", "sqs", "run", "read", *queue, "--validate-messages-order"])
        assert "Del ok" in received.stdout, received.stdout
        partition, = self.driver.topic_client.describe_consumer(topic_path, consumer, include_stats=True).partitions
        assert partition.partition_consumer_stats.committed_offset > 0

        cli(["workload", "sqs", "clean", "--topic-path", topic_path])
        assert topic not in {entry.name for entry in self.driver.scheme_client.list_directory(self.root_dir).children}
