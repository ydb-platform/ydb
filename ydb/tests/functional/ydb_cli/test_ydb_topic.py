import base64
import csv
import json
from datetime import datetime, timedelta, timezone

from ydb.tests.functional.ydb_cli.ydb_cli_helpers import BaseCliTestWithDatabase
from ydb.tests.library.harness.kikimr_config import KikimrConfigGenerator
from ydb.tests.oss.ydb_sdk_import import ydb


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

        cli([
            "topic", "create", topic, "--retention-period", "12h", "--supported-codecs", "raw,gzip",
            "--metrics-level", "2",
        ])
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
        cli([
            "topic", "alter", topic, "--retention-period", "24h", "--retention-storage-mb", "128",
            "--partition-write-speed-kbps", "512",
        ])
        description = self.driver.topic_client.describe_topic(topic_path)
        assert description.retention_period == timedelta(hours=24)
        assert description.partition_write_speed_bytes_per_second == 512 * 1024
        topic_stats = cli(["scheme", "describe", topic, "--stats", "--partition-stats"]).stdout
        assert "PartitionWriteSpeed: 512 KB" in topic_stats and "Topic stats:" in topic_stats, topic_stats
        assert "StorageRetention: 128 MB" in topic_stats and "MetricsLevel: 2" in topic_stats, topic_stats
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
        # The checkpoint should also be visible via the consumer's scheme path.
        checkpoint = cli(["scheme", "describe", f"{topic}/{consumer}", "--partition-stats"]).stdout
        assert f"Consumer {consumer}:" in checkpoint
        assert "Read from: 0" in checkpoint.splitlines()
        assert self.partition_stats(checkpoint)["Committed offset"] == "4"

        # Rebuild the input file independently of the exporter's checkpoint.
        for options, message in (
            (["--consumer", consumer, "--no-consumer"], "both --consumer and --no-consumer"),
            (["--no-consumer", "--start-offset", "3"], "exactly one partition"),
            (["--no-consumer", "--format", "json-array", "--limit", "0"], "--limit 0 is not allowed"),
        ):
            rejected = cli(["topic", "read", topic, *options], check_exit_code=False)
            assert rejected.exit_code != 0 and message in rejected.stderr, rejected
            assert not rejected.stdout
        rebuilt = cli([
            "topic", "read", topic, "--no-consumer", "--format", "newline-delimited",
            "--transform", "base64", "--limit", "0",
        ])
        assert rebuilt.stdout.encode() == archive.read_bytes()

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
        # A late checkpoint from an old exporter must not recreate its consumer.
        late = cli([
            "topic", "consumer", "offset", "commit", topic, "--consumer", consumer,
            "--partition", "0", "--offset", "2",
        ], check_exit_code=False)
        assert late.exit_code != 0 and f"doesn't have a consumer '{consumer}'" in late.stderr
        assert not self.driver.topic_client.describe_topic(topic_path).consumers
        removed = cli(["scheme", "describe", f"{topic}/{consumer}"], check_exit_code=False)
        assert removed.exit_code != 0 and consumer in removed.stdout, removed
        cli(["topic", "drop", topic])
        assert topic not in {entry.name for entry in self.driver.scheme_client.list_directory(self.root_dir).children}

    def test_replay_sensor_events_with_metadata(self, tmp_path):
        cli = self.execute_ydb_cli_command
        topic = "readings"
        cli([
            "topic", "create", topic, "--auto-partitioning-strategy", "up", "--auto-partitioning-max-partitions-count", "2",
        ])

        # An offline gateway uploads readings with the original sampling time.
        sampled = datetime.now(timezone.utc).replace(microsecond=0) - timedelta(minutes=5)
        with self.driver.topic_client.writer(
            f"{self.root_dir}/{topic}", producer_id="gateway", session_metadata={"site": "north"}, auto_created_at=False,
        ) as writer:
            for sensor, body in (("A", "21\tC"), ("B", "18\tC")):
                writer.write(ydb.TopicWriterMessage(body, created_at=sampled, metadata_items={"sensor": sensor}))

        read = ["topic", "read", topic, "--no-consumer", "--timestamp", sampled.isoformat(), "--limit", "2"]
        invalid = cli(read + ["--metadata-fields", "body,sensor"], check_exit_code=False)
        assert invalid.exit_code != 0 and "Field sensor not found" in invalid.stderr
        fields = ["--metadata-fields", "body,create_time,write_time,meta"]
        stream = cli(read + fields + ["--format", "json-stream-concat"])
        events = [json.loads(line) for line in stream.stdout.splitlines()]
        assert [event["body"] for event in events] == ["21\tC", "18\tC"]
        for event, sensor in zip(events, ("A", "B")):
            assert event["session_meta"]["site"] == "north"
            assert event["message_meta"]["sensor"] == sensor
            assert datetime.fromisoformat(event["create_time"].replace("Z", "+00:00")) == sampled
            assert datetime.fromisoformat(event["write_time"].replace("Z", "+00:00")) > sampled

        # The analyst's TSV export must keep tabs inside a reading and JSON inside metadata columns.
        export = cli(read + fields + ["--format", "tsv"])
        rows = list(csv.DictReader(export.stdout.splitlines(), delimiter="\t"))
        for row in rows:
            for field in ("message_meta", "session_meta"):
                row[field] = json.loads(row[field])
        assert rows == events

        # Look up the second reading by offset to verify which gateway reported it.
        detail = cli([
            "topic", "read", topic, "--partitions", "0", "--start-offset", "1", "--limit", "1",
            "--format", "pretty", "--metadata-fields", "create_time,write_time,meta",
        ])
        header, values = [
            [cell.strip() for cell in line.split("│")[1:-1]]
            for line in detail.stdout.splitlines() if line.startswith("│")
        ]
        metadata = dict(zip(header, values))
        for field in ("message_meta", "session_meta"):
            assert json.loads(metadata[field]) == events[1][field]
        for field in ("create_time", "write_time"):
            assert metadata[field] == events[1][field]

        # Allow more gateways to upload concurrently and scale down again after the backlog clears.
        cli([
            "topic", "alter", topic, "--auto-partitioning-strategy", "up-and-down", "--metrics-level", "3",
            "--auto-partitioning-max-partitions-count", "4", "--auto-partitioning-stabilization-window-seconds", "600",
            "--auto-partitioning-up-utilization-percent", "85", "--auto-partitioning-down-utilization-percent", "25",
        ])
        # Requesting more partitions than the configured maximum must leave the policy intact.
        rejected = cli(["topic", "alter", topic, "--partitions-count", "5"], check_exit_code=False)
        assert rejected.exit_code != 0 and "Max active partitions" in rejected.stderr, rejected
        summary = set(cli(["scheme", "describe", topic]).stdout.splitlines())
        assert {"Strategy: up-and-down", "MinActivePartitions: 1", "MaxActivePartitions: 4", "MetricsLevel: 3"} <= summary
        assert {"StabilizationWindowSeconds: 600", "UpUtilizationPercent: 85", "DownUtilizationPercent: 25"} <= summary

        # A legacy gateway sends a tab-separated stream with no trailing delimiter or producer ID.
        readings = tmp_path / "readings.tsv"
        readings.write_bytes(b"22 C\t19 C")
        with readings.open("rb") as stream:
            cli(["topic", "write", topic, "--delimiter", r"\t"], stdin=stream)
        replay = cli([
            "topic", "read", topic, "--partitions", "0", "--start-offset", "2", "--limit", "2",
            "--format", "json-array", "--metadata-fields", "body,producer_id,seq_no",
        ])
        first, second = json.loads(replay.stdout)
        producer = first["producer_id"]
        assert producer and producer != "gateway"
        assert first == {"body": "22 C", "producer_id": producer, "seq_no": 1}
        assert second == {"body": "19 C", "producer_id": producer, "seq_no": 2}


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
