import json
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack


class PartitionGrowthTraffic:
    """Keep acknowledged input and distinct output IDs across query restarts."""

    BATCH_SIZE = 16
    BATCH_INTERVAL = BATCH_SIZE / 1000

    def __init__(self, topic_client, input_topic, output_topics, consumer, partitions_count=1):
        self.topic_client = topic_client
        self.input_topic = input_topic
        self.output_topics = output_topics
        self.consumer = consumer
        self.partitions_count = partitions_count
        self.lock = threading.Lock()
        self.stop_producer = threading.Event()
        self.stop_readers = threading.Event()
        self.expected = set()
        self.last_ack_time = None
        self.received = {topic: {} for topic in output_topics}
        self.partitions_seen = {topic: set() for topic in output_topics}
        self.duplicates = {topic: 0 for topic in output_topics}

    def __enter__(self):
        self.executor = ThreadPoolExecutor(max_workers=len(self.output_topics) + 1)
        self.readers = [self.executor.submit(self._read, topic) for topic in self.output_topics]
        self.producer = self.executor.submit(self._write)
        return self

    def _check_workers(self):
        for future in [self.producer, *self.readers]:
            if future.done():
                future.result()

    def _write_batch(self, writer, sequence, partition):
        messages = [
            json.dumps({"id": sequence + i, "partition": partition, "sent_at": time.monotonic(), "data": "x" * 512})
            for i in range(self.BATCH_SIZE)
        ]
        writer.write_with_ack(messages, timeout=30)

    def _write(self):
        writers = {}
        sequence = 0
        batch_size = self.BATCH_SIZE
        with ExitStack() as cleanup:
            while not self.stop_producer.is_set():
                with self.lock:
                    partition = (sequence // batch_size) % self.partitions_count
                if partition not in writers:
                    writer = self.topic_client.writer(self.input_topic, partition_id=partition)
                    cleanup.callback(writer.close, flush=False, timeout=30)
                    writers[partition] = writer
                self._write_batch(writers[partition], sequence, partition)
                with self.lock:
                    self.expected.update(range(sequence, sequence + batch_size))
                    self.last_ack_time = time.time()
                sequence += batch_size
                # Bound input and memory while keeping the same offered load in each phase.
                self.stop_producer.wait(self.BATCH_INTERVAL)

    def _decode(self, data):
        return json.loads(data)

    def _read(self, topic):
        reader = self.topic_client.reader(topic, consumer=self.consumer)
        try:
            while not self.stop_readers.is_set():
                try:
                    batch = reader.receive_batch(timeout=0.5)
                except TimeoutError:
                    continue
                if batch is None:
                    continue
                now = time.monotonic()
                with self.lock:
                    for message in batch.messages:
                        value = self._decode(message.data)
                        message_id = value["id"]
                        if message_id in self.received[topic]:
                            self.duplicates[topic] += 1
                        else:
                            self.received[topic][message_id] = (now, now - value["sent_at"])
                        self.partitions_seen[topic].add(value["partition"])
                reader.commit(batch)
        finally:
            reader.close(flush=False, timeout=30)

    def set_partitions_count(self, count):
        with self.lock:
            assert count > self.partitions_count
            self.partitions_count = count

    def wait_for_partitions(self, count, timeout=120):
        expected = set(range(count))
        deadline = time.monotonic() + timeout
        while True:
            self._check_workers()
            with self.lock:
                missing = {topic: sorted(expected - seen) for topic, seen in self.partitions_seen.items()}
            if not any(missing.values()):
                return
            assert time.monotonic() < deadline, f"Queries did not read all partitions: {missing}"
            self.stop_readers.wait(0.1)

    def sample(self, seconds):
        started = time.monotonic()
        while time.monotonic() - started < seconds:
            self._check_workers()
            self.stop_readers.wait(0.1)
        elapsed = time.monotonic() - started
        with self.lock:
            result = {}
            for topic, messages in self.received.items():
                latencies = sorted(latency for received_at, latency in messages.values() if received_at >= started)
                result[topic] = {
                    "unique_messages": len(latencies),
                    "messages_per_second": len(latencies) / elapsed,
                    "latency_p95_seconds": latencies[math.ceil(0.95 * len(latencies)) - 1] if latencies else None,
                }
        assert all(item["unique_messages"] > 0 for item in result.values()), f"No output progress: {result}"
        return result

    def finish(self, timeout=120):
        self.stop_producer.set()
        self.producer.result(timeout=60)
        deadline = time.monotonic() + timeout
        while True:
            self._check_workers()
            with self.lock:
                missing = {topic: len(self.expected - messages.keys()) for topic, messages in self.received.items()}
                unexpected = {topic: len(messages.keys() - self.expected) for topic, messages in self.received.items()}
            if not any(missing.values()):
                assert not any(unexpected.values()), f"Unexpected output IDs: {unexpected}"
                return
            assert time.monotonic() < deadline, f"Acknowledged input messages were lost: {missing}"
            self.stop_readers.wait(0.1)

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is None:
                self.finish()
        finally:
            self.stop_producer.set()
            self.stop_readers.set()
            self.executor.shutdown(wait=True)
        if exc_type is None:
            self._check_workers()
