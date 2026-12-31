# -*- coding: utf-8 -*-
"""ResetOffset stress workload.

1. Create a topic with N partitions and preload each with mixed-size messages
   (small / medium / large). Each partition is paced on its own schedule so
   write timestamps — and therefore FROM_WRITTEN_AT offsets — differ across
   partitions. Preload writes enough data that Head compactifies (8 MiB).
   After preload the workload reads every message and records the server
   written_at, which is the timestamp FROM_WRITTEN_AT actually compares.
2. For `--duration` seconds rewind consumers independently: each consumer has
   its own reset loop with a random start delay and pause, so rewinds are not
   aligned. Kinds: earliest, latest, a timestamp inside the preload range,
   timestamps before/after the written range, and a timestamp reset overlapped
   with a write that has not been acknowledged yet. Only that consumer's readers
   pause around its reset. Writers pause for latest, both timestamp edges, the
   in-range check, and the in-flight overlap. After every successful CLI call,
   describe_consumer must show the expected committed_offset, and a rewind that
   leaves messages must be followed by an acknowledged commit from a fresh
   reader.
3. A light reader and optional live small-message writer run in parallel so
   session drops are exercised. The in-flight kind sends its own write and
   resets before that write is acknowledged, so FROM_WRITTEN_AT has to see the
   message while it is still only in NewHead.

TODO: rewrite onto Python SDK TopicClient.reset_offset when it exists. Drop the
bundled ydb CLI after that.
"""
import concurrent.futures
import datetime
import logging
import os
import random
import stat
import subprocess
import tempfile
import threading
import time
import traceback
import uuid

from library.python import resource
import ydb

logger = logging.getLogger("YdbTopicResetOffsetWorkload")

SMALL_SIZE = 256
MEDIUM_SIZE = 64 * 1024
MEGABYTE = 1024 * 1024
# PQ compactifies Head into a body blob at this size (THead / MAX_BLOB_SIZE).
MAX_PQ_BLOB_SIZE = 8 * MEGABYTE
RESET_KINDS = ("earliest", "latest", "ts_before", "ts_in_range", "ts_after", "ts_inflight")
# These rewinds leave at least one readable message, so the consumer must ack a commit afterwards.
READABLE_KINDS = ("earliest", "ts_before", "ts_in_range", "ts_inflight")
WRITER_PAUSE_KINDS = ("latest", "ts_after", "ts_in_range", "ts_inflight")
END_OFFSET = object()
VERIFY_SECONDS = 15
WRITE_ACK_TIMEOUT = 5
# Statuses that may clear on the next attempt. Anything else fails the run immediately.
TRANSIENT_RESET_MARKERS = (
    "OVERLOADED",
    "UNAVAILABLE",
    "TIMEOUT",
    "DEADLINE",
    "too big inflight",
    "RESOURCE_EXHAUSTED",
    "TRANSPORT",
    "ECONNRESET",
    "Connection refused",
)


class Workload:
    def __init__(
        self,
        endpoint,
        database,
        duration,
        writers=1,
        consumers=2,
        readers_per_consumer=1,
        partitions=10,
        messages_per_partition=1000,
        large_message_bytes=10 * MEGABYTE,
    ):
        self.endpoint = endpoint
        self.database = database
        self.duration = int(duration)
        self.live_writers = writers
        self.consumers = [f"consumer-{i}" for i in range(consumers)]
        self.readers_per_consumer = readers_per_consumer
        self.partitions = int(partitions)
        self.messages_per_partition = int(messages_per_partition)
        self.large_message_bytes = int(large_message_bytes)
        self.topic_name = f"reset_offset_{uuid.uuid1()}".replace("-", "_")
        self.driver = ydb.Driver(ydb.DriverConfig(endpoint, database))
        self.stop = threading.Event()
        self.writer_pause = threading.Event()
        self.writer_lock = threading.Lock()
        self.writer_pause_gens = 0
        self.writer_pause_mu = threading.Lock()
        self.reader_pause = {name: threading.Event() for name in self.consumers}
        self.ack_needed = {name: threading.Event() for name in self.consumers}
        self.consumer_locks = {name: threading.Lock() for name in self.consumers}
        self.reader_sessions = {name: 0 for name in self.consumers}
        self.reader_session_mu = threading.Lock()
        self.started_at = 0.0
        self.first_write_ts = 0.0
        self.last_write_ts = 0.0
        self.partition_first_ts = [0.0] * self.partitions
        self.partition_last_ts = [0.0] * self.partitions
        self.written_at = {partition_id: {} for partition_id in range(self.partitions)}
        self.scan_consumer = "timestamp-scan"
        self.errors = []
        self.errors_lock = threading.Lock()
        self.stats_lock = threading.Lock()
        self.stats = {
            "written": 0,
            "preloaded": 0,
            "read_commits": 0,
            "reset_ok": {name: {kind: 0 for kind in RESET_KINDS} for name in self.consumers},
            "reset_fail": {name: {kind: 0 for kind in RESET_KINDS} for name in self.consumers},
            "ack_commits": {name: 0 for name in self.consumers},
            "reader_reconnects": 0,
        }
        self.inflight_lock = threading.Lock()
        self.inflight_checks = 0
        self.unresolved_mu = threading.Lock()
        self.unresolved_writes = 0
        self.last_live_write_ts = 0.0
        self._large_payload = bytes(max(self.large_message_bytes, 1))
        self._unpack_resource("ydb_cli")

    def __enter__(self):
        self.driver.wait(timeout=60)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.stop.set()
        self.writer_pause.clear()
        for pause in self.reader_pause.values():
            pause.clear()
        try:
            self.driver.topic_client.drop_topic(self.topic_name)
        except Exception as e:
            logger.warning("drop_topic failed: %s", e)
        self.driver.stop()
        self.tempdir.cleanup()

    def _unpack_resource(self, name):
        self.tempdir = tempfile.TemporaryDirectory(dir=os.getcwd())
        self.working_dir = os.path.join(self.tempdir.name, "topic_reset_offset_ydb_cli")
        os.makedirs(self.working_dir, exist_ok=True)
        path_to_unpack = os.path.join(self.working_dir, name)
        with open(path_to_unpack, "wb") as f:
            f.write(resource.find(name))
        st = os.stat(path_to_unpack)
        os.chmod(path_to_unpack, st.st_mode | stat.S_IEXEC)
        self.cli_path = path_to_unpack

    def _inc(self, *keys, amount=1):
        with self.stats_lock:
            cur = self.stats
            for key in keys[:-1]:
                cur = cur[key]
            cur[keys[-1]] += amount

    def _add_error(self, where, exc):
        text = f"{where}: {exc}\n{traceback.format_exc()}"
        logger.exception("%s", where)
        with self.errors_lock:
            self.errors.append(text)

    def _create_topic(self):
        # TSchemeShard::MaxPQWriteSpeedPerPartition is 50 MiB/s.
        speed = 50 * MEGABYTE
        self.driver.topic_client.create_topic(
            self.topic_name,
            min_active_partitions=self.partitions,
            max_active_partitions=self.partitions,
            consumers=list(self.consumers) + [self.scan_consumer],
            partition_write_speed_bytes_per_second=speed,
            partition_write_burst_bytes=max(speed, 2 * self.large_message_bytes),
        )

    def _large_indices(self):
        n = self.messages_per_partition
        if n < 2:
            return {0} if n else set()
        if self.large_message_bytes >= 4 * MEGABYTE:
            # One 8+ MiB message already compactifies into several PQ blobs.
            return {n // 2}
        # Small "large" messages (sanitizer): several of them to exceed 8 MiB.
        return {max(0, n // 4), n // 2, min(n - 1, (3 * n) // 4)}

    def _message_size(self, index):
        if index in self._large_indices():
            return self.large_message_bytes
        if index > 0 and index % 100 == 0:
            return min(MEGABYTE, self.large_message_bytes)
        if index % 20 == 0:
            return min(MEDIUM_SIZE, self.large_message_bytes)
        return SMALL_SIZE

    def _payload(self, size, seq):
        if size >= MEDIUM_SIZE:
            return self._large_payload[:size]
        return f"{seq}".encode().ljust(size, b"x")

    def _reader_running(self, consumer):
        # A rewind that still needs an acknowledged commit keeps its reader alive
        # after --duration so shutdown cannot skip that check.
        return not self.stop.is_set() or self.ack_needed[consumer].is_set()

    def _wait_while_paused(self, pause, consumer=None):
        while pause.is_set():
            if self.stop.is_set() and not (consumer and self.ack_needed[consumer].is_set()):
                return
            time.sleep(0.05)

    def _add_reader_session(self, consumer):
        with self.reader_session_mu:
            self.reader_sessions[consumer] += 1

    def _drop_reader_session(self, consumer):
        with self.reader_session_mu:
            self.reader_sessions[consumer] = max(0, self.reader_sessions[consumer] - 1)

    def _wait_readers_released(self, consumer, timeout=5):
        # Paused readers must drop their sessions so the ack reader can take every
        # partition. A leftover ts_inflight message sits on one partition only.
        # Require a short idle stretch: a reader may still be opening a session
        # after it already left the pause wait.
        deadline = time.time() + timeout
        stable_since = None
        while time.time() < deadline:
            with self.reader_session_mu:
                idle = self.reader_sessions[consumer] == 0
            if idle:
                if stable_since is None:
                    stable_since = time.time()
                elif time.time() - stable_since >= 0.2:
                    return
            else:
                stable_since = None
            time.sleep(0.05)
        raise AssertionError(f"readers of {consumer} still hold sessions during reset")

    def _close_quietly(self, session, **close_kwargs):
        if session is None:
            return

        def close():
            try:
                session.close(**close_kwargs)
            except Exception:
                pass

        closer = threading.Thread(target=close, name="session-close", daemon=True)
        closer.start()
        closer.join(timeout=2)

    def _preload_partition(self, partition_id):
        producer_id = f"preload-{partition_id}"
        writer = None
        written = 0
        first_ts = last_ts = 0.0
        wave_bytes = 0
        pace = max(3, self.messages_per_partition // 5)
        stride = max(1, pace // max(self.partitions, 1))
        gap_base = 1 + partition_id * stride
        try:
            # Start partitions at different wall times so one FROM_WRITTEN_AT
            # timestamp maps to different offsets.
            time.sleep(0.2 * partition_id)
            writer = self.driver.topic_client.writer(
                self.topic_name,
                producer_id=producer_id,
                partition_id=partition_id,
                codec=ydb.TopicCodec.RAW,
            )
            for index in range(self.messages_per_partition):
                size = self._message_size(index)
                # Sleep on a per-partition schedule, and after enough data that
                # Head is likely to compactify into another body blob.
                need_gap = index >= gap_base and (index - gap_base) % pace == 0
                if index > 0 and (need_gap or wave_bytes >= MAX_PQ_BLOB_SIZE):
                    time.sleep(2)
                    wave_bytes = 0
                timeout = 120 if size >= MEGABYTE else 10
                t_before = time.time()
                writer.write_with_ack(
                    ydb.TopicWriterMessage(self._payload(size, f"{partition_id}-{index}")),
                    timeout=timeout,
                )
                t_after = time.time()
                if first_ts == 0.0:
                    first_ts = t_before
                last_ts = t_after
                wave_bytes += size
                written += 1
                self._inc("written")
                self._inc("preloaded")
        finally:
            self._close_quietly(writer, flush=True, timeout=30)
        self.partition_first_ts[partition_id] = first_ts
        self.partition_last_ts[partition_id] = last_ts
        logger.info(
            "preloaded partition %s messages=%s first_ts=%.3f last_ts=%.3f",
            partition_id, written, first_ts, last_ts,
        )
        return written

    def _assert_preload_visible(self):
        # Do not use store_size_bytes as a blob-count proxy: UserDataSize() is 0
        # until CompactionBlobEncoder has more than one body blob (~16 MiB).
        # Sanitizer preload writes ~9 MiB, so that metric stays 0 after compactify.
        deadline = time.time() + 15
        problems = ["describe not received"]
        while time.time() < deadline:
            desc = self.driver.topic_client.describe_topic(self.topic_name, include_stats=True)
            problems = []
            for partition in desc.partitions:
                stats = partition.partition_stats
                if stats is None:
                    problems.append(f"partition={partition.partition_id} has no stats")
                    continue
                logger.info(
                    "partition %s store_size=%s start=%s end=%s",
                    partition.partition_id, stats.store_size_bytes, stats.partition_start, stats.partition_end,
                )
                if stats.partition_end - stats.partition_start < 2:
                    problems.append(
                        f"partition={partition.partition_id} has fewer than 2 messages "
                        f"start={stats.partition_start} end={stats.partition_end}"
                    )
            if not problems:
                return
            time.sleep(0.5)
        raise AssertionError(
            "preload is not visible in describe_topic: " + "; ".join(problems)
        )

    def _preload(self):
        self.first_write_ts = time.time()
        logger.info(
            "preload start partitions=%s messages_per_partition=%s large=%s",
            self.partitions,
            self.messages_per_partition,
            self.large_message_bytes,
        )
        with concurrent.futures.ThreadPoolExecutor(max_workers=self.partitions) as pool:
            futures = [pool.submit(self._preload_partition, partition_id) for partition_id in range(self.partitions)]
            for future in concurrent.futures.as_completed(futures):
                future.result()
        self.last_write_ts = time.time()
        logger.info(
            "preload done written=%s first_ts=%s last_ts=%s",
            self.stats["preloaded"],
            self.first_write_ts,
            self.last_write_ts,
        )
        self._assert_preload_visible()
        self._snapshot_written_at()

    def _written_at_epoch(self, written_at):
        if written_at.tzinfo is None:
            written_at = written_at.replace(tzinfo=datetime.timezone.utc)
        return written_at.timestamp()

    def _snapshot_partition(self, partition_id):
        selector = ydb.TopicReaderSelector(path=self.topic_name, partitions=[partition_id])
        reader = None
        stamps = {}
        deadline = time.time() + 120
        try:
            reader = self.driver.topic_client.reader(
                selector,
                consumer=self.scan_consumer,
                buffer_size_bytes=max(32 * MEGABYTE, 2 * self.large_message_bytes),
            )
            while len(stamps) < self.messages_per_partition:
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise AssertionError(
                        f"timed out reading written_at for partition {partition_id}: "
                        f"got {len(stamps)} of {self.messages_per_partition}"
                    )
                try:
                    batch = reader.receive_batch(max_messages=8, timeout=min(5.0, remaining))
                except (TimeoutError, concurrent.futures.TimeoutError):
                    continue
                if batch is None:
                    continue
                for message in batch.messages:
                    stamps[message.offset] = self._written_at_epoch(message.written_at)
        finally:
            self._close_quietly(reader, flush=False, timeout=1)
        missing = [offset for offset in range(self.messages_per_partition) if offset not in stamps]
        if missing:
            raise AssertionError(
                f"partition {partition_id} is missing written_at for offsets {missing[:8]}"
            )
        return stamps

    def _snapshot_written_at(self):
        logger.info("snapshot written_at partitions=%s", self.partitions)
        for partition_id in range(self.partitions):
            stamps = self._snapshot_partition(partition_id)
            self.written_at[partition_id] = stamps
            self.partition_first_ts[partition_id] = stamps[0]
            self.partition_last_ts[partition_id] = stamps[self.messages_per_partition - 1]
            logger.info(
                "written_at partition %s first=%.3f last=%.3f",
                partition_id,
                self.partition_first_ts[partition_id],
                self.partition_last_ts[partition_id],
            )

    def _write_loop(self, writer_id):
        producer_id = f"live-{writer_id}"
        seqno = 0
        while not self.stop.is_set():
            writer = None
            try:
                writer = self.driver.topic_client.writer(
                    self.topic_name,
                    producer_id=producer_id,
                    codec=ydb.TopicCodec.RAW,
                )
                while not self.stop.is_set():
                    self._wait_while_paused(self.writer_pause)
                    if self.stop.is_set():
                        return
                    with self.writer_lock:
                        if self.writer_pause.is_set() or self.stop.is_set():
                            continue
                        seqno += 1
                        # A timeout releases this lock while the RPC can still be appended.
                        # The write stays unresolved until a stable-end reset sees the end stop moving.
                        self._begin_unresolved_write()
                        writer.write_with_ack(
                            ydb.TopicWriterMessage(f"live-{writer_id}-{seqno}"),
                            timeout=WRITE_ACK_TIMEOUT,
                        )
                        self._end_unresolved_write()
                        self.last_live_write_ts = time.time()
                    self._inc("written")
            except Exception as exc:
                if self.stop.is_set():
                    return
                logger.info("writer-%s reconnect after %s", writer_id, exc)
                time.sleep(0.1)
            finally:
                self._close_quietly(writer, flush=False, timeout=1)

    def _read_loop(self, consumer, session_id):
        name = f"reader-{consumer}-{session_id}"
        pause = self.reader_pause[consumer]
        consumer_lock = self.consumer_locks[consumer]
        while self._reader_running(consumer):
            # Drop the session for the whole pause. ResetOffset closes it anyway,
            # and a reconnect while paused would keep partitions away from the
            # fresh reader that has to ack a single leftover message.
            self._wait_while_paused(pause, consumer)
            if not self._reader_running(consumer):
                return
            reader = None
            held = False
            try:
                reader = self.driver.topic_client.reader(self.topic_name, consumer=consumer)
                self._add_reader_session(consumer)
                held = True
                if pause.is_set() or not self._reader_running(consumer):
                    continue
                while self._reader_running(consumer) and not pause.is_set():
                    # Wait outside the lock. A rewind that lands during the wait must not
                    # dequeue the first batch of the new session: MakeCommit requires the
                    # next range to start at the committed offset, and dropping that batch
                    # stalls the partition until another reset.
                    try:
                        reader.async_wait_message().result(timeout=0.2)
                    except (TimeoutError, concurrent.futures.TimeoutError):
                        continue
                    except ydb.TopicReaderPartitionExpiredError:
                        self._inc("reader_reconnects")
                        break
                    with consumer_lock:
                        if pause.is_set() or not self._reader_running(consumer):
                            break
                        try:
                            batch = reader.receive_batch(max_messages=32, timeout=0)
                        except TimeoutError:
                            continue
                        except ydb.TopicReaderPartitionExpiredError:
                            self._inc("reader_reconnects")
                            break
                        if batch is None:
                            continue
                        try:
                            reader.commit_with_ack(batch, timeout=WRITE_ACK_TIMEOUT)
                        except ydb.TopicReaderPartitionExpiredError:
                            self._inc("reader_reconnects")
                            break
                    self._inc("read_commits")
                    self._inc("ack_commits", consumer)
            except ydb.TopicReaderPartitionExpiredError:
                if not self._reader_running(consumer):
                    return
                self._inc("reader_reconnects")
                time.sleep(0.1)
            except Exception as exc:
                if not self._reader_running(consumer):
                    return
                logger.info("%s reconnect after %s", name, exc)
                self._inc("reader_reconnects")
                time.sleep(0.1)
            finally:
                self._close_quietly(reader, flush=False, timeout=1)
                if held:
                    self._drop_reader_session(consumer)

    def _format_ts(self, epoch):
        return str(int(epoch))

    def _preload_time_range(self):
        firsts = [ts for ts in self.partition_first_ts if ts]
        lasts = [ts for ts in self.partition_last_ts if ts]
        lo = min(firsts) if firsts else self.first_write_ts
        hi = max(lasts) if lasts else self.last_write_ts
        if hi <= lo:
            hi = self.last_write_ts if self.last_write_ts > lo else time.time()
        return lo, hi

    def _exact_offset(self, partition_id, cutoff):
        # First preload offset whose server written_at is at or after the cutoff.
        # None means a live write may already have landed at or after this cutoff.
        stamps = self.written_at[partition_id]
        for offset in range(self.messages_per_partition):
            if stamps[offset] >= cutoff:
                return offset
        if self.last_live_write_ts >= cutoff:
            return None
        return END_OFFSET

    def _pick_random_timestamp(self):
        lo, hi = self._preload_time_range()
        first = int(lo) + 1
        last = int(hi)
        if first > last:
            raise AssertionError(
                f"preload written_at range is too short for an in-range cutoff: {lo}..{hi}"
            )
        cutoff = random.randint(first, last)
        expected = {pid: self._exact_offset(pid, cutoff) for pid in range(self.partitions)}
        if not any(isinstance(value, int) for value in expected.values()):
            raise AssertionError(f"cutoff {cutoff} does not land inside any partition")
        logger.info(
            "FROM_WRITTEN_AT t_sec=%s expected=%s",
            cutoff,
            {pid: ("skip" if value is None else "end" if value is END_OFFSET else value) for pid, value in expected.items()},
        )
        return str(cutoff), expected

    def _position_for(self, kind):
        # Callers that pause writers invoke this only after the pause has settled.
        if kind == "earliest":
            return "earliest", {}
        if kind == "latest":
            return "latest", {}
        lo, _hi = self._preload_time_range()
        if kind == "ts_before":
            return self._format_ts(lo - 3600), {}
        if kind == "ts_after":
            # Strictly later than any write that has already been acknowledged.
            # A fixed preload+1h cutoff becomes an in-range timestamp once a long run crosses it.
            return str(int(time.time()) + 2), {}
        return self._pick_random_timestamp()

    def _expected_point(self, kind, partition_id, start, end, expected_map):
        if kind in ("earliest", "ts_before"):
            return start
        if kind in ("latest", "ts_after"):
            return end
        expected = expected_map.get(partition_id)
        if expected is None:
            return None
        if expected is END_OFFSET:
            return end
        return expected

    def _describe_consumer(self, consumer, timeout):
        # The public describe_consumer helper has no RPC deadline (the driver default is 600s).
        # Bound the call so a single describe cannot outlive verification or shutdown.
        from ydb._apis import TopicService
        from ydb._grpc.grpcwrapper import ydb_topic as topic_pb
        from ydb._grpc.grpcwrapper.ydb_topic_public_types import DescribeConsumerRequestParams
        from ydb._topic_common.common import create_result_wrapper

        timeout = max(0.05, float(timeout))
        request = DescribeConsumerRequestParams(
            path=self.topic_name,
            consumer=consumer,
            include_stats=True,
            include_location=False,
        )
        settings = ydb.BaseRequestSettings().with_timeout(timeout)
        result = self.driver.topic_client._driver(
            request.to_proto(),
            TopicService.Stub,
            TopicService.DescribeConsumer,
            create_result_wrapper(topic_pb.DescribeConsumerResult),
            settings=settings,
        )
        return result.to_public()

    def _consumer_offsets(self, consumer, timeout):
        desc = self._describe_consumer(consumer, timeout)
        states = {}
        for partition in desc.partitions:
            if partition.partition_stats is None or partition.partition_consumer_stats is None:
                continue
            states[partition.partition_id] = (
                partition.partition_stats.partition_start,
                partition.partition_stats.partition_end,
                partition.partition_consumer_stats.committed_offset,
            )
        return states

    def _offset_mismatches(self, kind, states, expected_map):
        mismatches = []
        checked = 0
        for partition_id in range(self.partitions):
            if partition_id not in states:
                mismatches.append(f"partition={partition_id} missing from describe")
                continue
            start, end, committed = states[partition_id]
            expected = self._expected_point(kind, partition_id, start, end, expected_map)
            if expected is None:
                continue
            checked += 1
            if committed != expected:
                mismatches.append(
                    f"partition={partition_id} committed={committed} expected={expected} "
                    f"start={start} end={end}"
                )
        if kind == "ts_in_range" and checked == 0 and not mismatches:
            mismatches.append("no partition had an exact written-at expectation")
        return mismatches

    def _wait_committed(self, kind, consumer, position, expected_map):
        deadline = time.time() + VERIFY_SECONDS
        last_states = {}
        mismatches = ["describe not received"]
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            try:
                last_states = self._consumer_offsets(consumer, timeout=remaining)
            except (ydb.DeadlineExceed, ydb.Timeout, TimeoutError):
                mismatches = ["describe timed out"]
                break
            mismatches = self._offset_mismatches(kind, last_states, expected_map)
            if not mismatches:
                logger.info(
                    "reset verified kind=%s consumer=%s position=%s partitions=%s",
                    kind, consumer, position, last_states,
                )
                return
            time.sleep(min(0.2, max(0.0, deadline - time.time())))
        raise AssertionError(
            f"reset did not apply kind={kind} consumer={consumer} position={position}: "
            + "; ".join(mismatches)
            + f" states={last_states}"
        )

    def _run_reset_cli(self, consumer, position):
        # TODO: call Python SDK reset_offset here instead of spawning ydb CLI.
        cmd = [
            self.cli_path,
            "--endpoint", self.endpoint,
            "--database", self.database,
            "topic", "consumer", "offset", "reset",
            "--consumer", consumer,
            "--position", position,
            self.topic_name,
        ]
        proc = subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        deadline = time.time() + 60
        stdout = stderr = ""
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                proc.kill()
                try:
                    proc.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                return False, True, "timed out"
            try:
                stdout, stderr = proc.communicate(timeout=min(0.2, remaining))
                break
            except subprocess.TimeoutExpired:
                continue
        if proc.returncode == 0:
            return True, False, ""
        detail = (stderr or stdout or "")[-500:]
        transient = any(marker.lower() in detail.lower() for marker in TRANSIENT_RESET_MARKERS)
        return False, transient, f"rc={proc.returncode} {detail}"

    def _note_reset_failure(self, kind, consumer, position, transient, detail):
        self._inc("reset_fail", consumer, kind)
        logger.info(
            "reset %s consumer=%s position=%s transient=%s %s",
            kind, consumer, position, transient, detail,
        )
        if not transient:
            self._add_error(f"reset-{kind}-{consumer}", RuntimeError(detail))

    def _begin_unresolved_write(self):
        with self.unresolved_mu:
            self.unresolved_writes += 1

    def _end_unresolved_write(self):
        with self.unresolved_mu:
            self.unresolved_writes = max(0, self.unresolved_writes - 1)

    def _settle_unresolved_writes(self):
        with self.unresolved_mu:
            pending = self.unresolved_writes
        if pending <= 0:
            return
        # A timed-out write_with_ack may still be appended. Wait until partition ends
        # stay put, then drop the marker. Checking latest/ts_after before that reports
        # a false mismatch when the write lands after the reset.
        deadline = time.time() + WRITE_ACK_TIMEOUT + 2
        previous = None
        stable_since = None
        consumer = self.consumers[0]
        while time.time() < deadline:
            remaining = deadline - time.time()
            try:
                states = self._consumer_offsets(consumer, timeout=min(2.0, max(0.05, remaining)))
            except (ydb.DeadlineExceed, ydb.Timeout, TimeoutError):
                time.sleep(0.1)
                continue
            ends = tuple(states[pid][1] if pid in states else None for pid in range(self.partitions))
            if None in ends:
                time.sleep(0.1)
                continue
            if ends == previous:
                if stable_since is None:
                    stable_since = time.time()
                elif time.time() - stable_since >= 1.0:
                    with self.unresolved_mu:
                        self.unresolved_writes = 0
                    return
            else:
                previous = ends
                stable_since = None
            time.sleep(0.2)
        raise AssertionError("in-flight write did not settle before a stable-end reset")

    def _pause_writers(self):
        with self.writer_pause_mu:
            self.writer_pause_gens += 1
            self.writer_pause.set()
        self.writer_lock.acquire()
        try:
            self._settle_unresolved_writes()
        except Exception:
            self._unpause_writers()
            raise

    def _unpause_writers(self):
        self.writer_lock.release()
        with self.writer_pause_mu:
            self.writer_pause_gens -= 1
            if self.writer_pause_gens == 0:
                self.writer_pause.clear()

    def _enter_inflight_check(self):
        with self.inflight_lock:
            self.inflight_checks += 1

    def _exit_inflight_check(self):
        with self.inflight_lock:
            self.inflight_checks -= 1

    def _ack_one_batch(self, consumer):
        # Own reader, while the background readers of this consumer stay paused.
        # commit() only queues, so this waits until the server acks the offset.
        deadline = time.time() + 10
        reader = None
        try:
            reader = self.driver.topic_client.reader(
                self.topic_name,
                consumer=consumer,
                buffer_size_bytes=max(32 * MEGABYTE, 2 * self.large_message_bytes),
            )
            while time.time() < deadline:
                remaining = deadline - time.time()
                try:
                    batch = reader.receive_batch(max_messages=1, timeout=min(1.0, remaining))
                except (TimeoutError, concurrent.futures.TimeoutError):
                    continue
                except ydb.TopicReaderPartitionExpiredError:
                    self._inc("reader_reconnects")
                    self._close_quietly(reader, flush=False, timeout=1)
                    reader = self.driver.topic_client.reader(
                        self.topic_name,
                        consumer=consumer,
                        buffer_size_bytes=max(32 * MEGABYTE, 2 * self.large_message_bytes),
                    )
                    continue
                if not batch:
                    continue
                try:
                    reader.commit_with_ack(
                        batch, timeout=min(WRITE_ACK_TIMEOUT, max(0.05, deadline - time.time())),
                    )
                except (TimeoutError, concurrent.futures.TimeoutError, ydb.DeadlineExceed, ydb.Timeout):
                    continue
                except ydb.TopicReaderPartitionExpiredError:
                    # Reset closes sessions; retry on a fresh reader instead of failing the run.
                    self._inc("reader_reconnects")
                    self._close_quietly(reader, flush=False, timeout=1)
                    reader = self.driver.topic_client.reader(
                        self.topic_name,
                        consumer=consumer,
                        buffer_size_bytes=max(32 * MEGABYTE, 2 * self.large_message_bytes),
                    )
                    continue
                self._inc("read_commits")
                self._inc("ack_commits", consumer)
                return True
            return False
        finally:
            self._close_quietly(reader, flush=False, timeout=1)

    def _wait_next_second(self):
        # Settle has already finished. Step into the following second so every
        # acknowledged write has WriteTimestamp strictly below the cutoff.
        target = int(time.time()) + 1 + 0.05
        while time.time() < target:
            time.sleep(min(0.05, target - time.time()))
        return int(time.time())

    def _write_offset(self, result):
        if isinstance(result, list):
            if len(result) != 1:
                raise AssertionError(f"expected one write result, got {result!r}")
            result = result[0]
        offset = getattr(result, "offset", None)
        if offset is None:
            raise AssertionError(f"inflight write was not assigned an offset: {result!r}")
        return offset

    def _reset_inflight(self, consumer):
        # Writers are paused and their acks have settled. Send one more message and reset
        # to this second before that ack returns. If FROM_WRITTEN_AT ignores NewHead, the
        # tablet still counts the message in the accepted end and commits one past it.
        partition_id = 0
        cutoff = self._wait_next_second()
        before = self._consumer_offsets(consumer, timeout=5)
        previous_ends = {}
        for pid in range(self.partitions):
            if pid not in before:
                raise AssertionError(f"partition={pid} missing before inflight reset")
            previous_ends[pid] = before[pid][1]
        writer = self.driver.topic_client.writer(
            self.topic_name,
            producer_id=f"inflight-{consumer}-{uuid.uuid4().hex}",
            partition_id=partition_id,
            codec=ydb.TopicCodec.RAW,
        )
        try:
            payload = bytes(min(MEGABYTE, max(self.large_message_bytes, 1)))
            pending = writer.async_write_with_ack(ydb.TopicWriterMessage(payload))
            position = str(cutoff)
            ok, transient, detail = self._run_reset_cli(consumer, position)
            try:
                offset = self._write_offset(pending.result(timeout=30))
            except Exception as exc:
                if ok:
                    raise
                logger.info("inflight write failed after reset error: %s", exc)
                self._note_reset_failure("ts_inflight", consumer, position, transient, detail)
                return "retry" if transient else None
            self.last_live_write_ts = max(self.last_live_write_ts, time.time())
            if not ok:
                self._note_reset_failure("ts_inflight", consumer, position, transient, detail)
                return "retry" if transient else None
            if offset != previous_ends[partition_id]:
                raise AssertionError(
                    f"inflight write offset {offset} != pre-reset end {previous_ends[partition_id]}"
                )
            self._enter_inflight_check()
            try:
                self._wait_inflight_committed(consumer, partition_id, offset, previous_ends, position)
            finally:
                self._exit_inflight_check()
            return "ok"
        finally:
            self._close_quietly(writer, flush=False, timeout=1)

    def _wait_inflight_committed(self, consumer, partition_id, message_offset, previous_ends, position):
        deadline = time.time() + VERIFY_SECONDS
        last_states = {}
        mismatches = ["describe not received"]
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                break
            try:
                last_states = self._consumer_offsets(consumer, timeout=remaining)
            except (ydb.DeadlineExceed, ydb.Timeout, TimeoutError):
                mismatches = ["describe timed out"]
                break
            mismatches = []
            for pid in range(self.partitions):
                if pid not in last_states:
                    mismatches.append(f"partition={pid} missing from describe")
                    continue
                _start, end, committed = last_states[pid]
                expected = message_offset if pid == partition_id else previous_ends[pid]
                if committed != expected:
                    mismatches.append(
                        f"partition={pid} committed={committed} expected={expected} "
                        f"end={end} previous_end={previous_ends[pid]}"
                    )
            if not mismatches:
                logger.info(
                    "reset verified kind=ts_inflight consumer=%s position=%s offset=%s",
                    consumer, position, message_offset,
                )
                return
            time.sleep(min(0.2, max(0.0, deadline - time.time())))
        raise AssertionError(
            f"inflight reset did not apply consumer={consumer} position={position} "
            f"offset={message_offset}: " + "; ".join(mismatches) + f" states={last_states}"
        )

    def _reset_and_verify(self, kind, consumer, respect_stop=True):
        if respect_stop and self.stop.is_set():
            return
        pause_writers = kind in WRITER_PAUSE_KINDS
        reader_pause = self.reader_pause[consumer]
        reader_pause.set()
        paused = False
        try:
            self._wait_readers_released(consumer)
            if pause_writers:
                self._pause_writers()
                paused = True
            needs_ack = False
            with self.consumer_locks[consumer]:
                if kind == "ts_inflight":
                    outcome = self._reset_inflight(consumer)
                    if outcome != "ok":
                        return outcome
                    needs_ack = True
                else:
                    position, expected = self._position_for(kind)
                    ok, transient, detail = self._run_reset_cli(consumer, position)
                    if not ok:
                        self._note_reset_failure(kind, consumer, position, transient, detail)
                        return "retry" if transient else None
                    self._enter_inflight_check()
                    try:
                        self._wait_committed(kind, consumer, position, expected)
                    finally:
                        self._exit_inflight_check()
                    if kind == "ts_in_range":
                        needs_ack = any(isinstance(value, int) for value in expected.values())
                    else:
                        needs_ack = kind in READABLE_KINDS
            # Background readers stay paused: ResetOffset closes their sessions, and a
            # rewind onto a single leftover message is easy to miss until they reconnect.
            # A fresh reader commits from the offset describe_consumer just verified.
            if needs_ack:
                acked = self._ack_one_batch(consumer)
                if not acked:
                    raise AssertionError(f"no acknowledged commit after {kind} reset for {consumer}")
            self._inc("reset_ok", consumer, kind)
        except Exception as exc:
            self._inc("reset_fail", consumer, kind)
            self._add_error(f"reset-{kind}-{consumer}", exc)
        finally:
            if paused:
                self._unpause_writers()
            reader_pause.clear()

    def _reset_loop(self, consumer):
        # The first pass ignores the duration stop so every kind runs once per consumer.
        # The random tail is the stress overlap and ends with --duration.
        kinds = list(RESET_KINDS)
        try:
            if self.stop.wait(timeout=random.uniform(0.05, 0.3)):
                return
            for kind in kinds:
                for _attempt in range(3):
                    if self._reset_and_verify(kind, consumer, respect_stop=False) != "retry":
                        break
            random.shuffle(kinds)
            i = 0
            while not self.stop.wait(timeout=random.uniform(0.2, 0.6)):
                self._reset_and_verify(kinds[i % len(kinds)], consumer, respect_stop=True)
                i += 1
        except Exception as exc:
            self._add_error(f"reset-loop-{consumer}", exc)

    def _log_stats(self):
        with self.stats_lock:
            logger.info("stats %s", dict(self.stats))

    def loop(self):
        self._create_topic()
        self._preload()
        self.started_at = time.time()
        threads = []
        for i in range(self.live_writers):
            threads.append(threading.Thread(target=self._write_loop, args=(i,), name=f"write-{i}", daemon=True))
        for consumer in self.consumers:
            for session_id in range(self.readers_per_consumer):
                threads.append(threading.Thread(
                    target=self._read_loop,
                    args=(consumer, session_id),
                    name=f"read-{consumer}-{session_id}",
                    daemon=True,
                ))
        for consumer in self.consumers:
            threads.append(threading.Thread(
                target=self._reset_loop,
                args=(consumer,),
                name=f"reset-{consumer}",
                daemon=True,
            ))

        for thread in threads:
            thread.start()

        deadline = time.time() + self.duration
        while time.time() < deadline and not self.stop.is_set():
            time.sleep(min(5, max(0.0, deadline - time.time())))
            self._log_stats()

        self.stop.set()
        # Leave pauses set. _wait_while_paused returns once stop is set, and an in-progress
        # reset still needs writers quiet until it finishes verification.
        join_timeout = VERIFY_SECONDS + WRITE_ACK_TIMEOUT + 70
        for thread in threads:
            thread.join(timeout=join_timeout)
        stuck = [thread.name for thread in threads if thread.is_alive()]
        self._log_stats()

        with self.stats_lock:
            stats = {
                "written": self.stats["written"],
                "preloaded": self.stats["preloaded"],
                "read_commits": self.stats["read_commits"],
                "reset_ok": {name: dict(kinds) for name, kinds in self.stats["reset_ok"].items()},
                "reset_fail": {name: dict(kinds) for name, kinds in self.stats["reset_fail"].items()},
                "ack_commits": dict(self.stats["ack_commits"]),
                "reader_reconnects": self.stats["reader_reconnects"],
            }
        with self.inflight_lock:
            inflight_checks = self.inflight_checks

        expected_preloaded = self.partitions * self.messages_per_partition
        problems = []
        if self.errors:
            problems.append("worker failures:\n" + "\n\n".join(self.errors))
        if stats["preloaded"] < expected_preloaded:
            problems.append(f"preload incomplete: {stats['preloaded']} < {expected_preloaded}")
        if stats["read_commits"] == 0:
            problems.append("no acknowledged commits")
        if inflight_checks:
            problems.append(f"unfinished offset verification: {inflight_checks}")
        if stuck:
            problems.append(f"workers still running after stop: {stuck}")
        for consumer in self.consumers:
            for kind in RESET_KINDS:
                if stats["reset_ok"][consumer][kind] == 0:
                    problems.append(f"{consumer} has no successful reset to {kind}")
        if problems:
            raise AssertionError("\n".join(problems) + f"\nstats={stats}")
        logger.info("workload finished stats=%s", stats)
