import ctypes
import subprocess
import sys
import unittest
from contextlib import contextmanager

import yatest.common


SIMULATOR_DIR = "ydb/core/kqp/runtime/scheduler/ut/simulator"


class SimulatorCli:
    def __init__(self, path):
        self.path = path

    def run(self, commands, seed, *, quit=True):
        if quit:
            commands = (*commands, "quit")
        result = subprocess.run(
            [str(self.path), str(seed)],
            input="\n".join((*commands, "")),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=30,
        )
        if result.returncode:
            raise AssertionError(f"CLI exited with {result.returncode}:\n{result.stderr}")
        return result.stdout.splitlines()


class SimulatorApi:
    def __init__(self, path):
        self.lib = ctypes.CDLL(str(path))
        self.lib.kqp_sim_new.argtypes = [ctypes.c_ulonglong]
        self.lib.kqp_sim_new.restype = ctypes.c_void_p
        self.lib.kqp_sim_exec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        self.lib.kqp_sim_exec.restype = ctypes.c_char_p
        self.lib.kqp_sim_free.argtypes = [ctypes.c_void_p]
        self.lib.kqp_sim_free.restype = None

    @contextmanager
    def instance(self, seed):
        handle = self.lib.kqp_sim_new(seed)
        if not handle:
            raise AssertionError("kqp_sim_new returned a null handle")

        def execute(command):
            reply = self.lib.kqp_sim_exec(handle, command.encode())
            if reply is None:
                raise AssertionError(f"kqp_sim_exec returned null for {command!r}")
            return reply.decode()

        try:
            yield execute
        finally:
            self.lib.kqp_sim_free(handle)

    def run(self, commands, seed):
        with self.instance(seed) as execute:
            return [execute(command) for command in commands]


class TestSimulator(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if sys.platform == "win32":
            executable, library = "simulator.exe", "simulator_api.dll"
        elif sys.platform == "darwin":
            executable, library = "simulator", "libsimulator_api.dylib"
        else:
            executable, library = "simulator", "libsimulator_api.so"
        cls.cli = SimulatorCli(yatest.common.binary_path(f"{SIMULATOR_DIR}/{executable}"))
        cls.api = SimulatorApi(yatest.common.binary_path(f"{SIMULATOR_DIR}/api/{library}"))

    def compare_transports(self, commands, seed=17):
        cli = self.cli.run(commands, seed)
        api = self.api.run(commands, seed)
        self.assertEqual(len(cli), len(commands), cli)
        self.assertEqual(len(api), len(commands), api)
        for step, (command, cli_reply, api_reply) in enumerate(zip(commands, cli, api), 1):
            self.assertEqual(cli_reply, api_reply, f"step {step}: {command}")
        return cli

    def check_transcript(self, script):
        commands, expected = zip(*script)
        for step, (command, reply, pattern) in enumerate(
            zip(commands, self.compare_transports(commands), expected), 1
        ):
            with self.subTest(step=step, command=command):
                self.assertRegex(reply, rf"^(?:{pattern})$")

    def test_memory_quota(self):
        self.check_transcript(
            [
                ("limits 4 1000 20", "ok"),
                ("pool batch 500", "ok"),
                ("query 1 batch", "ok"),
                ("update", "ok"),
                ("avail 1", "400"),
                ("mem 1 401 1", "no"),
                ("avail 1", "400"),
                ("mem 1 400 1", "ok"),
                ("avail 1", "0"),
                ("mem 1 1 1", "no"),
                ("mem 1 100 0", "ok"),
                ("avail 1", "-100"),
                ("mem 1 1 0", "no"),
                ("state", r"ok batch:\d+:500:0"),
                ("update", "ok"),
                ("state", r"ok batch:\d+:500:500"),
                ("free 1 100", "ok"),
                ("limits 4 350", "ok"),
                ("avail 1", "-120"),
                ("mem 1 1 0", "no"),
                ("free 1 100", "ok"),
                ("avail 1", "-20"),
                ("free 1 300", "ok"),
                ("update", "ok"),
                ("avail 1", "280"),
                ("state", r"ok batch:\d+:350:0"),
                ("query_end 1", "ok"),
                ("avail 1", "error .*Unknown query 1.*"),
            ]
        )

    def test_throttle_and_wake(self):
        self.check_transcript(
            [
                ("limits 1 1000", "ok"),
                ("pool batch 500", "ok"),
                ("query 1 batch", "ok"),
                ("task 10 1", "ok"),
                ("task 20 1", "ok"),
                ("update", "ok"),
                ("start 10", "ok"),
                ("at 100", "ok"),
                ("start 20", r"delay [1-9]\d*"),
                ("at 300", "ok"),
                ("stop 10", r"ok \| 20"),
                ("at 299", "error .*clock goes back.*"),
                ("resumed 20 1", "ok"),
                ("start 20", "ok"),
                ("at 450", "ok"),
                ("stop 20", "ok"),
                ("task_end 10", "ok"),
                ("task_end 20", "ok"),
                ("query_end 1", "ok"),
            ]
        )

    def test_memory_demand_precedes_headroom(self):
        self.check_transcript([
            ("limits 1 600", "ok"), ("pool batch 600", "ok"),
            ("query 1 batch", "ok"), ("query 2 batch", "ok"),
            ("demand 1 500", "ok"), ("demand 2 100", "ok"), ("update", "ok"),
            ("avail 1", "500"), ("avail 2", "100"),
            ("demand 1 150", "ok"), ("demand 1 -1", "error .*nonnegative.*"),
            ("update", "ok"), ("avail 1", "325"), ("avail 2", "275"),
            ("query_end 2", "ok"), ("update", "ok"), ("avail 1", "600"),
        ])

    def test_memory_usage_floors_demand(self):
        self.check_transcript([
            ("limits 1 600", "ok"), ("pool batch 600", "ok"),
            ("query 1 batch", "ok"), ("update", "ok"),
            ("demand 1 10", "ok"), ("mem 1 400 0", "ok"),
            ("query 2 batch", "ok"), ("demand 2 600", "ok"), ("update", "ok"),
            # query 1 holds 400 -> effective demand is 400, so both queries split 600 as 300 / 300
            ("avail 1", "-100"), ("avail 2", "200"),
            ("free 1 350", "ok"), ("update", "ok"),
            # query 1 shrunk to 50 -> gets 50, query 2 gets 550
            ("avail 1", "0"), ("avail 2", "550"),
        ])

    def test_idle_pools_do_not_starve_active_headroom(self):
        self.check_transcript([
            ("limits 4 1000 20", "ok"),
            ("pool p0 1000", "ok"), ("pool p1 1000", "ok"), ("pool p2 1000", "ok"),
            ("pool p3 1000", "ok"), ("pool p4 1000", "ok"),
            ("query 1 p0", "ok"), ("demand 1 10", "ok"), ("update", "ok"),
            # Active p0 gets all 1000 instead of splitting headroom with 4 idle pools
            ("avail 1", "800"),
            ("mem 1 500 1", "ok"),
            ("avail 1", "300"),
            # Second active pool (small demand=10 -> inflated 13) splits remaining 362 headroom with p0 (inflated 625) -> 806 / 194
            ("query 2 p1", "ok"), ("demand 2 10", "ok"), ("update", "ok"),
            ("avail 1", "144"), ("avail 2", "155"),
            ("state", r"ok p0:\d+:806:500 p1:\d+:194:0 p2:\d+:0:0 p3:\d+:0:0 p4:\d+:0:0"),
            # When p1 demands 600, active pools split 500 / 500 while idle p2..p4 stay at 0
            # (query 2 stays isolated from p0's 500 usage and sees its full 80% * 500 = 400 elastic share)
            ("demand 2 600", "ok"), ("update", "ok"),
            ("avail 1", "-100"), ("avail 2", "400"),
            ("state", r"ok p0:\d+:500:500 p1:\d+:500:0 p2:\d+:0:0 p3:\d+:0:0 p4:\d+:0:0"),
            ("query_end 1", "ok"), ("query_end 2", "ok"), ("update", "ok"),
            # All pools idle -> leftover budget splits evenly across all 5 pools
            ("state", r"ok p0:\d+:200:0 p1:\d+:200:0 p2:\d+:200:0 p3:\d+:200:0 p4:\d+:200:0"),
        ])

    def test_cold_start_with_zero_pool_fair_share(self):
        self.check_transcript([
            ("limits 4 1000 20", "ok"),
            ("pool p0 1000", "ok"), ("pool p1 1000", "ok"), ("pool p_zero 0", "ok"),
            ("query 1 p0", "ok"), ("demand 1 10", "ok"), ("update", "ok"),
            # S3.1: idle p1 has MemoryFairShare=0 after B2, but gets MemoryStartShare=500 (elastic=400) -> cold start works before update
            ("query 2 p1", "ok"),
            ("avail 2", "400"),
            ("mem 2 50 0", "ok"),
            ("query_end 2", "ok"),
            # S3.2: saturated p0 (demand=1000, usage=200) -> cold start in p1 works before update
            ("demand 1 1000", "ok"), ("mem 1 200 0", "ok"), ("update", "ok"),
            ("query 3 p1", "ok"),
            ("avail 3", "400"),
            ("mem 3 50 0", "ok"),
            ("query_end 3", "ok"),
            # S3.3: saturated p0 + update ticks BEFORE q4 allocates -> initial demand 300 inflates leaf pool to 375 -> full 300 elastic share
            ("update", "ok"),
            ("query 4 p1 300", "ok"),
            ("update", "ok"),
            ("avail 4", "300"),
            ("mem 4 50 0", "ok"),
            ("query_end 4", "ok"),
            # S3.4: hard MemoryLimit=0 pool stays strictly refused
            ("query 5 p_zero", "ok"),
            ("avail 5", "0"),
            ("mem 5 1 0", "no"),
        ])

    def test_default_pool_queries_do_not_split_memory_share(self):
        self.check_transcript([
            ("limits 4 1000 20", "ok"),
            # Configured MemoryLimit=100 on default is ignored; queries share the full node limit
            ("pool default 100", "ok"),
            ("pool p1 1000", "ok"),
            ("query 1 default", "ok"),
            ("query 2 default", "ok"),
            ("query 3 p1", "ok"),
            ("demand 1 1000", "ok"),
            ("mem 1 200 0", "ok"),
            ("demand 3 100", "ok"),
            ("update", "ok"),
            # q1's huge demand does not starve q2; default queries share remaining node elastic budget (800 - 200 = 600),
            # while named p1 (share 800) gets its own 80% * 800 = 640 elastic share without double-charging default's 200
            ("avail 1", "600"),
            ("avail 2", "600"),
            ("avail 3", "640"),
            ("state", r"ok default:\d+:1000:200 p1:\d+:800:0"),
            ("mem 2 600 1", "ok"),
            ("mem 2 1 1", "no"),
            ("mem 2 200 0", "ok"),
            ("mem 2 1 0", "no"),
            ("free 2 800", "ok"),
            ("update", "ok"),
            ("state", r"ok default:\d+:1000:200 p1:\d+:800:0"),
        ])

    def test_default_pool_query_without_prior_pool_command(self):
        self.check_transcript([
            ("limits 4 1000 20", "ok"),
            ("query 2 missing", "error .*Pool not configured.*"),
            ("query 1 default 300", "ok"),
            ("qstate", r"ok 1:default:-1:-1:0:300:800"),
            ("avail 1", "800"),
            ("mem 1 200 0", "ok"),
            ("task 10 1", "ok"),
            ("update", "ok"),
            ("start 10", "ok"),
            ("state_full", r"ok root:1000:200:200:200 default:1:1000:1000:-1:200:200"),
            ("qstate", r"ok 1:default:-1:-1:200:0:600"),
            ("stop 10", "ok"),
            ("query_end 1", "ok"),
        ])

    def test_initial_demand_handoff_without_doubling_or_leak(self):
        self.check_transcript([
            ("limits 4 1000 20", "ok"),
            ("pool p1 500", "ok"),
            # 1. Explicit demand replaces InitialMemory cleanly (including demand=0).
            ("query 1 p1 400", "ok"),
            ("qstate", "ok 1:p1:500:500:0:400:400"),
            ("demand 1 250", "ok"),
            ("qstate", "ok 1:p1:500:500:0:250:400"),
            ("demand 1 0", "ok"),
            ("update", "ok"),
            ("state_full", r"ok root:1000:0:0:0 p1:4:500:500:500:0:0"),
            ("query_end 1", "ok"),
            # 2. First mandatory startup allocation releases InitialMemory automatically so declared_demand=0 does not leak.
            ("query 2 p1 400", "ok"),
            ("update", "ok"),
            ("state_full", r"ok root:1000:0:400:0 p1:4:500:500:500:0:400"),
            ("mem 2 50 0", "ok"),
            ("qstate", "ok 2:p1:500:500:50:0:350"),
            ("free 2 50", "ok"),
            ("update", "ok"),
            ("state_full", r"ok root:1000:0:0:0 p1:4:500:500:500:0:0"),
            ("query_end 2", "ok"),
            # 3. Failed mandatory startup allocation also drops InitialMemory.
            ("query 3 p1 400", "ok"),
            ("mem 3 600 0", "no"),
            ("qstate", "ok 3:p1:500:500:0:0:400"),
            ("query_end 3", "ok"),
        ])

    def test_query_end_releases_memory(self):
        self.check_transcript(
            [
                ("limits 1 500", "ok"),
                ("pool batch 500", "ok"),
                ("query 1 batch", "ok"),
                ("mem 1 500 0", "ok"),
                ("free 1 501", "error .*Cannot free 501 bytes: query holds 500.*"),
                ("free 1 -1", "error .*Bytes must be nonnegative.*"),
                ("avail 1", "0"),
                ("query_end 1", "ok"),
                ("query_end 1", "ok"),
                ("query 2 batch", "ok"),
                ("avail 2", "500"),
                ("mem 2 500 0", "ok"),
            ]
        )

    def test_query_end_stops_and_cleans_up_active_tasks(self):
        self.check_transcript(
            [
                ("limits 1 1000", "ok"),
                ("pool batch 1000", "ok"),
                ("query 1 batch", "ok"),
                ("query 2 batch", "ok"),
                ("task 10 1", "ok"),
                ("task 11 1", "ok"),
                ("task 20 2", "ok"),
                ("update", "ok"),
                ("start 10", "ok"),
                ("start 11", r"delay [1-9]\d*"),
                ("start 20", r"delay [1-9]\d*"),
                # Ending query 1 cancels its throttled task 11 first, then stops executing task 10,
                # waking query 2's waiting task 20 (and not task 11).
                ("query_end 1", r"ok \| 20"),
                ("stop 10", "error .*Unknown task 10.*"),
                ("stop 11", "error .*Unknown task 11.*"),
                ("resumed 20 1", "ok"),
                ("start 20", "ok"),
                ("task 10 2", "ok"),
                ("stop 20", "ok"),
                ("query_end 2", "ok"),
            ]
        )

    def test_invalid_commands_leave_state_unchanged(self):
        self.check_transcript(
            [
                ("limits 1 1000", "ok"),
                ("pool first 500", "ok"),
                ("pool second 400", "ok"),
                ("query 1 first invalid", "error .*"),
                ("query 1 second", "ok"),
                ("limits 1 1000 101", "error .*MandatoryMemoryReservePercent should be in \\[0, 100\\].*"),
                ("query 2 first", "ok"),
                ("at -1", "error .*Timestamp must be nonnegative.*"),
                ("at 10", "ok"),
                ("task 10 1", "ok"),
                ("task 20 1", "ok"),
                ("query_end 2", "ok"),
                ("update", "ok"),
                ("start 10", "ok"),
                ("task 10 1", "error .*Task already exists 10.*"),
                ("start 20", r"delay [1-9]\d*"),
                ("stop 10", r"ok \| 20"),
                ("start 20", "ok"),
            ]
        )

    def test_eof_with_active_tasks(self):
        commands = [
            "limits 1 1000", "pool batch 500", "query 1 batch",
            "task 10 1", "task 20 1", "update", "start 10", "start 20",
        ]
        replies = self.compare_transports(commands)
        self.assertEqual(replies[:-1], ["ok"] * (len(commands) - 1))
        self.assertRegex(replies[-1], r"^delay [1-9]\d*$")
        self.assertEqual(self.cli.run(commands, 17, quit=False), replies)

    def test_seed_and_virtual_execution_time(self):
        def delays(duration, seed):
            commands = [
                "limits 1 1000", "pool batch 500", "query 1 batch",
                "task 10 1", "task 20 1", "update", "start 10",
                f"at {duration}", "stop 10", "start 10",
            ]
            replies = self.compare_transports(commands + ["start 20"] * 4, seed)
            self.assertEqual(replies[:len(commands)], ["ok"] * len(commands))
            result = replies[len(commands):]
            for reply in result:
                self.assertRegex(reply, r"^delay [1-9]\d*$")
            return [int(reply.split()[1]) for reply in result]

        first = delays(300, 17)
        self.assertEqual(delays(300, 17), first)
        self.assertNotEqual(delays(300, 23), first)
        # One CPU: a task that used 600 us more adds exactly 600 us to each delay.
        self.assertEqual(delays(900, 17), [delay + 600 for delay in first])

    def test_api_handles_are_isolated(self):
        with self.api.instance(17) as first, self.api.instance(17) as second:
            self.assertEqual(first("limits 1 1000"), "ok")
            self.assertEqual(first("pool batch 500"), "ok")
            self.assertEqual(first("query 1 batch"), "ok")
            self.assertEqual(first("at 100"), "ok")
            self.assertEqual(second("at 50"), "ok")
            self.assertRegex(second("avail 1"), "^error .*Unknown query 1.*$")
            self.assertEqual(first("avail 1"), "500")

    def test_extended_protocol_pool_attrs_default_mem_force_and_states(self):
        self.check_transcript(
            [
                ("limits 10 1000 20", "ok"),
                # Weighted pools with CPU limit & guarantee
                ("pool heavy 1000 3.0 8 2", "ok"),
                ("pool light 1000 1.0 4 1", "ok"),
                ("query 1 heavy", "ok"),
                ("query 2 light", "ok"),
                ("demand 1 1000", "ok"),
                ("demand 2 1000", "ok"),
                # Pool-level default memory consumer without TQuery
                ("default_mem 10", "ok"),
                ("mem 10 200 0", "ok"),
                ("update", "ok"),
                # Remaining 800 split 3:1 -> heavy=600, light=200
                (
                    "state_full",
                    r"ok root:1000:200:2200:200 heavy:8:600:600:600:0:1000 light:2:200:200:200:0:1000 default:0:1000:1000:-1:200:200",
                ),
                (
                    "qstate",
                    "ok 1:heavy:600:600:0:1000:480 2:light:200:200:0:1000:160 10:default:-1:-1:200:0:600",
                ),
                # force_mem overshoots light pool's 200 share unconditionally -> negative avail on q2 (-90),
                # while heavy's reachable share is compressed from 600 to 1000 - 200 - 250 = 550 (80% -> 440)
                ("force_mem 2 250", "ok"),
                ("avail 2", "-90"),
                ("qstate", "ok 1:heavy:600:600:0:1000:440 2:light:200:200:250:1000:-90 10:default:-1:-1:200:0:400"),
                ("free 2 50", "ok"),
                ("query_end 10", "ok"),
                ("update", "ok"),
                ("state_full", r"ok root:1000:200:2000:0 heavy:7:750:750:750:0:1000 light:3:250:250:250:200:1000 default:0:1000:1000:-1:0:0"),
            ]
        )
