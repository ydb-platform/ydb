"""Discrete-event simulation engine over YDB's KQP Compute Scheduler C API.

Drives the real C++ TComputeScheduler (via ctypes to libsimulator_api) with a
deterministic virtual-time event queue (heapq), periodic UpdateFairShare ticks,
models for all 5 YDB/MKQL/DQ operator classes, and structured metrics collection.
"""

from __future__ import annotations

import ctypes
import heapq
import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional


MiB = 1024 * 1024
MS = 1_000
SEC = 1_000_000


def find_default_library() -> Path:
    """Locate the GN-built simulator API shared library relative to the repo."""
    here = Path(__file__).resolve()
    for parent in here.parents:
        candidates = [
            parent / "out/gn/libydb_core_kqp_runtime_scheduler_ut_simulator_api_api.so",
            parent / "out/gn/main/libydb_core_kqp_runtime_scheduler_ut_simulator_api_api.so",
            parent / "out/gn/libsimulator_api.so",
        ]
        for candidate in candidates:
            if candidate.exists():
                return candidate
    env_path = os.environ.get("KQP_SIMULATOR_API_LIB")
    if env_path and Path(env_path).exists():
        return Path(env_path)
    raise FileNotFoundError(
        "Could not locate libydb_core_kqp_runtime_scheduler_ut_simulator_api_api.so. "
        "Build //ydb/core/kqp/runtime/scheduler/ut/simulator/api:api or pass --lib."
    )


class SimClient:
    """Thin ctypes client around a single TSimulator instance with call counting."""

    def __init__(self, lib_path: Path | str, seed: int = 17):
        self.lib = ctypes.CDLL(str(lib_path))
        self.lib.kqp_sim_new.argtypes = [ctypes.c_ulonglong]
        self.lib.kqp_sim_new.restype = ctypes.c_void_p
        self.lib.kqp_sim_exec.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
        self.lib.kqp_sim_exec.restype = ctypes.c_char_p
        self.lib.kqp_sim_free.argtypes = [ctypes.c_void_p]
        self.lib.kqp_sim_free.restype = None

        self.handle = self.lib.kqp_sim_new(seed)
        if not self.handle:
            raise RuntimeError("kqp_sim_new returned null")

        self.scheduler_calls = 0
        self.call_counts: dict[str, int] = {}
        self.last_woken: list[int] = []

    def close(self) -> None:
        if self.handle:
            self.lib.kqp_sim_free(self.handle)
            self.handle = None

    def __enter__(self) -> "SimClient":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def exec(self, command: str, *, count_call: bool = True) -> tuple[str, list[int]]:
        verb = command.split(" ", 1)[0]
        if count_call and verb in {
            "mem", "force_mem", "free", "demand", "avail", "start", "stop", "resumed",
        }:
            self.scheduler_calls += 1
            self.call_counts[verb] = self.call_counts.get(verb, 0) + 1

        raw = self.lib.kqp_sim_exec(self.handle, command.encode())
        if raw is None:
            raise RuntimeError(f"kqp_sim_exec returned null for {command!r}")
        reply = raw.decode()
        if reply.startswith("error "):
            raise RuntimeError(f"Simulator error on {command!r}: {reply}")

        woken: list[int] = []
        if " | " in reply:
            reply, woken_part = reply.split(" | ", 1)
            woken = [int(tok) for tok in woken_part.split()]
        self.last_woken = woken
        return reply, woken

    def limits(
        self,
        cpu: int,
        mem_bytes: int,
        mandatory_reserve_pct: Optional[float] = None,
    ) -> None:
        if mandatory_reserve_pct is not None:
            self.exec(f"limits {cpu} {mem_bytes} {mandatory_reserve_pct:g}", count_call=False)
        else:
            self.exec(f"limits {cpu} {mem_bytes}", count_call=False)

    def pool(
        self,
        pool_id: str,
        mem_limit: int = -1,
        weight: float = 1.0,
        cpu_limit: int = -1,
        cpu_guarantee: int = 0,
    ) -> None:
        self.exec(
            f"pool {pool_id} {mem_limit} {weight:g} {cpu_limit} {cpu_guarantee}",
            count_call=False,
        )

    def query(self, qid: int, pool_id: str, initial_demand: int = 0) -> None:
        self.exec(f"query {qid} {pool_id} {initial_demand}", count_call=False)

    def default_mem(self, qid: int) -> None:
        self.exec(f"default_mem {qid}", count_call=False)

    def query_end(self, qid: int) -> list[int]:
        _, woken = self.exec(f"query_end {qid}", count_call=False)
        return woken

    def task(self, tid: int, qid: int) -> None:
        self.exec(f"task {tid} {qid}", count_call=False)

    def task_end(self, tid: int) -> list[int]:
        _, woken = self.exec(f"task_end {tid}", count_call=False)
        return woken

    def at(self, time_us: int) -> None:
        self.exec(f"at {time_us}", count_call=False)

    def start(self, tid: int) -> tuple[Optional[int], list[int]]:
        reply, woken = self.exec(f"start {tid}")
        if reply == "ok":
            return None, woken
        assert reply.startswith("delay "), reply
        return int(reply.split()[1]), woken

    def stop(self, tid: int) -> list[int]:
        _, woken = self.exec(f"stop {tid}")
        return woken

    def resumed(self, tid: int, by_scheduler: bool) -> list[int]:
        _, woken = self.exec(f"resumed {tid} {1 if by_scheduler else 0}")
        return woken

    def mem(self, qid: int, bytes_: int, optional: bool) -> bool:
        reply, _ = self.exec(f"mem {qid} {bytes_} {1 if optional else 0}")
        return reply == "ok"

    def force_mem(self, qid: int, bytes_: int) -> None:
        self.exec(f"force_mem {qid} {bytes_}")

    def free(self, qid: int, bytes_: int) -> None:
        if bytes_ > 0:
            self.exec(f"free {qid} {bytes_}")

    def demand(self, qid: int, bytes_: int) -> None:
        self.exec(f"demand {qid} {bytes_}")

    def avail(self, qid: int) -> int:
        reply, _ = self.exec(f"avail {qid}")
        return int(reply)

    def update(self) -> list[int]:
        _, woken = self.exec("update", count_call=False)
        return woken

    def state_full(self) -> tuple[dict[str, int], dict[str, dict[str, int]]]:
        reply, _ = self.exec("state_full", count_call=False)
        parts = reply.split()[1:]
        root_fields = parts[0].split(":")
        assert root_fields[0] == "root"
        root = {
            "limit": int(root_fields[1]),
            "usage": int(root_fields[2]),
            "demand": int(root_fields[3]),
            "default_usage": int(root_fields[4]),
        }
        pools: dict[str, dict[str, int]] = {}
        for tok in parts[1:]:
            p = tok.split(":")
            pools[p[0]] = {
                "cpu_share": int(p[1]),
                "snap_mem_share": int(p[2]),
                "snap_start_share": int(p[3]),
                "live_mem_share": int(p[4]),
                "usage": int(p[5]),
                "demand": int(p[6]),
            }
        return root, pools

    def qstate(self) -> dict[int, dict[str, int | str]]:
        reply, _ = self.exec("qstate", count_call=False)
        out: dict[int, dict[str, int | str]] = {}
        for tok in reply.split()[1:]:
            p = tok.split(":")
            out[int(p[0])] = {
                "pool": p[1],
                "query_share": int(p[2]),
                "pool_share": int(p[3]),
                "usage": int(p[4]),
                "demand": int(p[5]),
                "avail": int(p[6]),
            }
        return out


@dataclass
class QueryOutcome:
    qid: int
    pool: str
    op_class: str  # noble_v2 | semi_noble | transport | bounded | negligent | default_pool
    start_us: int
    end_us: Optional[int] = None
    status: str = "running"  # running | completed | oom | timeout
    peak_usage: int = 0
    total_spill_count: int = 0
    total_spill_bytes: int = 0
    premature_spill_count: int = 0
    premature_spill_bytes: int = 0
    irreversible_spill: bool = False
    cpu_throttled_count: int = 0
    cpu_delay_us: int = 0
    spill_delay_us: int = 0
    work_done: int = 0
    work_total: int = 0


def _elastic_share(budget: int, reserve_pct: float) -> int:
    if budget <= 0 or reserve_pct <= 0.0:
        return budget
    if reserve_pct >= 100.0:
        return 0
    return min(budget, int(budget * (100.0 - reserve_pct) / 100.0))


def _inflate_for_reserve(demand: int, reserve_pct: float) -> int:
    if demand <= 0 or reserve_pct <= 0.0:
        return demand
    keep_ratio = (100.0 - reserve_pct) / 100.0
    if keep_ratio <= 0.0:
        return 1 << 62
    inflated = max(demand, math.ceil(demand / keep_ratio))
    while _elastic_share(inflated, reserve_pct) < demand:
        inflated += 1
    return inflated


def _weighted_max_min(budget: int, weights_and_caps: dict[object, tuple[float, int]]) -> dict[object, int]:
    """Oracle weighted max-min fair-share water-filling across active consumers."""
    alloc: dict[object, int] = {k: 0 for k in weights_and_caps}
    active = {k for k, (w, cap) in weights_and_caps.items() if w > 0 and cap > 0}
    rem = max(0, budget)
    while active and rem > 0:
        w_sum = sum(weights_and_caps[k][0] for k in active)
        if w_sum <= 0:
            break
        progressed = False
        capped_now: set[object] = set()
        shares: dict[object, int] = {}
        for k in active:
            w, cap = weights_and_caps[k]
            need = cap - alloc[k]
            raw = int(rem * (w / w_sum))
            if raw >= need:
                shares[k] = need
                capped_now.add(k)
            else:
                shares[k] = raw
        if capped_now:
            for k in capped_now:
                alloc[k] += shares[k]
                rem -= shares[k]
                progressed = True
            active -= capped_now
        else:
            # No consumer hit its cap: distribute remaining budget proportionally (+ rounding remainder).
            distributed = 0
            ordered = sorted(active, key=lambda x: str(x))
            for k in ordered:
                give = min(weights_and_caps[k][1] - alloc[k], shares[k])
                alloc[k] += give
                distributed += give
            rem -= distributed
            for k in ordered:
                if rem <= 0:
                    break
                if alloc[k] < weights_and_caps[k][1]:
                    alloc[k] += 1
                    rem -= 1
            break
        if not progressed:
            break
    return alloc


@dataclass
class Sample:
    time_us: int
    root: dict[str, int]
    pools: dict[str, dict[str, int]]
    queries: dict[int, dict[str, int | str]]


@dataclass
class ScenarioMetrics:
    name: str
    description: str
    oom_by_class: dict[str, tuple[int, int]]  # class -> (ooms, total)
    total_spill_count: int
    total_spill_bytes: int
    premature_spill_count: int
    premature_spill_bytes: int
    irreversible_spills: int
    convergence_time_ms: Optional[float]
    fairness_index: float
    avg_utilization: float
    peak_utilization: float
    scheduler_calls: int
    avg_completion_ms: float = 0.0
    timed_out_queries: int = 0
    extra: dict[str, object] = field(default_factory=dict)
    outcomes: dict[int, QueryOutcome] = field(default_factory=dict)

    def oom_rate(self, op_class: str) -> float:
        ooms, total = self.oom_by_class.get(op_class, (0, 0))
        return ooms / total if total else 0.0


class DiscreteEventSim:
    """Deterministic virtual-time discrete-event simulator over SimClient."""

    DEFAULT_MANDATORY_RESERVE_PCT: float = 20.0

    def __init__(
        self,
        lib_path: Path | str,
        *,
        total_cpu: int = 8,
        total_memory: int = 1000 * MiB,
        update_period_us: int = 100 * MS,
        mandatory_reserve_pct: Optional[float] = None,
        seed: int = 17,
    ):
        self.client = SimClient(lib_path, seed=seed)
        self.total_cpu = total_cpu
        self.total_memory = total_memory
        self.update_period_us = update_period_us
        self.mandatory_reserve_pct = (
            self.DEFAULT_MANDATORY_RESERVE_PCT if mandatory_reserve_pct is None else mandatory_reserve_pct
        )
        self.now_us = 0
        self._seq = 0
        self._heap: list[tuple[int, int, Callable[[], None]]] = []
        self._stop_us = 0
        self.pool_weights: dict[str, float] = {}
        self.pool_limits: dict[str, int] = {}
        self.active_agents: dict[int, "BaseQueryAgent"] = {}
        self.active_default_bursts: dict[int, int] = {}
        self.outcomes: dict[int, QueryOutcome] = {}
        self.samples: list[Sample] = []
        self._task_wake_handlers: dict[int, Callable[[], None]] = {}

        # Optional convergence watcher: (start_us, predicate, resolved_ms)
        self._conv_start_us: Optional[int] = None
        self._conv_pred: Optional[Callable[[Sample], bool]] = None
        self.convergence_time_ms: Optional[float] = None

        self.client.limits(
            total_cpu,
            total_memory,
            mandatory_reserve_pct=self.mandatory_reserve_pct,
        )

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> "DiscreteEventSim":
        return self

    def __exit__(self, *_exc) -> None:
        self.close()

    def add_pool(
        self,
        pool_id: str,
        *,
        mem_limit: int = -1,
        weight: float = 1.0,
        cpu_limit: int = -1,
        cpu_guarantee: int = 0,
    ) -> None:
        self.client.pool(pool_id, mem_limit, weight, cpu_limit, cpu_guarantee)
        if pool_id != "default":
            self.pool_weights[pool_id] = weight
            self.pool_limits[pool_id] = mem_limit

    def set_limits(self, cpu: int, mem_bytes: int) -> None:
        self.total_cpu = cpu
        self.total_memory = mem_bytes
        self.client.limits(cpu, mem_bytes)

    def schedule(self, at_us: int, fn: Callable[[], None]) -> None:
        assert at_us >= self.now_us, f"Cannot schedule in the past: {at_us} < {self.now_us}"
        self._seq += 1
        heapq.heappush(self._heap, (at_us, self._seq, fn))

    def schedule_after(self, delay_us: int, fn: Callable[[], None]) -> None:
        self.schedule(self.now_us + delay_us, fn)

    def watch_convergence(self, predicate: Callable[[Sample], bool]) -> None:
        self._conv_start_us = self.now_us
        self._conv_pred = predicate
        self.convergence_time_ms = None

    def register_task_wake(self, tid: int, handler: Callable[[], None]) -> None:
        self._task_wake_handlers[tid] = handler

    def unregister_task_wake(self, tid: int) -> None:
        self._task_wake_handlers.pop(tid, None)

    def dispatch_woken(self, woken: list[int]) -> None:
        for tid in woken:
            handler = self._task_wake_handlers.get(tid)
            if handler is not None:
                self.schedule(self.now_us, handler)

    def oracle_query_share(self, qid: int) -> int:
        """Independent oracle entitled fair-share ceiling for qid.

        Computes weighted max-min fair-share from active consumers' true physical
        working-set demands and configured pool weights/limits (rather than reading
        back the scheduler's own query_share output, avoiding Goodhart's Law).
        """
        target_agent = self.active_agents.get(qid)
        if target_agent is None:
            return 0

        default_usage = sum(self.active_default_bursts.values()) + sum(
            a.usage for a in self.active_agents.values() if a.pool == "default"
        )
        if target_agent.pool == "default":
            other_default = max(0, default_usage - target_agent.usage)
            return max(0, self.total_memory - other_default)

        named_budget = max(0, self.total_memory - default_usage)
        pools_to_agents: dict[str, list[BaseQueryAgent]] = {}
        for a in self.active_agents.values():
            if a.pool != "default":
                pools_to_agents.setdefault(a.pool, []).append(a)

        pool_specs: dict[object, tuple[float, int]] = {}
        for pid, agents in pools_to_agents.items():
            raw_limit = self.pool_limits.get(pid, -1)
            pool_limit = self.total_memory if raw_limit < 0 else min(self.total_memory, raw_limit)
            if pid == target_agent.pool:
                # Entitled ceiling for qid's pool when qid wants up to pool_limit.
                cap = pool_limit
            else:
                raw_demand = sum(a.oracle_demand for a in agents)
                cap = min(pool_limit, _inflate_for_reserve(raw_demand, self.mandatory_reserve_pct))
            pool_specs[pid] = (self.pool_weights.get(pid, 1.0), cap)

        pool_shares = _weighted_max_min(named_budget, pool_specs)
        my_pool_share = pool_shares.get(target_agent.pool, 0)

        query_specs: dict[object, tuple[float, int]] = {}
        for a in pools_to_agents.get(target_agent.pool, ()):
            q_cap = (
                my_pool_share
                if a.qid == qid
                else min(my_pool_share, _inflate_for_reserve(a.oracle_demand, self.mandatory_reserve_pct))
            )
            query_specs[a.qid] = (1.0, q_cap)
        return _weighted_max_min(my_pool_share, query_specs).get(qid, 0)

    def is_spill_premature(self, qid: int, elastic_pct: float, requested_bytes: int = 0) -> bool:
        """True if qid is forced to spill while within the elastic part of its oracle fair-share."""
        agent = self.active_agents.get(qid)
        if agent is None:
            return False
        oracle_share = self.oracle_query_share(qid)
        elastic_share = _elastic_share(oracle_share, 100.0 - elastic_pct)
        if requested_bytes > 0:
            return agent.usage + requested_bytes <= elastic_share
        return agent.usage < elastic_share

    def _periodic_update(self) -> None:
        woken = self.client.update()
        self.dispatch_woken(woken)
        root, pools = self.client.state_full()
        queries = self.client.qstate()
        sample = Sample(time_us=self.now_us, root=root, pools=pools, queries=queries)
        self.samples.append(sample)

        if self._conv_pred is not None and self.convergence_time_ms is None:
            if self._conv_pred(sample):
                assert self._conv_start_us is not None
                self.convergence_time_ms = (self.now_us - self._conv_start_us) / 1000.0

        next_us = self.now_us + self.update_period_us
        if next_us <= self._stop_us:
            self.schedule(next_us, self._periodic_update)

    def run(self, duration_us: int) -> None:
        self._stop_us = duration_us
        self.schedule(0, self._periodic_update)
        while self._heap:
            t_us, _, fn = heapq.heappop(self._heap)
            if t_us > duration_us:
                break
            if t_us > self.now_us:
                self.now_us = t_us
                self.client.at(t_us)
            fn()
        for out in self.outcomes.values():
            if out.status == "running":
                out.status = "timeout"
                out.end_us = self.now_us

    def summarize(
        self,
        name: str,
        description: str,
        *,
        fairness_window_us: Optional[tuple[int, int]] = None,
        extra: Optional[dict[str, object]] = None,
    ) -> ScenarioMetrics:
        oom_by_class: dict[str, tuple[int, int]] = {}
        total_spill_count = 0
        total_spill_bytes = 0
        premature_spill_count = 0
        premature_spill_bytes = 0
        irreversible_spills = 0

        completed_latencies_ms: list[float] = []
        timed_out_queries = 0

        for out in self.outcomes.values():
            ooms, total = oom_by_class.get(out.op_class, (0, 0))
            oom_by_class[out.op_class] = (ooms + (1 if out.status == "oom" else 0), total + 1)
            if out.status == "completed" and out.end_us is not None:
                completed_latencies_ms.append((out.end_us - out.start_us) / 1000.0)
            elif out.status == "timeout":
                timed_out_queries += 1
            total_spill_count += out.total_spill_count
            total_spill_bytes += out.total_spill_bytes
            premature_spill_count += out.premature_spill_count
            premature_spill_bytes += out.premature_spill_bytes
            if out.irreversible_spill:
                irreversible_spills += 1

        # Compute utilization and Jain's fairness across samples.
        util_samples: list[float] = []
        peak_util = 0.0
        jain_samples: list[float] = []

        for s in self.samples:
            lim = s.root["limit"]
            use = s.root["usage"]
            dem = s.root["demand"]
            if lim > 0:
                peak_util = max(peak_util, use / lim)
                target = min(lim, dem)
                if target > 0:
                    util_samples.append(min(1.0, use / target))

            if fairness_window_us is not None:
                lo, hi = fairness_window_us
                if not (lo <= s.time_us <= hi):
                    continue
            ratios: list[float] = []
            for pid, pinfo in s.pools.items():
                if pid == "default" or pid not in self.pool_weights:
                    continue
                if pinfo["usage"] > 0 or pinfo["demand"] > 0:
                    ratios.append(pinfo["usage"] / self.pool_weights[pid])
            if len(ratios) >= 2:
                sum_r = sum(ratios)
                sum_r2 = sum(r * r for r in ratios)
                if sum_r2 > 0:
                    jain_samples.append((sum_r * sum_r) / (len(ratios) * sum_r2))

        avg_util = sum(util_samples) / len(util_samples) if util_samples else 0.0
        fairness = sum(jain_samples) / len(jain_samples) if jain_samples else 1.0
        avg_completion_ms = (
            sum(completed_latencies_ms) / len(completed_latencies_ms)
            if completed_latencies_ms else 0.0
        )

        return ScenarioMetrics(
            name=name,
            description=description,
            oom_by_class=oom_by_class,
            total_spill_count=total_spill_count,
            total_spill_bytes=total_spill_bytes,
            premature_spill_count=premature_spill_count,
            premature_spill_bytes=premature_spill_bytes,
            irreversible_spills=irreversible_spills,
            convergence_time_ms=self.convergence_time_ms,
            fairness_index=fairness,
            avg_utilization=avg_util,
            peak_utilization=peak_util,
            scheduler_calls=self.client.scheduler_calls,
            avg_completion_ms=avg_completion_ms,
            timed_out_queries=timed_out_queries,
            extra=extra or {},
            outcomes=dict(self.outcomes),
        )


# ---------------------------------------------------------------------------
# Operator models (5 YDB/MKQL/DQ behavioral classes + default-pool traffic)
# ---------------------------------------------------------------------------


class BaseQueryAgent:
    """Common lifecycle helper for query-backed actors in the simulation."""

    # Effective NVMe spill write + read-back bandwidth used to charge virtual I/O time.
    DEFAULT_SPILL_BW_BYTES_PER_SEC = 2048 * MiB
    REACTIVE_RETRY_US = 10 * MS

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        pool: str,
        op_class: str,
        *,
        elastic_pct: Optional[float] = None,
        min_mem: int = 8 * MiB,
        initial_demand: int = 0,
        declared_demand: Optional[int] = None,
        work_steps: int = 40,
        step_period_us: int = 50 * MS,
        use_cpu_task: bool = False,
        cpu_quantum_us: int = 20 * MS,
        spill_bw_bytes_per_sec: int = DEFAULT_SPILL_BW_BYTES_PER_SEC,
    ):
        self.sim = sim
        self.qid = qid
        self.pool = pool
        self.op_class = op_class
        self.elastic_pct = (
            100.0 - sim.mandatory_reserve_pct if elastic_pct is None else elastic_pct
        )
        self.min_mem = min_mem
        self.initial_demand = initial_demand
        self.declared_demand = declared_demand if declared_demand is not None else initial_demand
        self.work_steps = work_steps
        self.step_period_us = step_period_us
        self.use_cpu_task = use_cpu_task
        self.cpu_quantum_us = cpu_quantum_us
        self.spill_bw_bytes_per_sec = spill_bw_bytes_per_sec

        self.usage = 0
        self.done_steps = 0
        self.alive = False
        self.tid = qid * 100 + 1
        self._task_throttled = False
        self._task_timer_seq = 0
        self._step_spill_delay_us = 0
        self.outcome: Optional[QueryOutcome] = None

    @property
    def oracle_demand(self) -> int:
        """True physical working-set demand of this operator (independent of declared_demand)."""
        return max(self.usage, self.min_mem, self.declared_demand)

    def start(self) -> None:
        self.alive = True
        self.outcome = QueryOutcome(
            qid=self.qid,
            pool=self.pool,
            op_class=self.op_class,
            start_us=self.sim.now_us,
            work_total=self.work_steps,
        )
        self.sim.outcomes[self.qid] = self.outcome
        self.sim.active_agents[self.qid] = self
        self.sim.client.query(self.qid, self.pool, self.initial_demand)
        if self.use_cpu_task:
            self.sim.client.task(self.tid, self.qid)
            self.sim.register_task_wake(self.tid, self._on_cpu_woken)

        # Initial minimal mandatory allocation + demand handoff (modeling QueryQuotaManager::AllocateTasks).
        if self.min_mem > 0:
            if not self.sim.client.mem(self.qid, self.min_mem, optional=False):
                self._fail_oom()
                return
            self.usage += self.min_mem
            self.outcome.peak_usage = max(self.outcome.peak_usage, self.usage)
        if self.declared_demand > 0:
            self.sim.client.demand(self.qid, self.declared_demand)
        elif self.min_mem == 0 and self.initial_demand > 0:
            self.sim.client.demand(self.qid, 0)

        self._schedule_next_work(self.step_period_us)

    def _schedule_next_work(self, delay_us: int) -> None:
        if not self.alive:
            return
        if self.use_cpu_task:
            self.sim.schedule_after(delay_us, self._try_run_cpu_step)
        else:
            self.sim.schedule_after(delay_us, self._run_step)

    def _try_run_cpu_step(self) -> None:
        if not self.alive:
            return
        delay, woken = self.sim.client.start(self.tid)
        self.sim.dispatch_woken(woken)
        if delay is None:
            self._task_throttled = False
            # Run one CPU quantum, then perform the memory step and stop execution.
            self.sim.schedule_after(self.cpu_quantum_us, self._finish_cpu_step)
        else:
            self._task_throttled = True
            assert self.outcome is not None
            self.outcome.cpu_throttled_count += 1
            self.outcome.cpu_delay_us += delay
            self._task_timer_seq += 1
            seq = self._task_timer_seq
            self.sim.schedule_after(delay, lambda: self._on_cpu_timer(seq))

    def _on_cpu_woken(self) -> None:
        if not self.alive or not self._task_throttled:
            return
        self._task_throttled = False
        self._task_timer_seq += 1
        woken = self.sim.client.resumed(self.tid, by_scheduler=True)
        self.sim.dispatch_woken(woken)
        self._try_run_cpu_step()

    def _on_cpu_timer(self, seq: int) -> None:
        if not self.alive or not self._task_throttled or seq != self._task_timer_seq:
            return
        self._task_throttled = False
        woken = self.sim.client.resumed(self.tid, by_scheduler=False)
        self.sim.dispatch_woken(woken)
        self._try_run_cpu_step()

    def _finish_cpu_step(self) -> None:
        if not self.alive:
            return
        woken = self.sim.client.stop(self.tid)
        self.sim.dispatch_woken(woken)
        self._run_step()

    def _run_step(self) -> None:
        if not self.alive:
            return
        if self.done_steps >= self.work_steps:
            self._complete()
            return
        self._step_spill_delay_us = 0
        progressed = self.on_step()
        if not self.alive:
            return
        assert self.outcome is not None
        if progressed:
            self.done_steps += 1
        self.outcome.work_done = self.done_steps
        self.outcome.peak_usage = max(self.outcome.peak_usage, self.usage)
        if self.done_steps >= self.work_steps:
            if self._step_spill_delay_us > 0:
                self.sim.schedule_after(self._step_spill_delay_us, self._complete)
            else:
                self._complete()
        elif progressed:
            self._schedule_next_work(self.step_period_us + self._step_spill_delay_us)
        else:
            # Pure reactive shrink / backpressure stall: costs virtual time without advancing input progress.
            self._schedule_next_work(max(self.REACTIVE_RETRY_US, self._step_spill_delay_us))

    def on_step(self) -> bool:
        raise NotImplementedError

    def _record_spill(self, spilled_bytes: int, *, premature: bool) -> None:
        assert self.outcome is not None
        self.outcome.total_spill_count += 1
        self.outcome.total_spill_bytes += spilled_bytes
        if premature:
            self.outcome.premature_spill_count += 1
            self.outcome.premature_spill_bytes += spilled_bytes
        if self.spill_bw_bytes_per_sec > 0 and spilled_bytes > 0:
            io_us = max(1 * MS, int(spilled_bytes * SEC / self.spill_bw_bytes_per_sec))
            self._step_spill_delay_us += io_us
            self.outcome.spill_delay_us += io_us

    def _free_mem(self, bytes_: int) -> int:
        actual = min(bytes_, max(0, self.usage - self.min_mem))
        if actual > 0:
            self.sim.client.free(self.qid, actual)
            self.usage -= actual
        return actual

    def _fail_oom(self) -> None:
        self.alive = False
        self.sim.active_agents.pop(self.qid, None)
        assert self.outcome is not None
        self.outcome.status = "oom"
        self.outcome.end_us = self.sim.now_us
        if self.use_cpu_task:
            self.sim.unregister_task_wake(self.tid)
        woken = self.sim.client.query_end(self.qid)
        self.sim.dispatch_woken(woken)
        self.usage = 0

    def _complete(self) -> None:
        if not self.alive:
            return
        self.alive = False
        self.sim.active_agents.pop(self.qid, None)
        assert self.outcome is not None
        self.outcome.status = "completed"
        self.outcome.end_us = self.sim.now_us
        if self.use_cpu_task:
            self.sim.unregister_task_wake(self.tid)
        woken = self.sim.client.query_end(self.qid)
        self.sim.dispatch_woken(woken)
        self.usage = 0


class NobleV2Query(BaseQueryAgent):
    """Class 1: Proactive quota-aware spiller (uses optional=True and obeys avail)."""

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        pool: str,
        *,
        chunk_bytes: int = 20 * MiB,
        target_bytes: int = 500 * MiB,
        spill_rate_bytes: int = 64 * MiB,
        **kwargs,
    ):
        super().__init__(sim, qid, pool, "noble_v2", **kwargs)
        self.chunk_bytes = chunk_bytes
        self.target_bytes = target_bytes
        self.spill_rate_bytes = spill_rate_bytes

    @property
    def oracle_demand(self) -> int:
        return max(self.usage, self.min_mem, self.target_bytes)

    def on_step(self) -> bool:
        avail = self.sim.client.avail(self.qid)
        if avail < 0 and self.usage > self.min_mem:
            premature = self.sim.is_spill_premature(self.qid, self.elastic_pct)
            to_free = min(self.spill_rate_bytes, -avail)
            freed = self._free_mem(to_free)
            if freed > 0:
                self._record_spill(freed, premature=premature)
            return False

        if self.usage < self.target_bytes:
            grow = min(self.chunk_bytes, self.target_bytes - self.usage)
            if self.sim.client.mem(self.qid, grow, optional=True):
                self.usage += grow
            else:
                # Could not grow in RAM -> spill this incoming chunk inline to disk.
                premature = self.sim.is_spill_premature(self.qid, self.elastic_pct, requested_bytes=grow)
                self._record_spill(grow, premature=premature)
        return True


class SemiNobleQuery(BaseQueryAgent):
    """Class 2: Reactive YellowZone / OOM-spiller (uses optional=False!).

    Models current prod operators (DqHashCombine, DqBlockHashJoin, GraceJoin):
    allocates mandatory memory, watches avail < 0 (YellowZone), and switches to
    spilling (either reversible batch flush or irreversible GraceJoin mode).
    """

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        pool: str,
        *,
        chunk_bytes: int = 20 * MiB,
        target_bytes: int = 500 * MiB,
        irreversible: bool = False,
        flush_fraction: float = 0.5,
        **kwargs,
    ):
        super().__init__(sim, qid, pool, "semi_noble", **kwargs)
        self.chunk_bytes = chunk_bytes
        self.target_bytes = target_bytes
        self.irreversible = irreversible
        self.flush_fraction = flush_fraction
        self.in_spilling_mode = False

    @property
    def oracle_demand(self) -> int:
        return max(self.usage, self.min_mem, self.target_bytes)

    def on_step(self) -> bool:
        if self.in_spilling_mode:
            # Already irreversibly spilling: every remaining step spills its chunk to disk.
            self._record_spill(self.chunk_bytes, premature=False)
            return True

        if self.usage < self.target_bytes:
            grow = min(self.chunk_bytes, self.target_bytes - self.usage)
            if self.sim.client.mem(self.qid, grow, optional=False):
                self.usage += grow
                # Prod TDqMemoryQuota updates YellowZone only inside DoRequestExtraMemory.
                if self.sim.client.avail(self.qid) < 0 and self.usage > self.min_mem:
                    self._trigger_spill()
                return True
            else:
                # Mandatory allocation refused -> try emergency spill, OOM if nothing to spill.
                if self.usage > self.min_mem:
                    self._trigger_spill()
                    return False
                self._fail_oom()
                return False
        return True

    def _trigger_spill(self) -> None:
        premature = self.sim.is_spill_premature(self.qid, self.elastic_pct)
        if self.irreversible:
            self.in_spilling_mode = True
            assert self.outcome is not None
            self.outcome.irreversible_spill = True
            freed = self._free_mem(self.usage - self.min_mem)
            self._record_spill(max(freed, self.chunk_bytes), premature=premature)
        else:
            to_free = max(self.chunk_bytes, int((self.usage - self.min_mem) * self.flush_fraction))
            freed = self._free_mem(to_free)
            self._record_spill(max(freed, self.chunk_bytes), premature=premature)


class TransportQuery(BaseQueryAgent):
    """Class 3: Streaming channel buffers modeling TChannelQuotaManager.

    Maintains prepaid quota in step_bytes increments, combines local prepaid
    AvailableQuota with scheduler availability, backpressures on combined
    avail < 0, and only returns excess steps when AvailableQuota exceeds
    free_threshold_steps * step_bytes + min_mem (10 * step + DataMemoryLimit).
    """

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        pool: str,
        *,
        step_bytes: int = 8 * MiB,
        max_inflight: int = 128 * MiB,
        cold_inflight: int = 16 * MiB,
        free_threshold_steps: int = 10,
        **kwargs,
    ):
        super().__init__(sim, qid, pool, "transport", **kwargs)
        self.step_bytes = step_bytes
        self.max_inflight = max_inflight
        self.cold_inflight = cold_inflight
        self.free_threshold_steps = free_threshold_steps
        self.inflight = self.min_mem
        self.backpressured_steps = 0

    @property
    def oracle_demand(self) -> int:
        return max(self.usage, self.min_mem, self.max_inflight)

    def _drain_excess_quota(self) -> None:
        threshold = self.free_threshold_steps * self.step_bytes + self.min_mem
        available_quota = self.usage - self.inflight
        while available_quota > threshold and self.usage - self.step_bytes >= self.min_mem:
            self.sim.client.free(self.qid, self.step_bytes)
            self.usage -= self.step_bytes
            available_quota -= self.step_bytes

    def on_step(self) -> bool:
        available_quota = max(0, self.usage - self.inflight)
        sched_avail = self.sim.client.avail(self.qid)
        combined_avail = sched_avail if sched_avail < 0 else available_quota + sched_avail
        if combined_avail < 0:
            self.backpressured_steps += 1
            if self.inflight > self.cold_inflight:
                self.inflight -= min(self.step_bytes, self.inflight - self.cold_inflight)
                self._drain_excess_quota()
            return False

        if self.inflight < self.max_inflight:
            grow = min(self.step_bytes, self.max_inflight - self.inflight)
            if self.inflight + grow > self.usage:
                deficit = self.inflight + grow - self.usage
                alloc = ((deficit + self.step_bytes - 1) // self.step_bytes) * self.step_bytes
                if self.sim.client.mem(self.qid, alloc, optional=False):
                    self.usage += alloc
                    self.inflight += grow
                else:
                    self.backpressured_steps += 1
                    return False
            else:
                self.inflight += grow
        return True


class BoundedBufferQuery(BaseQueryAgent):
    """Class 4: Self-bounded sawtooth flusher (grows to buffer_limit, flushes, repeats)."""

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        pool: str,
        *,
        chunk_bytes: int = 16 * MiB,
        buffer_limit: int = 64 * MiB,
        **kwargs,
    ):
        super().__init__(sim, qid, pool, "bounded", **kwargs)
        self.chunk_bytes = chunk_bytes
        self.buffer_limit = buffer_limit

    @property
    def oracle_demand(self) -> int:
        return max(self.usage, self.min_mem, self.buffer_limit)

    def on_step(self) -> bool:
        if self.usage + self.chunk_bytes > self.buffer_limit:
            self._free_mem(self.usage - self.min_mem)
            return True
        if self.sim.client.mem(self.qid, self.chunk_bytes, optional=False):
            self.usage += self.chunk_bytes
            return True
        self._fail_oom()
        return False


class NegligentQuery(BaseQueryAgent):
    """Class 5: Unspillable stateful operator (optional=False only, ignores avail < 0).

    Profiles:
      - "plateau": grows linearly to target_bytes, then holds until completion.
      - "linear": grows chunk_bytes every step until completion.
      - "rehash": exponential 2x jumps (RHHash / vector reserve spikes).
    """

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        pool: str,
        *,
        profile: str = "linear",
        chunk_bytes: int = 25 * MiB,
        target_bytes: int = 900 * MiB,
        rehash_every_steps: int = 6,
        force_spike: bool = False,
        **kwargs,
    ):
        super().__init__(sim, qid, pool, "negligent", **kwargs)
        self.profile = profile
        self.chunk_bytes = chunk_bytes
        self.target_bytes = target_bytes
        self.rehash_every_steps = rehash_every_steps
        self.force_spike = force_spike

    @property
    def oracle_demand(self) -> int:
        return max(self.usage, self.min_mem, self.target_bytes)

    def on_step(self) -> bool:
        if self.profile == "plateau":
            if self.usage >= self.target_bytes:
                return True
            grow = min(self.chunk_bytes, self.target_bytes - self.usage)
        elif self.profile == "rehash":
            if self.done_steps > 0 and self.done_steps % self.rehash_every_steps == 0:
                grow = min(self.usage, max(0, self.target_bytes - self.usage))
            else:
                grow = min(self.chunk_bytes // 4, max(0, self.target_bytes - self.usage))
        else:  # linear
            grow = min(self.chunk_bytes, max(0, self.target_bytes - self.usage))

        if grow <= 0:
            return True

        if self.force_spike:
            self.sim.client.force_mem(self.qid, grow)
            self.usage += grow
            return True
        if self.sim.client.mem(self.qid, grow, optional=False):
            self.usage += grow
            return True
        self._fail_oom()
        return False


class DefaultPoolBurst:
    """Pool-level default memory burst (without TQuery, matching prod default)."""

    def __init__(
        self,
        sim: DiscreteEventSim,
        qid: int,
        *,
        burst_bytes: int = 300 * MiB,
        hold_us: int = 500 * MS,
        elastic_pct: Optional[float] = None,
        use_query_node: bool = False,
    ):
        self.sim = sim
        self.qid = qid
        self.burst_bytes = burst_bytes
        self.hold_us = hold_us
        self.elastic_pct = (
            100.0 - sim.mandatory_reserve_pct if elastic_pct is None else elastic_pct
        )
        self.use_query_node = use_query_node

    def start(self) -> None:
        outcome = QueryOutcome(
            qid=self.qid,
            pool="default",
            op_class="default_pool",
            start_us=self.sim.now_us,
            work_total=1,
        )
        self.sim.outcomes[self.qid] = outcome
        if self.use_query_node:
            self.sim.client.query(self.qid, "default", 0)
        else:
            self.sim.client.default_mem(self.qid)

        if self.sim.client.mem(self.qid, self.burst_bytes, optional=False):
            outcome.peak_usage = self.burst_bytes
            self.sim.active_default_bursts[self.qid] = self.burst_bytes
            self.sim.schedule_after(self.hold_us, lambda: self._finish(outcome))
        else:
            outcome.status = "oom"
            outcome.end_us = self.sim.now_us
            self.sim.client.query_end(self.qid)

    def _finish(self, outcome: QueryOutcome) -> None:
        self.sim.active_default_bursts.pop(self.qid, None)
        outcome.status = "completed"
        outcome.work_done = 1
        outcome.end_us = self.sim.now_us
        self.sim.client.query_end(self.qid)
