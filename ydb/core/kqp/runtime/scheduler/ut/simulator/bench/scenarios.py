#!/usr/bin/env python3
"""Simulation scenarios (S1-S16) for the YDB KQP Compute Scheduler memory model.

Usage:
    python3 scenarios.py [--lib PATH] [--update-ms 100] [--reserve-pct 20] [--json out.json] [S1 S5 ...]
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Callable

from engine import (
    BaseQueryAgent,
    BoundedBufferQuery,
    DefaultPoolBurst,
    DiscreteEventSim,
    MS,
    MiB,
    NegligentQuery,
    NobleV2Query,
    QueryOutcome,
    SEC,
    Sample,
    ScenarioMetrics,
    SemiNobleQuery,
    TransportQuery,
    find_default_library,
)


def s1_growth_beyond_initial_demand(lib: Path, update_us: int) -> ScenarioMetrics:
    """S1: Query grows beyond small initial demand, then high-demand sibling arrives (B1)."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("p1", mem_limit=1000 * MiB)

        q1 = NobleV2Query(
            sim, 1, "p1",
            min_mem=8 * MiB, initial_demand=10 * MiB, declared_demand=10 * MiB,
            chunk_bytes=25 * MiB, target_bytes=450 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q2 = NobleV2Query(
            sim, 2, "p1",
            min_mem=8 * MiB, initial_demand=600 * MiB, declared_demand=600 * MiB,
            chunk_bytes=25 * MiB, target_bytes=500 * MiB,
            work_steps=40, step_period_us=50 * MS,
        )
        sim.schedule(0, q1.start)

        def arrive_q2() -> None:
            q2.start()
            sim.watch_convergence(
                lambda s: (
                    1 in s.queries and 2 in s.queries
                    and abs(int(s.queries[1]["query_share"]) - 400 * MiB) <= 60 * MiB
                    and int(s.queries[1]["query_share"]) >= 350 * MiB
                )
            )

        sim.schedule(1 * SEC, arrive_q2)
        sim.run(4500 * MS)

        q1_min_share = min(
            (int(s.queries[1]["query_share"]) for s in sim.samples if 1 in s.queries and 2 in s.queries),
            default=0,
        )
        return sim.summarize(
            "S1_growth_beyond_initial_demand",
            "Grown query (demand=10M, usage~450M) vs new sibling (demand=600M)",
            fairness_window_us=(1200 * MS, 2800 * MS),
            extra={"q1_min_share_MiB": round(q1_min_share / MiB, 1)},
        )


def s2_idle_pools_headroom(lib: Path, update_us: int) -> ScenarioMetrics:
    """S2: 10 pools (9 idle, 1 active) — active query must utilize node headroom (B2)."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        for i in range(10):
            sim.add_pool(f"p{i}", mem_limit=1000 * MiB)

        q1 = NobleV2Query(
            sim, 1, "p0",
            min_mem=8 * MiB, initial_demand=10 * MiB, declared_demand=10 * MiB,
            chunk_bytes=32 * MiB, target_bytes=750 * MiB,
            work_steps=50, step_period_us=40 * MS,
        )
        sim.schedule(0, q1.start)
        sim.watch_convergence(
            lambda s: "p0" in s.pools and s.pools["p0"]["snap_mem_share"] >= 950 * MiB
        )
        sim.run(2500 * MS)
        return sim.summarize(
            "S2_idle_pools_headroom",
            "10 pools (9 idle, 1 active Noble v2 wanting 750M on 1000M node)",
            extra={"q1_peak_MiB": round(sim.outcomes[1].peak_usage / MiB, 1)},
        )


def s3_cold_start_under_saturation(lib: Path, update_us: int) -> ScenarioMetrics:
    """S3: Pool A saturates demand=100% (usage=20%); cold-start query arrives in idle Pool B (B3)."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pA", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pB", mem_limit=1000 * MiB, weight=1.0)

        q1 = NobleV2Query(
            sim, 1, "pA",
            min_mem=8 * MiB, initial_demand=1000 * MiB, declared_demand=1000 * MiB,
            chunk_bytes=24 * MiB, target_bytes=200 * MiB,
            work_steps=50, step_period_us=50 * MS,
        )
        q2 = NegligentQuery(
            sim, 2, "pB",
            profile="plateau",
            min_mem=64 * MiB, initial_demand=300 * MiB, declared_demand=300 * MiB,
            chunk_bytes=32 * MiB, target_bytes=300 * MiB,
            work_steps=30, step_period_us=50 * MS,
        )
        sim.schedule(0, q1.start)

        def arrive_q2() -> None:
            q2.start()
            sim.watch_convergence(
                lambda s: "pB" in s.pools and s.pools["pB"]["snap_mem_share"] >= 300 * MiB
            )

        # Arrive mid-tick (550ms) before the next update at 600ms.
        sim.schedule(550 * MS, arrive_q2)
        sim.run(2500 * MS)
        return sim.summarize(
            "S3_cold_start_under_saturation",
            "pA demands 100% (uses 20%), q2 cold-starts in idle pB mid-tick",
            fairness_window_us=(800 * MS, 2000 * MS),
            extra={"q2_status": sim.outcomes[2].status, "q2_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1)},
        )


def s4_default_pool_interference(lib: Path, update_us: int) -> ScenarioMetrics:
    """S4: Dynamic default-pool bursts (both pool-level and query-level) alongside named pools."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("p1", mem_limit=1000 * MiB)
        sim.add_pool("default", mem_limit=-1)

        q1 = NobleV2Query(
            sim, 1, "p1",
            min_mem=8 * MiB, initial_demand=400 * MiB, declared_demand=400 * MiB,
            chunk_bytes=25 * MiB, target_bytes=450 * MiB,
            work_steps=70, step_period_us=50 * MS,
        )
        q2 = TransportQuery(
            sim, 2, "p1",
            min_mem=16 * MiB, initial_demand=128 * MiB, declared_demand=128 * MiB,
            step_bytes=16 * MiB, max_inflight=128 * MiB, cold_inflight=16 * MiB,
            work_steps=70, step_period_us=50 * MS,
        )
        sim.schedule(0, q1.start)
        sim.schedule(0, q2.start)

        # Pool-level default bursts (no TQuery) + one query-level default burst.
        b1 = DefaultPoolBurst(sim, 101, burst_bytes=350 * MiB, hold_us=500 * MS, use_query_node=False)
        b2 = DefaultPoolBurst(sim, 102, burst_bytes=400 * MiB, hold_us=500 * MS, use_query_node=True)
        b3 = DefaultPoolBurst(sim, 103, burst_bytes=350 * MiB, hold_us=500 * MS, use_query_node=False)
        sim.schedule(600 * MS, b1.start)
        sim.schedule(1600 * MS, b2.start)
        sim.schedule(2600 * MS, b3.start)

        sim.run(4800 * MS)
        return sim.summarize(
            "S4_default_pool_interference",
            "Named pool (Noble v2 + Transport) under 350-400M default-pool bursts",
            extra={"transport_backpressure_steps": q2.backpressured_steps},
        )


def s5_noble_vs_negligent_same_pool(lib: Path, update_us: int) -> ScenarioMetrics:
    """S5: Noble v2 vs Negligent (linear/rehash) competing inside the SAME pool."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("p1", mem_limit=1000 * MiB)

        # Both start together in p1; fair share is 500 MiB each (400 MiB extended at 80%).
        q_noble = NobleV2Query(
            sim, 1, "p1",
            min_mem=8 * MiB, initial_demand=500 * MiB, declared_demand=500 * MiB,
            chunk_bytes=20 * MiB, target_bytes=450 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q_negl = NegligentQuery(
            sim, 2, "p1",
            profile="linear",
            min_mem=8 * MiB, initial_demand=500 * MiB, declared_demand=500 * MiB,
            chunk_bytes=25 * MiB, target_bytes=750 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        sim.schedule(0, q_noble.start)
        sim.schedule(0, q_negl.start)

        sim.run(3500 * MS)
        return sim.summarize(
            "S5_noble_vs_negligent_same_pool",
            "Noble v2 (450M) vs Negligent linear (750M) in one 1000M pool",
            fairness_window_us=(500 * MS, 3000 * MS),
            extra={
                "noble_peak_MiB": round(sim.outcomes[1].peak_usage / MiB, 1),
                "negl_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1),
                "negl_status": sim.outcomes[2].status,
            },
        )


def s6_noble_vs_negligent_cross_pool(lib: Path, update_us: int) -> ScenarioMetrics:
    """S6: Innocent Noble v2 in Pool A vs aggressive Negligent in Pool B on a shared node."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pNoble", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pNegl", mem_limit=1000 * MiB, weight=1.0)

        # pNoble stays strictly under its 400M extended fair share (320M target).
        q_noble = NobleV2Query(
            sim, 1, "pNoble",
            min_mem=8 * MiB, initial_demand=350 * MiB, declared_demand=350 * MiB,
            chunk_bytes=20 * MiB, target_bytes=320 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        # pNegl aggressively grows to 650M (pushing total node usage > 800M = 80% Root extended!).
        q_negl = NegligentQuery(
            sim, 2, "pNegl",
            profile="linear",
            min_mem=8 * MiB, initial_demand=650 * MiB, declared_demand=650 * MiB,
            chunk_bytes=25 * MiB, target_bytes=650 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        sim.schedule(0, q_noble.start)
        sim.schedule(0, q_negl.start)

        sim.run(3500 * MS)
        return sim.summarize(
            "S6_noble_vs_negligent_cross_pool",
            "Innocent pNoble (320M <= 400M share) vs pNegl (650M) pushing Root > 80%",
            fairness_window_us=(600 * MS, 3000 * MS),
            extra={
                "noble_peak_MiB": round(sim.outcomes[1].peak_usage / MiB, 1),
                "negl_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1),
                "negl_status": sim.outcomes[2].status,
            },
        )


def s7_irreversible_spiller_noise(lib: Path, update_us: int) -> ScenarioMetrics:
    """S7: Irreversible GraceJoin-like spiller under a brief 200ms neighbor spike."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pGrace", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pNoise", mem_limit=1000 * MiB, weight=1.0)

        # GraceJoin wants 320 MiB — comfortably below its 500M share (400M extended).
        q_grace = SemiNobleQuery(
            sim, 1, "pGrace",
            irreversible=True,
            min_mem=8 * MiB, initial_demand=350 * MiB, declared_demand=350 * MiB,
            chunk_bytes=20 * MiB, target_bytes=320 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        # Brief 250ms default-pool spike of 550 MiB at t=0.8s pushes node to 870 MiB (>800M!).
        noise = DefaultPoolBurst(sim, 10, burst_bytes=550 * MiB, hold_us=250 * MS, use_query_node=False)
        sim.schedule(0, q_grace.start)
        sim.schedule(800 * MS, noise.start)

        sim.run(4500 * MS)
        return sim.summarize(
            "S7_irreversible_spiller_noise",
            "GraceJoin (320M) hit by 250ms 550M neighbor spike -> irreversible spill?",
            extra={"grace_irreversible": sim.outcomes[1].irreversible_spill},
        )


def s8_limit_shrink(lib: Path, update_us: int) -> ScenarioMetrics:
    """S8: Sudden 40% TotalMemoryLimit shrink (1000M -> 600M) under mixed 4-class workload."""
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("p1", mem_limit=1000 * MiB)

        q1 = NobleV2Query(
            sim, 1, "p1",
            min_mem=8 * MiB, initial_demand=350 * MiB, declared_demand=350 * MiB,
            chunk_bytes=25 * MiB, target_bytes=350 * MiB, spill_rate_bytes=64 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q2 = SemiNobleQuery(
            sim, 2, "p1",
            irreversible=False,
            min_mem=8 * MiB, initial_demand=300 * MiB, declared_demand=300 * MiB,
            chunk_bytes=25 * MiB, target_bytes=300 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q3 = BoundedBufferQuery(
            sim, 3, "p1",
            min_mem=8 * MiB, initial_demand=64 * MiB, declared_demand=64 * MiB,
            chunk_bytes=16 * MiB, buffer_limit=64 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q4 = NegligentQuery(
            sim, 4, "p1",
            profile="plateau",
            min_mem=8 * MiB, initial_demand=200 * MiB, declared_demand=200 * MiB,
            chunk_bytes=25 * MiB, target_bytes=200 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        for q in (q1, q2, q3, q4):
            sim.schedule(0, q.start)

        def shrink_limit() -> None:
            sim.set_limits(8, 600 * MiB)
            sim.watch_convergence(lambda s: s.root["usage"] <= 600 * MiB)

        sim.schedule(1000 * MS, shrink_limit)
        sim.run(5000 * MS)
        return sim.summarize(
            "S8_limit_shrink",
            "TotalMemoryLimit shrinks 1000M -> 600M at t=1s with 4 mixed classes",
            fairness_window_us=(1200 * MS, 3000 * MS),
        )


def s9_cpu_memory_coupling(lib: Path, update_us: int) -> ScenarioMetrics:
    """S9: Pool A holds 700M RAM and must spill, but is CPU-throttled vs high-weight Pool B."""
    with DiscreteEventSim(lib, total_cpu=4, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pA", mem_limit=1000 * MiB, weight=1.0, cpu_limit=1)
        sim.add_pool("pB", mem_limit=1000 * MiB, weight=10.0, cpu_limit=4)

        # qA starts alone, grows to 720 MiB; needs CPU quantums to run spill steps!
        q_a = NobleV2Query(
            sim, 1, "pA",
            min_mem=8 * MiB, initial_demand=720 * MiB, declared_demand=720 * MiB,
            chunk_bytes=40 * MiB, target_bytes=720 * MiB, spill_rate_bytes=32 * MiB,
            work_steps=80, step_period_us=30 * MS,
            use_cpu_task=True, cpu_quantum_us=25 * MS,
        )
        # Additional CPU-bound sibling in pA competing for pA's single CPU slot.
        q_a_cpu = BoundedBufferQuery(
            sim, 2, "pA",
            min_mem=4 * MiB, initial_demand=16 * MiB, declared_demand=16 * MiB,
            chunk_bytes=4 * MiB, buffer_limit=16 * MiB,
            work_steps=80, step_period_us=10 * MS,
            use_cpu_task=True, cpu_quantum_us=40 * MS,
        )

        # At t=1.2s, 4 queries arrive in pB wanting 150 MiB each (600 MiB total) + all 4 CPUs.
        pb_queries = [
            NegligentQuery(
                sim, 10 + i, "pB",
                profile="plateau",
                min_mem=16 * MiB, initial_demand=150 * MiB, declared_demand=150 * MiB,
                chunk_bytes=20 * MiB, target_bytes=150 * MiB,
                work_steps=40, step_period_us=30 * MS,
                use_cpu_task=True, cpu_quantum_us=30 * MS,
            )
            for i in range(4)
        ]

        sim.schedule(0, q_a.start)
        sim.schedule(100 * MS, q_a_cpu.start)

        def arrive_pb() -> None:
            for q in pb_queries:
                q.start()
            sim.watch_convergence(
                lambda s: "pA" in s.pools and s.pools["pA"]["usage"] <= 200 * MiB
            )

        sim.schedule(1200 * MS, arrive_pb)
        sim.run(4500 * MS)
        return sim.summarize(
            "S9_cpu_memory_coupling",
            "pA (720M, cpu_limit=1, w=1) must spill while CPU-starved by pB (w=10)",
            fairness_window_us=(1500 * MS, 4000 * MS),
            extra={
                "qA_cpu_throttles": sim.outcomes[1].cpu_throttled_count,
                "qA_cpu_delay_ms": round(sim.outcomes[1].cpu_delay_us / 1000.0, 1),
            },
        )


def s10_elastic_contraction_spiral(lib: Path, update_us: int) -> ScenarioMetrics:
    """S10: Grown Noble v2 (declared_demand=0, 400M) vs hog declaring 1000M.

    Exposes the 0.8^n contraction spiral: when effective demand is only Max(usage, declared),
    usage=400 -> share=400 -> elastic=320 -> spills to 320 -> share=320 -> ... -> min_mem.
    """
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pNoble", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pHog", mem_limit=1000 * MiB, weight=1.0)

        q1 = NobleV2Query(
            sim, 1, "pNoble",
            min_mem=8 * MiB, initial_demand=0, declared_demand=0,
            chunk_bytes=40 * MiB, target_bytes=400 * MiB, spill_rate_bytes=100 * MiB,
            work_steps=70, step_period_us=50 * MS,
        )
        q2 = NobleV2Query(
            sim, 2, "pHog",
            min_mem=8 * MiB, initial_demand=1000 * MiB, declared_demand=1000 * MiB,
            chunk_bytes=40 * MiB, target_bytes=400 * MiB,
            work_steps=50, step_period_us=50 * MS,
        )
        sim.schedule(0, q1.start)
        sim.schedule(800 * MS, q2.start)
        sim.run(4800 * MS)

        q1_min_usage = min(
            (int(s.queries[1]["usage"]) for s in sim.samples if 1000 * MS <= s.time_us <= 3200 * MS and 1 in s.queries),
            default=0,
        )
        return sim.summarize(
            "S10_elastic_contraction_spiral",
            "Grown Noble v2 (demand=0, 400M) vs hog declaring 1000M (tests 0.8^n spiral)",
            fairness_window_us=(1000 * MS, 3200 * MS),
            extra={"q1_min_usage_MiB": round(q1_min_usage / MiB, 1)},
        )


def s11_growing_spiller_beyond_plan(lib: Path, update_us: int) -> ScenarioMetrics:
    """S11: Noble v2 starts with underestimated plan demand=0 wanting 380M while Pool B demands 1000M.

    Tests whether a growing proactive spiller stays trapped at min_mem spilling 100% of input,
    or converges up to its entitled 400M elastic fair-share.
    """
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pGrow", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pHog", mem_limit=1000 * MiB, weight=1.0)

        q_hog = NobleV2Query(
            sim, 1, "pHog",
            min_mem=8 * MiB, initial_demand=1000 * MiB, declared_demand=1000 * MiB,
            chunk_bytes=40 * MiB, target_bytes=400 * MiB,
            work_steps=70, step_period_us=50 * MS,
        )
        q_grow = NobleV2Query(
            sim, 2, "pGrow",
            min_mem=8 * MiB, initial_demand=0, declared_demand=0,
            chunk_bytes=20 * MiB, target_bytes=380 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        sim.schedule(0, q_hog.start)

        def arrive_grow() -> None:
            q_grow.start()
            sim.watch_convergence(
                lambda s: 2 in s.queries and int(s.queries[2]["usage"]) >= 320 * MiB
            )

        sim.schedule(500 * MS, arrive_grow)
        sim.run(4800 * MS)
        return sim.summarize(
            "S11_growing_spiller_beyond_plan",
            "Growing Noble v2 (demand=0 -> 380M) vs pHog (demand=1000M)",
            fairness_window_us=(1000 * MS, 3500 * MS),
            extra={"q_grow_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1)},
        )


def s12_non_preemptible_overshoot_cushion(lib: Path, update_us: int) -> ScenarioMetrics:
    """S12: Non-preemptible neighbor overshoot (750M / 500M share) + mandatory cushion in remaining 250M.

    Pool pOver holds 750M (unconditional overshoot), leaving only 250M physical RAM on the 1000M node.
    Pool pPeer runs Noble v2 + Semi-Noble v1, and a 32M mandatory newcomer arrives at t=1.5s:
      - Stage 1 (80% on Root=800M) leaves only 50M elastic for pPeer (crushing pPeer utilization).
      - Dropping Elastic on Root lets optional memory eat all 250M to 1000/1000 -> newcomer OOMs!
      - 80% of effectiveShare(250M) gives pPeer 200M elastic + 50M mandatory/YellowZone cushion -> 0 OOM.
    """
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pOver", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pPeer", mem_limit=1000 * MiB, weight=1.0)

        q_over = NegligentQuery(
            sim, 1, "pOver",
            profile="plateau",
            force_spike=True,
            min_mem=16 * MiB, initial_demand=750 * MiB, declared_demand=750 * MiB,
            chunk_bytes=64 * MiB, target_bytes=750 * MiB,
            work_steps=75, step_period_us=50 * MS,
        )
        q_noble = NobleV2Query(
            sim, 2, "pPeer",
            min_mem=8 * MiB, initial_demand=200 * MiB, declared_demand=200 * MiB,
            chunk_bytes=16 * MiB, target_bytes=200 * MiB, spill_rate_bytes=32 * MiB,
            work_steps=50, step_period_us=50 * MS,
        )
        q_semi = SemiNobleQuery(
            sim, 3, "pPeer",
            irreversible=False,
            min_mem=8 * MiB, initial_demand=120 * MiB, declared_demand=120 * MiB,
            chunk_bytes=16 * MiB, target_bytes=120 * MiB,
            work_steps=50, step_period_us=50 * MS,
        )
        q_new = BoundedBufferQuery(
            sim, 4, "pPeer",
            min_mem=32 * MiB, initial_demand=32 * MiB, declared_demand=32 * MiB,
            chunk_bytes=8 * MiB, buffer_limit=32 * MiB,
            work_steps=25, step_period_us=50 * MS,
        )
        sim.schedule(0, q_over.start)
        sim.schedule(400 * MS, q_noble.start)
        sim.schedule(500 * MS, q_semi.start)
        sim.schedule(1500 * MS, q_new.start)
        sim.run(5000 * MS)

        peer_peak = max(
            (s.pools["pPeer"]["usage"] for s in sim.samples if "pPeer" in s.pools),
            default=0,
        )
        return sim.summarize(
            "S12_overshoot_mandatory_cushion",
            "pOver holds 750M/500M; pPeer (Noble+SemiNoble+32M newcomer) shares remaining 250M",
            extra={
                "newcomer": sim.outcomes[4].status,
                "noble_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1),
                "peer_peak_MiB": round(peer_peak / MiB, 1),
            },
        )


def s13_constrained_pool_on_huge_node(lib: Path, update_us: int) -> ScenarioMetrics:
    """S13: Constrained 400M pool on a 4000M (90% empty) node — sibling targeted pressure.

    Inside pSmall (limit=400M, 2 queries -> 200M share each, 160M elastic):
    q_noble wants 150M (<= 160M), while q_negl uses 195M mandatory (<= 200M share).
    Pool usage reaches 345M (> 80% * 400M = 320M) while Root is at 8.6% — q_noble must NOT spill!
    """
    with DiscreteEventSim(lib, total_cpu=8, total_memory=4000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pSmall", mem_limit=400 * MiB, weight=1.0)

        q_noble = NobleV2Query(
            sim, 1, "pSmall",
            min_mem=8 * MiB, initial_demand=200 * MiB, declared_demand=200 * MiB,
            chunk_bytes=16 * MiB, target_bytes=150 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q_negl = NegligentQuery(
            sim, 2, "pSmall",
            profile="plateau",
            min_mem=8 * MiB, initial_demand=200 * MiB, declared_demand=200 * MiB,
            chunk_bytes=20 * MiB, target_bytes=195 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        sim.schedule(0, q_noble.start)
        sim.schedule(0, q_negl.start)
        sim.run(4200 * MS)
        return sim.summarize(
            "S13_constrained_pool_huge_node",
            "400M pool on 4000M node: Noble (150M/160M) vs Negligent (195M/200M)",
            extra={
                "noble_peak_MiB": round(sim.outcomes[1].peak_usage / MiB, 1),
                "negl_status": sim.outcomes[2].status,
            },
        )


def s14_benign_mapjoin_80_100_band(lib: Path, update_us: int) -> ScenarioMetrics:
    """S14: Control + isolation — benign MapJoin at 450M/500M alongside Noble v2 at 380M/500M.

    Total node usage reaches 830M (> 800M = 80% Root), while both pools stay strictly within
    their 500M fair shares: MapJoin (450/500) must NOT OOM, and Noble v2 (380/400) must NOT spill.
    """
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pMap", mem_limit=500 * MiB, weight=1.0)
        sim.add_pool("pNoble", mem_limit=500 * MiB, weight=1.0)

        q_map = NegligentQuery(
            sim, 1, "pMap",
            profile="plateau",
            min_mem=8 * MiB, initial_demand=450 * MiB, declared_demand=450 * MiB,
            chunk_bytes=25 * MiB, target_bytes=450 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        q_noble = NobleV2Query(
            sim, 2, "pNoble",
            min_mem=8 * MiB, initial_demand=400 * MiB, declared_demand=400 * MiB,
            chunk_bytes=20 * MiB, target_bytes=380 * MiB,
            work_steps=60, step_period_us=50 * MS,
        )
        sim.schedule(0, q_map.start)
        sim.schedule(0, q_noble.start)
        sim.run(4500 * MS)
        return sim.summarize(
            "S14_benign_mapjoin_80_100_band",
            "Control: MapJoin (450M/500M) + Noble v2 (380M/500M), Root=830M -> 0 OOM, 0 spill",
            fairness_window_us=(600 * MS, 3000 * MS),
            extra={
                "mapjoin": sim.outcomes[1].status,
                "noble_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1),
            },
        )


def s15_rehash_2x_spike_isolation(lib: Path, update_us: int) -> ScenarioMetrics:
    """S15: 2x-rehash hash-table doubling spike in Pool B vs irreversible GraceJoin in Pool A.

    q_rehash in pSpike doubles up to 490M (within its 500M share), pushing Root to 320+490=810M (>800M).
    q_grace (320M <= 400M elastic share) in pSafe must NOT suffer irreversible YellowZone spilling;
    a second runaway rehash query trying 480M -> 960M in pSpike cleanly OOMs on its own 500M share.
    """
    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pSafe", mem_limit=1000 * MiB, weight=1.0)
        sim.add_pool("pSpike", mem_limit=1000 * MiB, weight=1.0)

        q_grace = SemiNobleQuery(
            sim, 1, "pSafe",
            irreversible=True,
            min_mem=8 * MiB, initial_demand=350 * MiB, declared_demand=350 * MiB,
            chunk_bytes=20 * MiB, target_bytes=320 * MiB,
            work_steps=65, step_period_us=50 * MS,
        )
        q_rehash_ok = NegligentQuery(
            sim, 2, "pSpike",
            profile="rehash",
            rehash_every_steps=4,
            min_mem=30 * MiB, initial_demand=500 * MiB, declared_demand=500 * MiB,
            chunk_bytes=32 * MiB, target_bytes=490 * MiB,
            work_steps=25, step_period_us=50 * MS,
        )
        q_rehash_runaway = NegligentQuery(
            sim, 3, "pSpike",
            profile="rehash",
            rehash_every_steps=3,
            min_mem=32 * MiB, initial_demand=500 * MiB, declared_demand=500 * MiB,
            chunk_bytes=32 * MiB, target_bytes=900 * MiB,
            work_steps=30, step_period_us=50 * MS,
        )
        sim.schedule(0, q_grace.start)
        sim.schedule(0, q_rehash_ok.start)
        sim.schedule(1500 * MS, q_rehash_runaway.start)
        sim.run(4500 * MS)
        return sim.summarize(
            "S15_rehash_2x_spike_isolation",
            "GraceJoin (320M in pSafe) vs 2x-rehash (490M ok + 900M runaway in pSpike)",
            extra={
                "grace_irreversible": sim.outcomes[1].irreversible_spill,
                "rehash_ok": sim.outcomes[2].status,
                "rehash_runaway": sim.outcomes[3].status,
            },
        )


def s16_local_cold_start_across_tick(lib: Path, update_us: int) -> ScenarioMetrics:
    """S16: Local TKqpExecuter -> WaitResolveState -> TKqpPlanner cold-start across UpdateFairShare.

    Query registers in idle pB with initial_demand=0 while pA saturates all 1000M, waits 200ms
    across UpdateFairShare() ticks for shard resolution, and then allocates mandatory startup
    memory directly without re-registering (regression test for Step 3).
    """

    class LocalPlannedQuery(NegligentQuery):
        def __init__(self, *args, resolve_delay_us: int = 200 * MS, **kwargs):
            super().__init__(*args, **kwargs)
            self.resolve_delay_us = resolve_delay_us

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
            # Executer registers at HandleReady with InitialMemoryDemand = 0 before shard resolve.
            self.sim.client.query(self.qid, self.pool, 0)
            self.sim.schedule_after(self.resolve_delay_us, self._start_local_tasks)

        def _start_local_tasks(self) -> None:
            if not self.alive:
                return
            assert self.outcome is not None
            # Local TKqpPlanner::ExecuteDataComputeTask allocates mandatory memory directly.
            if self.min_mem > 0:
                if not self.sim.client.mem(self.qid, self.min_mem, optional=False):
                    self._fail_oom()
                    return
                self.usage += self.min_mem
                self.outcome.peak_usage = max(self.outcome.peak_usage, self.usage)
            if self.declared_demand > 0:
                self.sim.client.demand(self.qid, self.declared_demand)
            self._schedule_next_work(self.step_period_us)

    with DiscreteEventSim(lib, total_cpu=8, total_memory=1000 * MiB, update_period_us=update_us) as sim:
        sim.add_pool("pA", mem_limit=1000 * MiB, weight=3.0)
        sim.add_pool("pB", mem_limit=1000 * MiB, weight=1.0)

        q1 = NobleV2Query(
            sim, 1, "pA",
            min_mem=8 * MiB, initial_demand=1000 * MiB, declared_demand=1000 * MiB,
            chunk_bytes=24 * MiB, target_bytes=200 * MiB,
            work_steps=55, step_period_us=50 * MS,
        )
        q_local = LocalPlannedQuery(
            sim, 2, "pB",
            resolve_delay_us=max(200 * MS, update_us + 50 * MS),
            profile="plateau",
            min_mem=64 * MiB, initial_demand=0, declared_demand=200 * MiB,
            chunk_bytes=32 * MiB, target_bytes=200 * MiB,
            work_steps=30, step_period_us=50 * MS,
        )
        sim.schedule(0, q1.start)
        sim.schedule(450 * MS, q_local.start)
        sim.run(3200 * MS)
        return sim.summarize(
            "S16_local_cold_start_across_tick",
            "Local executer registers demand=0, survives UpdateFairShare, starts 64M locally",
            extra={"local_status": sim.outcomes[2].status, "local_peak_MiB": round(sim.outcomes[2].peak_usage / MiB, 1)},
        )


SCENARIOS: dict[str, Callable[[Path, int], ScenarioMetrics]] = {
    "S1": s1_growth_beyond_initial_demand,
    "S2": s2_idle_pools_headroom,
    "S3": s3_cold_start_under_saturation,
    "S4": s4_default_pool_interference,
    "S5": s5_noble_vs_negligent_same_pool,
    "S6": s6_noble_vs_negligent_cross_pool,
    "S7": s7_irreversible_spiller_noise,
    "S8": s8_limit_shrink,
    "S9": s9_cpu_memory_coupling,
    "S10": s10_elastic_contraction_spiral,
    "S11": s11_growing_spiller_beyond_plan,
    "S12": s12_non_preemptible_overshoot_cushion,
    "S13": s13_constrained_pool_on_huge_node,
    "S14": s14_benign_mapjoin_80_100_band,
    "S15": s15_rehash_2x_spike_isolation,
    "S16": s16_local_cold_start_across_tick,
}


def format_ooms(oom_by_class: dict[str, tuple[int, int]]) -> str:
    parts = []
    for cls in ("noble_v2", "semi_noble", "transport", "bounded", "negligent", "default_pool"):
        if cls in oom_by_class:
            ooms, total = oom_by_class[cls]
            short = {
                "noble_v2": "N2",
                "semi_noble": "SN",
                "transport": "TR",
                "bounded": "BD",
                "negligent": "NG",
                "default_pool": "DF",
            }[cls]
            parts.append(f"{short}:{ooms}/{total}")
    return " ".join(parts)


def print_table(results: list[ScenarioMetrics]) -> None:
    header = (
        f"{'Scenario':<34} | {'OOM (by class)':<18} | {'Spills (Prem/Tot)':<19} | "
        f"{'PremMiB':>7} | {'Irrev':>5} | {'ConvMs':>7} | {'Jain':>5} | {'Util':>5} | {'AvgMs':>6} | {'TO':>2} | {'Calls':>5}"
    )
    print(header)
    print("-" * len(header))
    for r in results:
        conv = f"{r.convergence_time_ms:.0f}" if r.convergence_time_ms is not None else "-"
        spills = f"{r.premature_spill_count}/{r.total_spill_count}"
        prem_mib = r.premature_spill_bytes / MiB
        print(
            f"{r.name:<34} | {format_ooms(r.oom_by_class):<18} | {spills:<19} | "
            f"{prem_mib:>7.0f} | {r.irreversible_spills:>5} | {conv:>7} | "
            f"{r.fairness_index:>5.2f} | {r.avg_utilization:>5.2f} | "
            f"{r.avg_completion_ms:>6.0f} | {r.timed_out_queries:>2} | {r.scheduler_calls:>5}"
        )
        if r.extra:
            extras = ", ".join(f"{k}={v}" for k, v in r.extra.items())
            print(f"    -> {extras}")


def to_json_dict(results: list[ScenarioMetrics]) -> list[dict[str, object]]:
    out = []
    for r in results:
        out.append({
            "name": r.name,
            "description": r.description,
            "oom_by_class": {k: {"oom": v[0], "total": v[1]} for k, v in r.oom_by_class.items()},
            "total_spill_count": r.total_spill_count,
            "total_spill_mib": round(r.total_spill_bytes / MiB, 2),
            "premature_spill_count": r.premature_spill_count,
            "premature_spill_mib": round(r.premature_spill_bytes / MiB, 2),
            "irreversible_spills": r.irreversible_spills,
            "convergence_time_ms": r.convergence_time_ms,
            "fairness_index": round(r.fairness_index, 4),
            "avg_utilization": round(r.avg_utilization, 4),
            "peak_utilization": round(r.peak_utilization, 4),
            "avg_completion_ms": round(r.avg_completion_ms, 2),
            "timed_out_queries": r.timed_out_queries,
            "scheduler_calls": r.scheduler_calls,
            "extra": r.extra,
        })
    return out


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Run KQP memory scheduler simulation scenarios (S1-S16).")
    parser.add_argument("scenarios", nargs="*", help="Scenario keys (e.g. S1 S5 S6). Defaults to all S1-S16.")
    parser.add_argument("--lib", type=Path, default=None, help="Path to libsimulator_api.so")
    parser.add_argument("--update-ms", type=int, default=100, help="UpdateFairShare period in ms (default: 100)")
    parser.add_argument("--reserve-pct", type=float, default=20.0, help="MandatoryMemoryReservePercent (default: 20)")
    parser.add_argument("--json", type=Path, default=None, help="Optional JSON output path")
    args = parser.parse_args(argv)

    DiscreteEventSim.DEFAULT_MANDATORY_RESERVE_PCT = args.reserve_pct

    lib_path = args.lib or find_default_library()
    keys = [k.upper() for k in args.scenarios] if args.scenarios else list(SCENARIOS.keys())
    unknown = [k for k in keys if k not in SCENARIOS]
    if unknown:
        print(f"Unknown scenario(s): {unknown}. Available: {list(SCENARIOS.keys())}", file=sys.stderr)
        return 2

    update_us = args.update_ms * MS
    results = [SCENARIOS[k](lib_path, update_us) for k in keys]
    print(
        f"Library: {lib_path} | UpdateFairShare period: {args.update_ms} ms | "
        f"MandatoryReserve: {args.reserve_pct:g}%\n"
    )
    print_table(results)

    if args.json:
        args.json.write_text(json.dumps(to_json_dict(results), indent=2) + "\n")
        print(f"\nSaved JSON report to {args.json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
