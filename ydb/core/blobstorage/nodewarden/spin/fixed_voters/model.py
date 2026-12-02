"""Finite models for one Paxos slot and the subsequent checkpoint/publication steps."""
from collections import Counter
from typing import NamedTuple
from itertools import permutations
import json

N = 3
Q = 2
LIVE = 0b011  # Two voters respond after the second leader crash.
ANY = 0b111


def count(mask):
    return bin(mask).count("1")


def put(items, index, value):
    values = list(items)
    values[index] = value
    return tuple(values)


CONFLICT = "two different configurations chosen in one slot"
EARLY = "activated before a physical committed quorum"
LOST = "recovery replaced a chosen configuration"


class Violation(Exception):
    pass


def agreement(mode):
    # Three unique ballots. A vote's value is immutable within its ballot.
    # Per-voter I/O is atomic. Delayed writes from either earlier root remain enabled.
    # History masks observe physical accepts even if their ACKs went to a dead root.
    seen = set()
    stats = Counter()
    path = []
    initial = (1, 0, 0, (0, 0, 0, 0), (0, 0, 0), (0, 0, 0), (0, 0, 0, 0))

    def visit(state):
        if state in seen:
            return
        seen.add(state)
        epoch, read, best, value, promise, accepted, votes = state
        chosen = {value[b] for b in (1, 2, 3) if count(votes[b]) >= Q}
        if len(chosen) > 1:
            raise Violation(CONFLICT)
        if epoch == 3 and count(votes[3]) >= Q:
            stats["final_leader_chose"] += 1
            if count(votes[1]) >= Q or count(votes[2]) >= Q:
                stats["survives_prior_choice"] += 1
        moves = []
        if epoch < 3:
            moves.append(("root %d crashes" % epoch, (epoch + 1, 0, 0, value, promise, accepted, votes)))
        available = LIVE if epoch == 3 else ANY
        if not value[epoch]:
            for i in range(N):
                bit = 1 << i
                if not available & bit or read & bit:
                    continue
                new_read = read | bit
                new_best = max(best, accepted[i])
                new_value = value
                if count(new_read) >= Q:
                    if mode == "ignore_old_vote" or not new_best:
                        candidate = epoch
                    else:
                        candidate = value[new_best]
                    new_value = put(value, epoch, candidate)
                moves.append(("prepare %d on %d" % (epoch, i),
                              (epoch, new_read, new_best, new_value, put(promise, i, epoch),
                               accepted, votes)))
        for ballot in range(1, epoch + 1):
            if not value[ballot]:
                continue
            for i in range(N):
                bit = 1 << i
                if (ballot == 3 and not available & bit) or votes[ballot] & bit:
                    continue
                if ballot < promise[i] and mode != "late_write_bypasses_fence":
                    continue
                new_votes = put(votes, ballot, votes[ballot] | bit)
                moves.append(("write %d(value %d) on %d" % (ballot, value[ballot], i),
                              (epoch, read, best, value, put(promise, i, max(promise[i], ballot)),
                               put(accepted, i, ballot), new_votes)))
        if not moves:
            stats["terminal"] += 1
            if epoch != 3 or count(votes[3]) < Q:
                raise Violation("final leader failed to choose with a live quorum")
        for label, target in moves:
            path.append(label)
            visit(target)
            path.pop()

    try:
        visit(initial)
    except Violation as exc:
        return {"states": len(seen), "violation": str(exc), "trace": path.copy()}
    assert stats["terminal"] and stats["survives_prior_choice"]
    return {"states": len(seen), **stats}


# Snapshots form two possible histories: 0 -> 1 -> 2 -> USER3 or 0 -> 1 -> USER2.
# USER2 and 2 have the same generation and different bodies.
BASE, FIRST, SECOND, USER2, USER3 = range(5)
SLOT = [0, 1, 2, 2, 3]
PARENT = {FIRST: BASE, SECOND: FIRST, USER2: FIRST, USER3: SECOND}
MAJORITIES = (3, 5, 6)
FINISH_ORDERS = [order for order in permutations([(True, 0), (False, 0), (True, 1), (False, 1)])
                 if all(order.index((True, i)) < order.index((False, i)) for i in (0, 1))]


class Cut(NamedTuple):
    retained_first_votes: int
    first_checkpoints: int
    second_votes: int
    second_checkpoints: int


def checkpoint_cuts():
    # The first slot was chosen. The old root can start slot two only after
    # a first checkpoint quorum replied. Its volatile replies disappear on crash.
    masks = range(ANY + 1)
    for first_checkpoints in masks:
        for second_votes in masks:
            if second_votes & ~first_checkpoints or (second_votes and count(first_checkpoints) < Q):
                continue
            for second_checkpoints in masks:
                if second_checkpoints & ~first_checkpoints or (second_checkpoints and count(second_votes) < Q):
                    continue
                # A checkpoint subsumes the old vote. Enumerate only distinct
                # first-slot vote residues still visible to a recovering root.
                for retained_votes in sorted({mask & ~first_checkpoints for mask in (*MAJORITIES, ANY)}):
                    yield Cut(retained_votes, first_checkpoints, second_votes, second_checkpoints)


def voters(mask):
    return [i for i in range(N) if mask & (1 << i)]


def local_state(cut):
    disk = [BASE] * N
    proposed = [BASE] * N
    for i in voters(cut.retained_first_votes):
        proposed[i] = FIRST
    for i in voters(cut.first_checkpoints):
        disk[i] = FIRST
    for i in voters(cut.second_votes):
        proposed[i] = SECOND
    for i in voters(cut.second_checkpoints):
        disk[i], proposed[i] = SECOND, BASE
    return disk, proposed


def recovery_crash_cuts(cut):
    yield None
    if count(cut.second_votes) < Q or cut.second_checkpoints:
        return
    # An intermediate root read a quorum and began reinstalling FIRST. It
    # crashes after any nonempty subset of that quorum's writes, losing all
    # its prepare replies, including the accepted vote for SECOND.
    for written in range(1, ANY):
        root_quorum = next(q for q in MAJORITIES if (q & written) == written)
        yield root_quorum, written


def recover(mode, cut, live, finish_order, crash):
    disk, proposed = local_state(cut)
    had_checkpoint_quorum = {BASE}
    if count(cut.first_checkpoints) >= Q:
        had_checkpoint_quorum.add(FIRST)
    if count(cut.second_checkpoints) >= Q:
        had_checkpoint_quorum.add(SECOND)
    chosen = {FIRST}
    if count(cut.second_votes) >= Q:
        chosen.add(SECOND)

    def publish(body):
        if body not in had_checkpoint_quorum:
            raise Violation(EARLY)

    def write_checkpoint(i, body):
        assert body in chosen and (SLOT[disk[i]] < SLOT[body] or disk[i] == body)
        disk[i] = body
        if mode == "clear_future_vote" or SLOT[proposed[i]] <= SLOT[body]:
            proposed[i] = BASE
        if disk.count(body) >= Q:
            had_checkpoint_quorum.add(body)

    def prepare(ids):
        base = max((disk[i] for i in ids), key=SLOT.__getitem__)
        pending = {proposed[i] for i in ids if SLOT[proposed[i]] == SLOT[base] + 1}
        # This cut has one old ballot per slot. agreement() covers distinct ballots.
        assert len(pending) <= 1
        return base, next(iter(pending), None)

    if mode == "boot_applies_local":
        for body in disk:
            publish(body)
    if crash:
        old_quorum, written = crash
        base, _ = prepare(voters(old_quorum))
        for i in voters(written):
            write_checkpoint(i, base)

    ids = voters(live)

    def install(body):
        acked = 0
        for write, local in finish_order:
            i = ids[local]
            if write:
                write_checkpoint(i, body)
            else:
                assert disk[i] == body
                acked |= 1 << i
                if count(acked) >= (1 if mode == "publish_after_one_reply" else Q):
                    publish(body)
        assert count(acked) == Q

    def choose(body):
        assert all(disk[i] == PARENT[body] for i in ids)
        for i in ids:
            proposed[i] = body
        if any(SLOT[x] == SLOT[body] and x != body for x in chosen):
            raise Violation(LOST)
        chosen.add(body)
        install(body)

    base, pending = prepare(ids)
    if base != BASE:
        install(base)
    if pending is not None:
        choose(pending)
        base = pending
    user = USER3 if base == SECOND else USER2
    choose(user)
    assert user in had_checkpoint_quorum


def checkpoint(mode):
    stats = Counter()
    for cut in checkpoint_cuts():
        for crash in recovery_crash_cuts(cut):
            for live in MAJORITIES:
                for order in FINISH_ORDERS:
                    try:
                        recover(mode, cut, live, order, crash)
                    except Violation as exc:
                        return {"violation": str(exc), "cut": cut._asdict(), "intermediate_root": crash,
                                "recovery_quorum": live, "finish_order": order}
                    stats["recover_and_append"] += 1
                    if crash:
                        stats["crash_during_base_reinstallation"] += 1
    assert stats["crash_during_base_reinstallation"]
    return dict(stats)


def main():
    report = {}
    checks = [
        (agreement, "standard", None),
        (agreement, "ignore_old_vote", CONFLICT),
        (agreement, "late_write_bypasses_fence", CONFLICT),
        (checkpoint, "standard", None),
        (checkpoint, "boot_applies_local", EARLY),
        (checkpoint, "publish_after_one_reply", EARLY),
        (checkpoint, "clear_future_vote", LOST),
    ]
    for test, mode, expected in checks:
        result = test(mode)
        assert result.get("violation") == expected, (mode, expected, result)
        report[test.__name__ + "/" + mode] = result
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
