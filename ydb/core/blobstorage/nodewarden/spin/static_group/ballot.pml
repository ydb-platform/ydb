/* One static group reduced to two-of-three. geometry.pml checks the real
 * thresholds. Both requests start at ABC. One moves A to D, the other
 * changes only the host list. The second request can move another disk.
 * A lost root stops issuing requests. Its last writes and replies can drain. */
#define AB 3
#define AC 5
#define BC 6
#define CD 12
#define DE 24
#define ABC 7
#define BCD 14
#define CDE 28
#define BIT(d) (1 << (d))

#define MOVE 1
#define EXPAND 2
#define MOVE_TWICE 3
#define EXPAND_MOVE 4
#define MOVE_EXPAND 5
#define EXPAND_TWICE 6
#define SLOT(v) (((v) > 0) + ((v) > EXPAND))
#define PARENT(v) ((v) <= EXPAND -> 0 : ((v) == MOVE_TWICE || (v) == MOVE_EXPAND -> MOVE : EXPAND))
#define GROUP(v) ((v) == MOVE_TWICE -> CDE : ((v) == MOVE || (v) == EXPAND_MOVE || (v) == MOVE_EXPAND -> BCD : ABC))
#define QUORUM(q,v) (((q) & GROUP(v)) == (q) && ((q) & ((q)-1)) != 0)
#define STABLE(v) (GROUP(v) == GROUP(PARENT(v)))
#define DIRECT(r) (r.phase == ACCEPT && STABLE(r.value))

mtype = { PREPARE, ACCEPT, COMMIT, DONE };
typedef Round {
    mtype phase;
    byte value;
    byte number;
    byte votes;
    byte targets;
    byte pending;
    byte replies;
    byte acks;
}
Round old, fresh;
byte first;
bool crashed;

/* A pending commit records the source decision before publication. */
byte promise[5];
byte accepted[5];
byte acceptedBallot[5];
byte installed[5];

/* Snapshots taken at the new root's Prepare writes. */
byte latest, inherited, highest;

/* Only the assertions consult these witnesses. */
byte chosen[3];
byte confirmed, lastOK;
#ifdef WITNESS_TRANSFER
bool partialTransfer;
#endif

inline send_phase(r, op, body, disks) {
    if
    :: op == PREPARE -> assert(QUORUM(disks, body)); r.number++
    :: op == ACCEPT -> assert(QUORUM(disks, PARENT(body))); r.votes = 0
    :: op == COMMIT -> assert(QUORUM(disks, body))
    fi;
    r.phase = op;
    r.value = body;
    r.targets = disks;
    r.pending = disks;
    r.replies = 0;
    r.acks = 0
}

#ifdef LOWEST_BALLOT
#define PREFER(b) (!highest || (b) < highest)
#else
#define PREFER(b) ((b) > highest)
#endif

inline io(r, d) {
    atomic {
        r.pending & BIT(d) ->
        r.pending = r.pending & ~BIT(d);
        if
        :: r.phase == PREPARE && promise[d] <= r.number ->
            promise[d] = r.number;
            if
            :: r.number >= 4 ->
                if
                :: SLOT(installed[d]) > SLOT(latest) -> latest = installed[d]
                :: else -> skip
                fi;
                if
                :: accepted[d] && PARENT(accepted[d]) == r.value && PREFER(acceptedBallot[d]) ->
                    highest = acceptedBallot[d]; inherited = accepted[d]
                :: else -> skip
                fi
            :: else -> skip
            fi;
            r.replies = r.replies | BIT(d)
#ifndef REJECT_REPLAY
        :: r.phase == ACCEPT && installed[d] == r.value && promise[d] <= r.number ->
            assert(chosen[SLOT(r.value)] == r.value);
            promise[d] = r.number;
            r.replies = r.replies | BIT(d)
#endif
        :: r.phase == ACCEPT && (installed[d] == PARENT(r.value)
#ifndef REQUIRE_CHECKPOINT
           || (accepted[d] && accepted[d] == PARENT(r.value))
#endif
           ) &&
#ifndef STALE_WRITE
           promise[d] <= r.number ->
#else
           true ->
#endif
            assert(chosen[SLOT(PARENT(r.value))] == PARENT(r.value));
            installed[d] = PARENT(r.value);
            promise[d] = r.number;
            accepted[d] = r.value;
            acceptedBallot[d] = r.number;
            r.votes = r.votes | BIT(d);
            if
            :: QUORUM(r.votes, PARENT(r.value)) ->
                assert(!chosen[SLOT(r.value)] || chosen[SLOT(r.value)] == r.value);
                chosen[SLOT(r.value)] = r.value
            :: else -> skip
            fi;
            r.replies = r.replies | BIT(d)
        :: r.phase == COMMIT && SLOT(installed[d]) <= SLOT(r.value) &&
#ifndef STALE_COMMIT
           promise[d] <= r.number ->
#else
           true ->
#endif
            assert(chosen[SLOT(r.value)] == r.value);
            if
            :: promise[d] < r.number -> promise[d] = r.number
            :: else -> skip
            fi;
            if
            :: installed[d] != r.value ->
                installed[d] = r.value;
                accepted[d] = 0; acceptedBallot[d] = 0
            :: else ->
#ifdef CLEAR_CHILD
                accepted[d] = 0; acceptedBallot[d] = 0
#else
                skip
#endif
            fi;
            r.replies = r.replies | BIT(d)
        :: else -> skip
        fi
    }
}

inline deliver(r, d, live) {
    atomic {
        r.replies & BIT(d) ->
        r.replies = r.replies & ~BIT(d);
        if
        :: live ->
            r.acks = r.acks | BIT(d);
            if
            :: (r.phase == COMMIT || DIRECT(r)) && QUORUM(r.acks, r.value) ->
                confirmed = confirmed | BIT(r.value)
            :: else -> skip
            fi
        :: else -> skip
        fi
    }
}

inline publish(body) {
    assert(confirmed & BIT(body));
    assert(chosen[SLOT(body)] == body);
    assert(SLOT(body) >= SLOT(lastOK));
    lastOK = body
}

/* A published value can still exist only as an Accept on some disks. */
inline checkpoint(d) {
    atomic {
        lastOK == EXPAND && accepted[d] == EXPAND ->
        installed[d] = EXPAND;
        accepted[d] = 0; acceptedBallot[d] = 0
    }
}

inline advance_old() {
    if
    :: old.phase == PREPARE ->
        if
        :: !old.value -> send_phase(old, ACCEPT, first, AB)
        :: !old.value -> send_phase(old, ACCEPT, first, AC)
        :: !old.value -> send_phase(old, ACCEPT, first, BC)
        :: old.value == MOVE -> send_phase(old, ACCEPT, MOVE_TWICE, BC)
        :: else -> send_phase(old, ACCEPT, EXPAND_MOVE, BC)
        fi
    :: old.phase == ACCEPT && !STABLE(old.value) ->
#ifdef EARLY_APPLY
        publish(old.value);
#endif
        if
        :: SLOT(old.value) == 1 -> send_phase(old, COMMIT, old.value, BC)
        :: old.value == MOVE_TWICE -> send_phase(old, COMMIT, old.value, DE)
        :: else -> send_phase(old, COMMIT, old.value, CD)
        fi
    :: old.phase == COMMIT || DIRECT(old) ->
        publish(old.value);
        if
        :: old.value == MOVE -> send_phase(old, PREPARE, old.value, BC)
        /* Reuse the ballot before any checkpoint write. */
        :: old.value == EXPAND -> send_phase(old, ACCEPT, EXPAND_MOVE, old.targets)
        :: old.value == EXPAND -> send_phase(old, ACCEPT, EXPAND_TWICE, old.targets)
        :: else -> old.phase = DONE
        fi
    fi
}

inline prepare_new(base) {
    latest = base; highest = 0; inherited = 0;
    send_phase(fresh, PREPARE, base, BC)
}

/* Crash destroys every reply. D,E can be the only reachable disks after
 * ABC -> BCD -> CDE. Only an authorized installation can start this path. */
inline restart() {
    crashed = true;
    confirmed = 0;
    if
    :: prepare_new(0)
    :: installed[3] == MOVE_TWICE || installed[4] == MOVE_TWICE ->
#ifdef WITNESS_TRANSFER
        partialTransfer = installed[3] != installed[4];
#endif
        fresh.number++;
        send_phase(fresh, COMMIT, MOVE_TWICE, DE)
    fi
}

/* Reconfirming the parent on B,C does not rule out an accepted child. */
inline advance_new() {
    if
    :: fresh.phase == PREPARE ->
#ifdef IGNORE_ACCEPTED
        if
        :: !fresh.value -> inherited = 0
        :: else -> skip
        fi;
#endif
        if
        :: latest != fresh.value -> send_phase(fresh, COMMIT, latest, BC)
        :: latest == fresh.value ->
#ifdef CHECK_BASE_ONLY
            assert(SLOT(latest) >= SLOT(lastOK));
#else
            assert(SLOT(latest) >= SLOT(lastOK) || inherited == lastOK);
#endif
            if
            :: inherited -> send_phase(fresh, ACCEPT, inherited, BC)
            :: !inherited && !latest -> send_phase(fresh, ACCEPT, MOVE + EXPAND - first, BC)
            :: !inherited && latest ->
                publish(latest);
                send_phase(fresh, ACCEPT, (latest == MOVE -> MOVE_EXPAND : EXPAND_TWICE), BC)
            fi
        fi
    :: fresh.phase == ACCEPT && !STABLE(fresh.value) ->
        if
        :: fresh.value == MOVE_TWICE -> send_phase(fresh, COMMIT, fresh.value, CD)
        :: else -> send_phase(fresh, COMMIT, fresh.value, BC)
        fi
    :: fresh.phase == COMMIT || DIRECT(fresh) ->
        if
        :: SLOT(fresh.value) == 1 ->
#ifdef BLIND_FRESH
            publish(fresh.value);
#endif
            prepare_new(fresh.value)
        :: else ->
            publish(fresh.value);
#ifdef WITNESS_TRANSFER
            assert(!partialTransfer);
#endif
            fresh.phase = DONE
        fi
    fi
}

init {
    atomic {
        if
        :: first = MOVE
        :: first = EXPAND
        fi;
        if
        :: skip
        :: promise[2] = 1; acceptedBallot[2] = 1; accepted[2] = MOVE + EXPAND - first
        fi;
        old.number = 1; fresh.number = 3;
        send_phase(old, PREPARE, 0, AB)
    }
    do
    :: io(old, 0)
    :: io(old, 1)
    :: io(old, 2)
    :: io(old, 3)
    :: io(old, 4)
    :: deliver(old, 0, !crashed)
    :: deliver(old, 1, !crashed)
    :: deliver(old, 2, !crashed)
    :: deliver(old, 3, !crashed)
    :: deliver(old, 4, !crashed)
    :: checkpoint(0)
    :: checkpoint(1)
    :: checkpoint(2)
    :: atomic { !crashed && old.phase != DONE && old.acks == old.targets -> advance_old() }
    :: atomic { !crashed -> restart() }
    :: io(fresh, 1)
    :: io(fresh, 2)
    :: io(fresh, 3)
    :: io(fresh, 4)
    :: deliver(fresh, 1, true)
    :: deliver(fresh, 2, true)
    :: deliver(fresh, 3, true)
    :: deliver(fresh, 4, true)
    :: atomic { crashed && fresh.phase != DONE && fresh.acks == fresh.targets -> advance_new() }
    :: timeout -> assert(fresh.phase == DONE); assert(lastOK == chosen[2]); break
    od
}
