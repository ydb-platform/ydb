/* C voted before going offline. Model the surviving quorum as 2 of 3.
 * X and Y compete, Z follows Y. OFF + v disconnects C with parent v. */
#define X 1
#define Y 2
#define Z 3
#define OFF 4
#define BODY(v) ((v) % OFF)
#define PARENT(v) ((v) >= OFF -> BODY(v) : ((v) == Z -> Y : 0))
#define READY(t,v) (PARENT(t) == (v) || PARENT(v) == (t) || PARENT(v) == PARENT(t))
#define SLOT(v) ((BODY(v) != 0) + (BODY(v) == Z) + ((v) >= OFF))
#define BIT(d) (1 << (d))
#define INCLUDES(v) (BIT(BODY(v)) | ((BODY(v) == Z) -> BIT(Y) : 0))
#define MAJ(m) (((m) & ((m)-1)) != 0)
#define ALL 7
#ifdef LOWEST
#define PREFER(b,h) (!(h) || (b) < (h))
#else
#define PREFER(b,h) ((b) > (h))
#endif
#ifdef LATE_REPLACE
#define ALLOW_OLD(d) true
#else
#define ALLOW_OLD(d) (promise[d] <= 2)
#endif
#ifdef WAIT_BOTH
#define CAN_FINISH(r) (r.phase != ADOPT)
#else
#define CAN_FINISH(r) true
#endif
#ifdef CHILD
#define REPLACE Z
#else
#define REPLACE Y
#endif

mtype = { PREPARE, ADOPT, DISCONNECT, DONE };
typedef Round {
    mtype phase;
    byte ballot;
    byte pending;
    byte votes;
    byte replies;
    byte value;
    byte highest;
}

byte published, lostReply;

inline verify() {
    assert(!decision || !MAJ(oldVotes) || decision == OFF + REPLACE);
    assert(!decision || !(adopted & ~INCLUDES(decision)));
    assert(!published || published == decision)
}

inline delayed_replace(d) {
    atomic {
        !(oldVotes & BIT(d)) && ALLOW_OLD(d) && READY(accepted[d], REPLACE) ->
        oldVotes = oldVotes | BIT(d);
        promise[d] = 2;
        accepted[d] = REPLACE; acceptedAt[d] = 2;
        verify()
    }
}

inline send_to(r, op, mask) {
    r.phase = op;
    r.pending = mask;
    r.votes = 0;
    r.replies = 0
}

inline observe(r, d) {
#ifdef DROP_OFF
    if
    :: accepted[d] == OFF -> skip
    :: else ->
#endif
    if
    :: SLOT(accepted[d]) > SLOT(r.value) ||
       (SLOT(accepted[d]) == SLOT(r.value) && PREFER(acceptedAt[d], r.highest)) ->
        r.value = accepted[d];
        r.highest = acceptedAt[d]
    :: else -> skip
    fi
#ifdef DROP_OFF
    fi
#endif
}

inline write(r, d) {
    atomic {
        r.pending & BIT(d) ->
        r.pending = r.pending & ~BIT(d);
        if
        :: promise[d] <= r.ballot ->
            promise[d] = r.ballot;
            if
            :: r.phase == PREPARE -> r.votes = r.votes | BIT(d)
            :: r.phase != PREPARE && !READY(accepted[d], r.value) ->
#ifdef NO_PARENT
                skip
#else
                /* The root can crash between the parent and child writes. */
                assert(PARENT(r.value) && SLOT(accepted[d]) < SLOT(r.value));
                assert(adopted & BIT(PARENT(r.value)));
                accepted[d] = PARENT(r.value);
                acceptedAt[d] = r.ballot;
                r.pending = r.pending | BIT(d)
#ifdef LOST_REPLY
                repaired = repaired || r.ballot == retry.ballot
#endif
#endif
            :: r.phase != PREPARE && READY(accepted[d], r.value) ->
                r.votes = r.votes | BIT(d);
                if
                :: SLOT(accepted[d]) <= SLOT(r.value) ->
                    accepted[d] = r.value;
                    acceptedAt[d] = r.ballot
                :: else -> assert(INCLUDES(accepted[d]) & BIT(r.value))
                fi;
                if
                :: r.phase == ADOPT && MAJ(r.votes) ->
                    adopted = adopted | BIT(r.value);
                    verify()
                :: r.phase == DISCONNECT && MAJ(r.votes) ->
                    assert(!decision || decision == r.value);
                    decision = r.value;
                    verify()
                :: else -> skip
                fi
            fi
        :: else -> skip
        fi
    }
}

inline reply(r, d, activeRoot) {
    atomic {
        activeRoot && ((r.votes & ~r.replies) & BIT(d)) ->
        r.replies = r.replies | BIT(d);
        if
        :: r.phase == PREPARE -> observe(r, d)
        :: else -> skip
        fi
    }
}

inline advance(r, mask, activeRoot) {
    atomic {
        activeRoot && r.phase != DONE && MAJ(r.replies) && CAN_FINISH(r) ->
        if
        :: r.phase == PREPARE ->
#ifdef IGNORE_ACCEPTED
            r.value = 0;
#endif
            if
            :: r.value && r.value < OFF -> send_to(r, ADOPT, mask)
            :: else ->
                if :: !r.value -> r.value = OFF :: else -> skip fi;
                send_to(r, DISCONNECT, mask)
            fi
        :: r.phase == ADOPT ->
            r.value = OFF + r.value;
            send_to(r, DISCONNECT, mask)
        :: r.phase == DISCONNECT ->
            published = r.value;
            verify();
            r.phase = DONE
        fi
    }
}

proctype Ballots() {
    Round first, retry;
    byte promise[3], accepted[3], acceptedAt[3];
    byte live;
    bool crashed;
    bool stable;

    /* Observers only. */
    byte oldVotes, adopted, decision;
#ifdef LOST_REPLY
    bool repaired;
#endif

    atomic {
        /* Ballot 2 prepared on 0,1. A competing ballot 1 can remain on 2.
         * In the second cut Y was chosen in both piles, before checkpoint. */
        promise[0] = 2; promise[1] = 2;
#ifdef CHILD
        accepted[0] = Y; accepted[1] = Y;
        acceptedAt[0] = 2; acceptedAt[1] = 2;
        if :: skip :: accepted[2] = Y; acceptedAt[2] = 2; promise[2] = 2 fi;
        adopted = BIT(Y);
#else
        if :: skip :: accepted[2] = X; acceptedAt[2] = 1; promise[2] = 1 fi;
#endif
        first.ballot = 3; retry.ballot = 4;
        send_to(first, PREPARE, ALL)
    }
    do
    :: delayed_replace(0)
    :: delayed_replace(1)
    :: delayed_replace(2)
    :: write(first, 0)
    :: write(first, 1)
    :: write(first, 2)
    :: reply(first, 0, !crashed)
    :: reply(first, 1, !crashed)
    :: reply(first, 2, !crashed)
    :: advance(first, ALL, !crashed)
    :: !stable && !crashed -> stable = true
    :: atomic { !stable && !crashed ->
        lostReply = decision;
        crashed = true;
        if :: live = 3 :: live = 5 :: live = 6 fi;
        send_to(retry, PREPARE, live)
    }
    :: write(retry, 0)
    :: write(retry, 1)
    :: write(retry, 2)
    :: reply(retry, 0, crashed)
    :: reply(retry, 1, crashed)
    :: reply(retry, 2, crashed)
    :: advance(retry, live, crashed)
    :: timeout ->
        assert((crashed -> retry.phase : first.phase) == DONE);
        assert(published && published == decision);
#ifdef LOST_REPLY
        assert(!(repaired && MAJ(oldVotes) && first.phase == DISCONNECT &&
                 first.votes == oldVotes && first.votes != live && !first.replies))
#endif
        break
    od
}

#define A 1
#define B 2
#define C 3
#define SURVIVING(p,q) ((q) == C -> (p) : (q))

/* Symbolic GUIDs: seven states fit in seven nibbles. X, Y, Z denote whole
 * states, OFF..OFF+3 distinguish the surviving primary/promoted pairs. */
#define NEXT_GUID(parent,tag) (((parent) << 4) | (tag))
#define OFF_TAG(p,q) (OFF + 2*((p)-A) + ((q)-A))
#define REJOIN_TAG 8
#define JOIN_TAG 9
#define SYNC_TAG 10
int guid[8];

/* Track the history needed by C. A and B have already caught up. */
byte pendingC, oldest = 1;
inline append_state(g, connected, durable, parent, tag) {
    byte i;
    guid[g] = NEXT_GUID(parent,tag);
    pendingC = pendingC | BIT(g);
    i = oldest;
    do
    :: i <= (g) ->
        if
#ifdef EARLY_TRIM
        :: connected ->
#else
        :: connected && i <= (durable) ->
#endif
            pendingC = pendingC & ~BIT(i)
        :: else -> skip
        fi;
        if
        :: i < (g) && !(pendingC & BIT(i)) -> oldest = i
        :: else -> skip
        fi;
        i++
    :: else -> break
    od
}

/* The disk schedules above project to the chosen chain and any lost reply.
 * A was primary. The RPC to disconnect C may also request new roles. */
#ifdef PROGRESS
byte disconnectState, returningState, disconnectTag;
int diskGuidC;
proctype Switch() {
#else
init {
#endif
    byte oldPromoted, requested, candidate, primary, promoted, p, q;
    byte base, checkpointC, generation, replies;
    int parentGuid;
    bool change, confirmed;
#ifdef PROGRESS
    /* Abstract the result of Prepare, including a previously chosen child. */
    select(published : OFF .. OFF+Z);
#else
    run Ballots();
    _nr_pr == 1;
#endif
    atomic {
        base = SLOT(published);
        checkpointC = 1;
        select(oldPromoted : A .. C);
        guid[1] = oldPromoted;
        primary = A; promoted = oldPromoted;
        if
        :: base > 1 ->
            append_state(2, true, 1, guid[1], (base == 3 -> Y : BODY(published)));
            if :: primary = B :: primary = A :: primary = C fi;
            select(promoted : A .. C)
        :: else -> skip
        fi;
        if
        :: base == 3 ->
            /* Y was chosen. Its checkpoint on C may still be missing. */
            if :: checkpointC = 2 :: skip fi;
            append_state(3, true, checkpointC, guid[2], Z)
        :: else -> skip
        fi;
        /* Dropping the old promoted pile resets the RPC's candidate to A. */
        requested = A;
        candidate = (oldPromoted == B -> B : A);
        if
        :: skip
        :: change = true; requested = B; select(candidate : A .. B)
        :: change = true; candidate = (candidate == A -> B : A)
        fi;
        p = requested; q = candidate;
#ifndef STALE_ROLES
        if
#ifdef RAW_PROMOTED
        :: p == A && q == oldPromoted && primary != C ->
#else
        :: p == A && q == SURVIVING(A,oldPromoted) && primary != C ->
#endif
            p = primary; q = SURVIVING(primary,promoted)
        :: else -> skip
        fi;
#endif
        if
        :: change || primary == C -> assert(p == requested && q == candidate)
        :: else ->
            assert(p == primary && q == (promoted == C -> primary : promoted))
        fi;

        generation = base + 1;
#ifdef STALE_GUID
        parentGuid = guid[1];
#else
        parentGuid = guid[base];
#endif
        append_state(generation, false, 0, parentGuid, OFF_TAG(p,q));
        if
        :: lostReply ->
            assert(lostReply == published);
            if
            :: guid[generation] != NEXT_GUID(guid[base],OFF_TAG(p,q)) -> generation++
            :: else -> skip
            fi;
            assert(generation == base + 1)
        :: else -> skip
        fi;

#ifdef PROGRESS
        disconnectState = generation;
        disconnectTag = OFF_TAG(p,q);
        diskGuidC = guid[checkpointC];
        returningState = checkpointC
#else
        /* Three of five disks vote on an identical queued request. */
        select(replies : 0 .. 31);
#ifdef LEGACY_CONFIRM
        confirmed = MAJ(replies & (replies-1));
#else
        confirmed = MAJ(replies & ALL);
#endif
        if
        :: (replies & 3) == 3 || (replies & 5) == 5 || (replies & 6) == 6 -> assert(confirmed)
        :: else -> assert(!confirmed)
        fi;
        append_state(generation + 1, false, 0, guid[generation], REJOIN_TAG);
        assert(oldest <= checkpointC)
#endif
    }
}

#ifdef PROGRESS
/* One bit per operation. Paxos fixes a single chain of decisions. Only a
 * successful installation lets a root publish a change of voters. */
#define FAILOVER 1
#define EDIT 2
#define MOVE 4
#define REJOIN 8
#define JOIN 16
#define SYNC 32
#define FINAL 64
#define HAS(mask,op) (((mask) & (op)) != 0)
#define QUORUM_READY (!HAS(chosen, JOIN) || bound)
#define IDLE (!busy && applied == chosen && QUORUM_READY)
#define NEED_COMMIT (MOVE|JOIN)
#define STATE(mask) (disconnectState + HAS(mask,REJOIN) + HAS(mask,JOIN) + HAS(mask,SYNC))
#define C_STATE (HAS(diskC,REJOIN) -> STATE(diskC) : returningState)
/* Either peer can be ahead after restart. Compare at the older generation. */
#define IN_HISTORY(c,a) ((c) >= oldest && (a) >= oldest)
#ifdef SKIP_REVERSE
#define REVERSE_MATCH(c,id,a) true
#else
#define REVERSE_MATCH(c,id,a) (((id) >> (4*((c)-(a)))) == guid[a])
#endif
#ifdef GENERATION_ONLY
#define COMPATIBLE(c,id,a) IN_HISTORY(c,a)
#else
#define COMPATIBLE(c,id,a) (IN_HISTORY(c,a) && ((c) <= (a) -> (id) == guid[c] : REVERSE_MATCH(c,id,a)))
#endif
/* Keep the same sequence of states but give it a different ancestor. */
#define OTHER_CHAIN(id,g) ((id) | (1 << (4*(g))))
#ifdef STALE_WRITE
#define CAN_APPLY true
#else
#define CAN_APPLY ((diskC & ~pendingWrite) == 0)
#endif
#ifndef CRASHES
#define CRASHES 2
#endif

byte chosen, installed, applied, disk, diskC;
byte busy, spare, pendingWrite;
int pendingGuid;
bool confirmedOff, bound, waiting, done;
#ifdef WITNESS_RECOVERY
byte cuts;
#endif

inline choose(op) {
    assert(!HAS(chosen,op));
    /* Accept advances the previous checkpoint on the voting quorum. */
    disk = chosen;
    if
    :: HAS(chosen, JOIN) -> diskC = chosen; diskGuidC = guid[STATE(chosen)]
    :: else -> skip
    fi;
    chosen = chosen | (op);
    busy = op;
    if
    :: !HAS(op, NEED_COMMIT) -> installed = chosen
    :: else -> skip
    fi
}

init {
    byte crashes;
    run Switch();
    returningState != 0;
    do
    :: atomic { crashes < CRASHES && !done ->
#ifdef WITNESS_RECOVERY
        if
        :: chosen != applied -> cuts = cuts | busy
        :: else -> skip
        fi;
#endif
        crashes++;
        applied = disk; busy = 0; bound = false; waiting = false
    }
    :: atomic { !busy && chosen != applied ->
        /* Recover the durable choice even if the last root lost every reply. */
#ifndef FORGET_CHOICE
        busy = chosen & ~disk;
        if
        :: busy == FAILOVER ->
            assert(guid[disconnectState] == NEXT_GUID(guid[disconnectState-1],disconnectTag))
        :: else -> skip
        fi
#else
        if :: installed == chosen -> busy = chosen & ~disk :: else -> skip fi
#endif
    }
    :: atomic { busy && QUORUM_READY && installed != chosen ->
        assert(HAS(busy, NEED_COMMIT));
        assert(busy != JOIN || diskC == disk);
        assert(busy != MOVE || spare == disk);
        installed = chosen
    }
    :: atomic { busy && QUORUM_READY && installed == chosen ->
        assert(!HAS(chosen, JOIN) || HAS(diskC, REJOIN));
        applied = installed; busy = 0
    }
    :: atomic { disk != applied && applied == installed -> disk = applied }
    :: atomic { IDLE && !chosen -> choose(FAILOVER) }
    /* The queued duplicate must finish before the failed pile returns. */
    :: atomic { IDLE && HAS(applied, FAILOVER) && !confirmedOff ->
#ifdef WAIT_OFFLINE
        bound;
#endif
        confirmedOff = true
    }
    :: atomic { IDLE && confirmedOff && !HAS(chosen, EDIT) -> choose(EDIT) }
    :: atomic { IDLE && confirmedOff && !HAS(chosen, MOVE) && spare != applied -> spare = applied }
    :: atomic { IDLE && confirmedOff && !HAS(chosen, MOVE) && spare == applied -> choose(MOVE) }
    :: atomic { IDLE && confirmedOff && !HAS(chosen, REJOIN) ->
        append_state(disconnectState + 1, false, 0, guid[disconnectState], REJOIN_TAG);
        choose(REJOIN)
    }
    :: atomic { HAS(applied, REJOIN) && !bound && COMPATIBLE(C_STATE,diskGuidC,STATE(applied)) ->
        bool acceptsFork;
        acceptsFork = COMPATIBLE(C_STATE,OTHER_CHAIN(diskGuidC,C_STATE),STATE(applied));
        assert(!acceptsFork);
        bound = true
    }
    /* Rejoin admission and the replica's RequireFresh share the root queue. */
    :: atomic { IDLE && bound && !HAS(chosen, JOIN) && !waiting && diskC != applied ->
        waiting = true
    }
    :: atomic { IDLE && bound && !pendingWrite && diskC != applied &&
#ifdef HOLD_QUEUE
                !waiting &&
#endif
                HAS(applied, REJOIN) ->
        pendingWrite = applied;
        pendingGuid = guid[STATE(applied)]
    }
    :: atomic { pendingWrite ->
        byte previous;
        previous = diskC;
        if
        :: CAN_APPLY -> diskC = pendingWrite; diskGuidC = pendingGuid
        :: else -> skip
        fi;
        assert((previous & diskC) == previous);
        previous = 0;
        pendingWrite = 0; pendingGuid = 0;
        waiting = false
    }
    :: atomic { IDLE && bound && !HAS(chosen, JOIN) && diskC == applied ->
        append_state(disconnectState + 2, false, 0, guid[disconnectState+1], JOIN_TAG);
        choose(JOIN)
    }
    :: atomic { IDLE && bound && HAS(chosen, JOIN) && !HAS(chosen, SYNC) ->
        append_state(disconnectState + 3, true, disconnectState + 1, guid[disconnectState+2], SYNC_TAG);
        choose(SYNC)
    }
    :: atomic { IDLE && bound && HAS(chosen, SYNC) && HAS(chosen, MOVE) && HAS(chosen, EDIT) &&
                !HAS(chosen, FINAL) -> choose(FINAL) }
    :: atomic { IDLE && bound && HAS(applied, FINAL) && disk == applied && diskC == applied && !pendingWrite ->
        assert(diskGuidC == guid[STATE(applied)]);
#ifdef WITNESS_RECOVERY
        assert(!(HAS(cuts, FAILOVER) && HAS(cuts, JOIN)));
#endif
        done = true; break
    }
    :: else -> break
    od
}

ltl next_replace { <> done }
#endif
