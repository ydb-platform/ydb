/* Both piles are synchronized. Assume B already voted for the last Replace
 * before disappearing. Neither failover root can read those votes.
 * A has three fixed voters. X and Y compete for the same generation,
 * Z follows Y. OFF + v disconnects B and preserves v as its parent.
 * The second root retries the same admin request on any live pair.
 * Both the voter and storage thresholds here are two of three. */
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

Round first, retry;
byte promise[3], accepted[3], acceptedAt[3];
byte live;
bool crashed;
bool stable;

/* Observers only. Recovery reads the disks, never these quorums. */
byte oldVotes, adopted, decision, published;
#ifdef LOST_REPLY
bool repaired;
#endif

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
                /* A separate write of the chosen parent. A crash can leave
                 * just this marker on the disk, without a vote for the child. */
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
        /* No older write can change the snapshot after a durable promise. */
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

init {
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
