/* A promised H on G1, then lost its metadata. Its reply is still in flight.
 * B,C know only L < H. They confirm G1, choose G2 and restore A with G2.
 * L can now propose X. H would propose Y unless it learns about X. */
#define G1 1
#ifdef FRESH_ONLY
#define RESTORED G1
#else
#define RESTORED 2
#endif
#define A 1
#define B 2
#define C 4
#define MAJORITY(m) (((m) & ((m)-1)) != 0)

byte promisedH, votesX;
mtype = { REPLAY, PREPARE, ACCEPT };

proctype AcceptX(byte disk) {
    atomic {
        if
        :: !(promisedH & disk) -> votesX = votesX | disk
        :: else -> skip
        fi
    }
}

inline reply(d) {
    atomic {
        !(replies & d) ->
        replies = replies | d;
        promisedH = promisedH | d;
        inheritedX = inheritedX || (phase == PREPARE && (votesX & d))
    }
}

inline quorum(op) {
    phase = op;
    inheritedX = false;
    replies = 0;
    do
    :: reply(A)
    :: reply(B)
    :: reply(C)
    :: MAJORITY(replies) -> break
    od
}

init {
    byte replies;
    mtype phase;
    bool inheritedX;
    byte checkpoint = G1;
    atomic { run AcceptX(A); run AcceptX(B); run AcceptX(C) }

    /* H collects A's old promise and C's current one (B by symmetry).
     * Accepting X installs its parent even before the background write. */
    atomic {
        promisedH = C;
        inheritedX = (votesX & C) != 0;
        if
        :: checkpoint = RESTORED
        :: !inheritedX -> skip
        fi
    }
    if
#ifndef REUSE_CHECKPOINT
    :: checkpoint > G1 -> quorum(PREPARE)
#endif
    :: checkpoint < RESTORED ->
        quorum(REPLAY);
#ifndef REUSE_REPLAY
        quorum(PREPARE)
#endif
    :: else -> skip
    fi;
    if
    :: inheritedX -> skip
    :: else -> quorum(ACCEPT); assert(!MAJORITY(votesX))
    fi
}
