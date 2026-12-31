/* Three piles with three voters each. Until rejoin, the administrator
 * isolates C, then B (or both at once). A always survives. */
#define A(m) ((m) & 7)
#define B(m) (((m) >> 3) & 7)
#define C(m) (((m) >> 6) & 7)
#define COUNT(m) (((m)&1) + (((m)>>1)&1) + (((m)>>2)&1))
#define PAIR(m) (COUNT(m) >= 2)
#ifdef PRIMARY_ONLY
#define AB(m) PAIR(A(m))
#else
#define AB(m) (PAIR(A(m)) && PAIR(B(m)))
#endif
#ifdef POOLED
#define ABC(m) (COUNT(A(m)) + COUNT(B(m)) + COUNT(C(m)) >= 5)
#else
#define ABC(m) (PAIR(A(m)) && PAIR(B(m)) && PAIR(C(m)))
#endif
#define QUORUM(m) (ABC(m) || (!C(m) && (AB(m) || (!B(m) && PAIR(A(m))))))
#ifdef EARLY_REJOIN
#define REJOIN(m) (PAIR(A(m)) && !B(m) && !C(m))
#else
#define REJOIN(m) (PAIR(A(m)) && PAIR(B(m)) && PAIR(C(m)))
#endif

/* Reuse one pile slot: A survives, B and C are the old and new disks of that slot. */
mtype = { INACTIVE, DISCONNECTED, NOT_SYNCHRONIZED_1, NOT_SYNCHRONIZED_2 };
#ifdef VOTE_WHEN_ALLOCATED
#define VOTERS(state, group) ((state) != INACTIVE -> (group) : 0)
#elif defined(SKIP_REJOIN_COMMIT)
#define VOTERS(state, group) 0
#else
#define VOTERS(state, group) ((state) == NOT_SYNCHRONIZED_2 -> (group) : 0)
#endif

inline replace_pile(replies, nextRead) {
    short removed, added, source, target;
    byte acks, recovered;
    removed = VOTERS(DISCONNECTED, 7 << 3);
    added = VOTERS(DISCONNECTED, 7 << 6);
    source = VOTERS(NOT_SYNCHRONIZED_1, 7 << 6);
    target = VOTERS(NOT_SYNCHRONIZED_2, 7 << 6);
    assert(removed == VOTERS(INACTIVE, 0) && removed == added && added == source);
    acks = C(replies & target);
#ifdef REUSE_SLOT
    acks = acks | B(replies);
#endif
    /* Accept on A alone is sufficient only while the voter set is unchanged.
     * After Commit, the new pile must be able to recover without A. */
    if
    :: PAIR(A(replies)) && (source == target || PAIR(acks)) && PAIR(C(nextRead)) ->
        recovered = C(replies) & C(nextRead);
        assert(recovered)
    :: else -> skip
    fi
}

init {
    short votes, prepare;
    byte surviving, rejoined;
    atomic {
        select(votes : 0 .. 511);
        select(prepare : 0 .. 511);
        replace_pile(votes, prepare);
        if
        :: QUORUM(votes) && QUORUM(prepare) -> assert(votes & prepare)
#ifdef OPPOSITE
        :: QUORUM(votes) && !A(prepare) && PAIR(B(prepare)) -> assert(votes & prepare)
#endif
        :: else -> skip
        fi;
        /* A can fail after A and B have completed the switch together. */
        if
        :: AB(votes) && !C(votes) && PAIR(B(prepare)) ->
            surviving = B(votes) & B(prepare);
            assert(surviving)
        :: else -> skip
        fi;
        /* Once B and C have rejoined, either can be the sole survivor. */
        if
        :: REJOIN(votes) && (PAIR(B(prepare)) || PAIR(C(prepare))) ->
            rejoined = (B(votes) & B(prepare)) | (C(votes) & C(prepare));
            assert(rejoined)
        :: else -> skip
        fi
    }
}
