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

init {
    short votes, prepare;
    byte surviving, rejoined;
    atomic {
        select(votes : 0 .. 511);
        select(prepare : 0 .. 511);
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
