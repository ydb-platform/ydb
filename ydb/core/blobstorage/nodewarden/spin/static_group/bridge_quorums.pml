/* Three voters per pile. A is the only authorized survivor until rejoin.
 * The old decision and the new Prepare can be on either side of the cut. */
#define A(m) ((m) & 7)
#define B(m) (((m) >> 3) & 7)
#define COUNT(m) (((m)&1) + (((m)>>1)&1) + (((m)>>2)&1))
#ifdef POOLED
#define BOTH(m) (COUNT(A(m)) + COUNT(B(m)) >= 4)
#else
#define BOTH(m) (COUNT(A(m)) >= 2 && COUNT(B(m)) >= 2)
#endif
#define QUORUM(m) (BOTH(m) || (!B(m) && COUNT(A(m)) >= 2))

init {
    byte votes, prepare;
    atomic {
        select(votes : 0 .. 63);
        select(prepare : 0 .. 63);
        if
        :: QUORUM(votes) && QUORUM(prepare) -> assert(votes & prepare)
#ifdef OPPOSITE
        :: QUORUM(votes) && !A(prepare) && COUNT(B(prepare)) >= 2 -> assert(votes & prepare)
#endif
        :: else -> skip
        fi
    }
}
