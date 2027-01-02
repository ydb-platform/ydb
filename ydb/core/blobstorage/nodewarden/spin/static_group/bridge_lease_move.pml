/* G1 voters ABC move to BCD in G2. Only CD confirm G3, which retires a grant kept by G2. */
#define OLD 7
#define NEW 14
#define CD 12
#define PAIR(m) (((m) & ((m)-1)) != 0)
#define TTL 2
#define MARGIN 1
#define FULL (TTL + MARGIN)

byte parent, child, beat, acks, sentAt, elapsed;
bool applied;
#define CONFIRMED (child == CD)
#define VOTERS (beat == 1 -> OLD : NEW)
#define FENCED ((beat == 1 -> parent : 0) | child)

inline verify() {
    assert(!applied || !PAIR(acks) || elapsed >= sentAt + FULL)
}

inline ack(d) {
    atomic {
        beat && (d & VOTERS) && !(d & (acks | FENCED)) ->
        acks = acks | d;
        verify()
    }
}

init {
    do
    :: atomic { !parent ->
#ifdef UNPROVEN_PARENT
        parent = 4  /* one local copy, no G1 majority */
#else
        if :: parent = 3 :: parent = 5 :: parent = 6 fi
#endif
    }
    :: atomic { parent && !(child & 4) -> child = child | 4 }
    :: atomic { parent && !(child & 8) -> child = child | 8 }
    :: atomic { !beat -> beat = 1; sentAt = elapsed }
    :: atomic { !beat && parent -> beat = 2; sentAt = elapsed }
    :: ack(1)
    :: ack(2)
    :: ack(4)
    :: ack(8)
    /* A beat may have been sent just before the last vote. */
#ifdef START_AT_PARENT
    :: parent && elapsed < FULL -> elapsed++
#else
    :: CONFIRMED && elapsed < FULL -> elapsed++
#endif
    :: atomic { CONFIRMED && !applied &&
#ifdef REQUIRE_OLD
        PAIR(child & OLD) &&
#endif
#ifdef REPORTS_ONLY
        /* No responding node saw the old beat. */
        (!(acks & child) || elapsed >= FULL)
#elif defined(NO_MARGIN)
        (elapsed >= TTL && (!(acks & child) || elapsed >= FULL))
#else
        elapsed >= FULL
#endif
        -> applied = true; verify()
    }
    :: timeout -> assert(applied); break
    od
}
