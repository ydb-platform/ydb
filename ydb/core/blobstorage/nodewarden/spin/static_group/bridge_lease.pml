/* The old root can confirm one last beat using previously sent replies.
 * Its lease runs from send time. B has already acknowledged the beat.
 * In A three of five nodes in one DC host the static group, one disk per
 * node. The transition still writes to the old layout. After activation
 * both votes and beats use only static voters. Expiry abstracts a full TTL. */
#define TWO(m) (((m) & ((m)-1)) != 0)
#define STATIC(m) TWO((m) & 7)
#define DISKS(m) TWO((m) & ((m)-1))
#ifdef OLD_BEATS
#define BEAT(m) DISKS(m)
#else
#define BEAT(m) STATIC(m)
#endif
#ifdef JOINT
#define RETIRE(m) (STATIC(m) && DISKS(m))
#else
#define RETIRE(m) STATIC(m)
#endif
#ifdef STALE_ACK
#define CAN_ACK(d) true
#else
#define CAN_ACK(d) (!(votes & (d)))
#endif

byte votes, acks;
bool sent, beforeQuorum, expired, applied;

inline verify() {
    assert(!(applied && BEAT(acks)) || (beforeQuorum && expired))
}

inline node(bitmask) {
    atomic {
        if
        :: !(votes & bitmask) -> votes = votes | bitmask
        :: sent && !(acks & bitmask) && CAN_ACK(bitmask) -> acks = acks | bitmask; verify()
        fi
    }
}

init {
    do
    :: node(1)
    :: node(2)
    :: node(4)
#ifdef OLD_BEATS
    :: node(8)
    :: node(16)
#endif
    :: atomic { !sent -> sent = true; beforeQuorum = !RETIRE(votes) }
    :: RETIRE(votes) && !expired -> expired = true
#ifdef SKIP_GATE
    :: RETIRE(votes) && !applied -> applied = true; verify()
#else
    :: expired && !applied -> applied = true; verify()
#endif
    :: timeout -> assert(applied); break
    od
}
