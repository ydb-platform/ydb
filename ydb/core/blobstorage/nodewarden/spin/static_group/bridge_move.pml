/* Three piles. C is isolated, B may be isolated too. In A one voter
 * moves from bit 0 to bit 3. B keeps bits 4..6. Quorums are two of three.
 *
 * The first failover root has seen an interrupted MOVE. Enumerate durable
 * cuts of its re-Accept, Commit and disconnect, losing all replies on crash.
 * The next root retries the same switch, but may build a different body.
 * bridge.pml covers delayed writes and ballot ordering within a layout. */
#define OLD 7
#define NEW 14
#define B 112
#define PAIR(m) (((m) & ((m)-1)) != 0)
#define QUORUM(m,a) (PAIR((m) & (a)) && (!keepB || PAIR((m) & B)))

bool keepB;
byte accepted, pending, child;
byte oldRead, newRead, transfer;
bool chosen, moved, inherited;

inline choose_quorum(mask, shift) {
    if
    :: mask = 3 << shift
    :: mask = 5 << shift
    :: mask = 6 << shift
    fi;
    if
    :: keepB ->
        if
        :: mask = mask | (3 << 4)
        :: mask = mask | (5 << 4)
        :: mask = mask | (6 << 4)
        fi
    :: else -> skip
    fi
}

inline write_subset(mask, shift) {
    byte a, b;
    select(a : 0 .. 7);
    if
    :: keepB -> select(b : 0 .. 7)
    :: else -> b = 0
    fi;
    mask = (a << shift) | (b << 4)
}

init {
    atomic {
        if :: keepB = true :: keepB = false fi;
#ifdef TARGET_ONLY
        write_subset(accepted, 1);
        chosen = QUORUM(accepted, NEW);
#else
        write_subset(accepted, 0);
        chosen = QUORUM(accepted, OLD);
#endif
        if
        :: chosen ->
            write_subset(pending, 1);
            if
            :: QUORUM(pending, NEW) ->
                write_subset(child, 1);
                /* A child write also installs its parent locally. */
                pending = pending | child
            :: else -> skip
            fi
        :: else -> skip
        fi
    }

    /* The replacement root may start with a stale layout. A pending
     * installation (including a hint from the spare) authorizes recovery
     * from the destination even if the old majority is no longer live. */
    atomic {
        if
        :: choose_quorum(oldRead, 0)
        :: pending -> oldRead = 0
        fi;
        if
        :: !oldRead || (oldRead & pending) ->
            /* Keep the authorized checkpoint even if a different Prepare
             * majority misses the one completed installation. */
            moved = true;
#ifdef TRUST_OLD_PREPARE
            if
            :: oldRead -> newRead = oldRead
            :: else -> choose_quorum(newRead, 1)
            fi
#else
            choose_quorum(newRead, 1)
#endif
        :: oldRead && !(oldRead & pending) ->
            /* No installation reported. Choose the accepted parent across
             * the survivors, re-Accept on the source, then transfer it. */
            moved = (oldRead & accepted) != 0;
            if
            :: moved ->
                accepted = accepted | oldRead;
                assert(QUORUM(accepted, OLD));
#ifndef SKIP_TRANSFER
                choose_quorum(transfer, 1);
                pending = pending | transfer;
#endif
#ifndef SKIP_NEW_PREPARE
                choose_quorum(newRead, 1);
                /* Prepare must find the installed parent on the destination. */
                assert(newRead & pending)
#else
                newRead = oldRead
#endif
            :: else -> skip
            fi
        fi;
        assert(!chosen || moved);
        /* Replaying Commit must not erase a later accepted child. */
        inherited = (newRead & child) != 0;
        assert(!QUORUM(child, NEW) || inherited)
    }
}
