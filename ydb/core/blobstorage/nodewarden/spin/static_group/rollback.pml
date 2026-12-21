/* A,B,C vote. D is a retired voter, E a replica. The old protocol needs
 * two static disks and three configured disks. One crash loses replies
 * and volatile state, but no completed writes. No concurrent mutations
 * or disk replacements during the transition. */
#define STATIC 7
#define ALL 31
#define BIT(d) (1 << (d))
#define TWO(m) (((m) & ((m) - 1)) != 0)
#define VOTES(m) TWO((m) & STATIC)
#define LEGACY(m) (VOTES(m) && TWO((m) & ((m) - 1)))

byte online, promises, exitVotes, installed, observed;
bool crashed;
mtype = { ENABLE, VOTING, INSTALL, RESTART, DOWNGRADE };
mtype phase = ENABLE;

inline install(i) {
    atomic {
        (online & BIT(i)) && !(observed & BIT(i)) ->
        if
        :: !(installed & BIT(i)) ->
            assert(VOTES(exitVotes));
            installed = installed | BIT(i);
#ifndef KEEP_PROMISE
            promises = promises & ~BIT(i);
#endif
        :: else -> observed = observed | BIT(i)
        fi
    }
}

init {
    byte root, reads, upgraded, accepted;
    byte base = 1;
    bool delayed = true;
    do
    :: phase == ENABLE ->
        atomic {
            select(upgraded : 0 .. ALL);
            select(reads : 0 .. ALL);
            if
#ifdef MIXED
            :: LEGACY(reads) && VOTES(reads & upgraded) ->
#else
            :: LEGACY(reads) && upgraded == ALL ->
#endif
                reads = 0;
                phase = VOTING
            :: else -> break
            fi
        }
    :: phase == VOTING ->
        atomic {
            /* G1 enabled voting. G2 got OK before its checkpoints. */
            select(accepted : 0 .. STATIC);
            select(reads : 0 .. ALL);
            select(root : 0 .. 2);
            if
            :: VOTES(accepted) && !(accepted & ~upgraded) && (reads & BIT(root)) ->
                if
                :: upgraded & BIT(root) ->
                    if
                    :: VOTES(reads & upgraded) ->
                        assert((reads & upgraded & accepted) != 0);
#ifndef SKIP_RECOVERY
                        base = 2
#endif
                    :: else -> break
                    fi
                :: else ->
                    /* A pre-voting root ignores AcceptedBallot. */
                    if
                    :: LEGACY(reads) -> assert(base == 2)
                    :: else -> skip
                    fi;
                    break
                fi;
                root = 0; accepted = 0; reads = 0;
                promises = STATIC | BIT(3);
                if
                :: online = ALL
                :: online = ALL & ~BIT(2)
                fi;
                select(exitVotes : 0 .. STATIC);
                exitVotes = exitVotes & online;
                if
                :: VOTES(exitVotes) -> phase = INSTALL
                :: else -> phase = RESTART
                fi
            :: else -> break
            fi
        }
    :: phase == INSTALL ->
#ifdef EARLY_OK
        phase = DOWNGRADE
#else
        if
        :: !crashed -> observed = 0; phase = RESTART
        :: delayed ->
            delayed = false;
            /* A write submitted with D's pre-transition metadata. */
#ifdef LATE_WRITE
            installed = installed & ~BIT(3)
#else
            if
            :: !(installed & BIT(3)) -> promises = promises | BIT(3)
            :: else -> skip
            fi
#endif
        :: install(0)
        :: install(1)
        :: install(2)
        :: install(3)
        :: install(4)
#ifdef STATIC_ONLY
        :: VOTES(observed) -> phase = DOWNGRADE
#else
        :: LEGACY(observed) -> phase = DOWNGRADE
#endif
        fi
#endif
    :: phase == RESTART ->
        atomic {
            /* C may still be offline. Clean disks no longer answer Prepare.
             * A published checkpoint can be discovered by CollectConfigs. */
            crashed = true;
#ifndef PREPARE_ONLY
            if
            :: installed -> phase = INSTALL
            :: else -> skip
            fi;
#endif
            if
            :: phase == RESTART ->
                assert(VOTES(online & ~installed));
                select(reads : 0 .. STATIC);
                if
                :: VOTES(reads) && !(reads & (installed | ~online)) ->
                    assert(!VOTES(exitVotes) || (reads & exitVotes));
                    /* Replay the decision or retry the same Replace. */
                    exitVotes = reads; reads = 0; phase = INSTALL
                :: else -> break
                fi
            :: else -> skip
            fi
        }
    :: phase == DOWNGRADE ->
        atomic {
            assert(base + 1 == 3);
            assert(!VOTES(STATIC & ~installed));
            assert((observed & ~installed) == 0);
            assert((observed & promises) == 0);
            assert(LEGACY(observed));
            /* Subsequent reads must discover OFF. Only cleaned disks are
             * ready to run the old writer until the rest catch up. */
            select(reads : 0 .. ALL);
            if
            :: LEGACY(reads) ->
                assert((reads & installed) != 0);
#ifdef DIRECT_DOWNGRADE
                assert(LEGACY(reads & ~promises))
#endif
            :: else -> skip
            fi;
            break
        }
    od
}
