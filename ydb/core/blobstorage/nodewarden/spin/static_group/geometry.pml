/* One physical PDisk per failure domain. Position i changes from bit i
 * to bit N+i. Check any historical layout against a returning old root.
 * The former voter must retain its accept or a later installed generation. */
#define DC(m,i) (((m) >> (3*(i))) & 7)
#define COUNT3(x) (((x)&1) + (((x)>>1)&1) + (((x)>>2)&1))
#define COUNT(m) (COUNT3(DC(m,0)) + COUNT3(DC(m,1)) + COUNT3(DC(m,2)))
#define MAJORITY(m) (COUNT(m) >= 5)

#ifdef MIRROR
#define N 9
#define LAST 8
#define ALL 511
#define FULL(m,i) (DC(m,i) == 7)
#define PAIR(m,i) (COUNT3(DC(m,i)) >= 2)
#define STORAGE(m) ((FULL(m,0) || FULL(m,1) || FULL(m,2)) && (PAIR(m,0)+PAIR(m,1)+PAIR(m,2) >= 2))
#else
#define N 8
#define LAST 7
#define ALL 255
#define DISKS_4_TO_8 (ALL & ~7)
#define STORAGE(m) (COUNT(m) >= 6)
#endif

#define MOVED(k) ((1 << (k))-1)
#define PHYSICAL(m,k) (((m) & ~MOVED(k)) | (((m) & MOVED(k)) << N))

init {
    int writes, readSet, witnesses, available;
    byte slot;
    atomic {
#ifndef MIRROR
        /* Move disk 1 to 9 with only 4..9 responding. */
        assert(MAJORITY(DISKS_4_TO_8) && !STORAGE(DISKS_4_TO_8) && STORAGE(DISKS_4_TO_8 | 1));
#endif
        select(slot : 0 .. LAST);
        select(writes : 0 .. ALL);
        select(readSet : 0 .. ALL);
#ifdef TARGET_ONLY
        /* A move authorized solely by the destination. */
        if
        :: STORAGE(writes) && STORAGE(readSet) ->
            witnesses = PHYSICAL(writes,slot+1) & PHYSICAL(readSet,slot);
            assert(witnesses != 0)
        :: else -> skip
        fi
#else
        if
        :: MAJORITY(writes) && MAJORITY(readSet) ->
            witnesses = PHYSICAL(writes,slot) & PHYSICAL(readSet,slot);
#ifdef REUSE_PATH
            /* An erased source voter rejoins with the same path. */
            witnesses = witnesses & ~(1 << slot);
#endif
            assert(witnesses != 0)
        :: else -> skip
        fi;

        /* Root crash after an arbitrary subset of authorized Commit writes.
         * Recovery can see an install before checking the source quorum. */
        if
        :: STORAGE(readSet) ->
            available = readSet & ~(1 << slot);
            if
            :: STORAGE(writes) ->
                assert((writes & readSet) != 0);
#ifdef REQUIRE_OLD
                assert(MAJORITY(available))
#endif
            :: else -> skip
            fi;
#if !defined(MIRROR) || defined(REQUIRE_PROGRESS)
            assert(MAJORITY(available) || (writes & readSet) != 0)
#endif
        :: else -> skip
        fi;
        if
        :: STORAGE(writes) && MAJORITY(readSet) ->
            assert((writes & readSet) != 0)
        :: else -> skip
        fi
#endif
    }
}
