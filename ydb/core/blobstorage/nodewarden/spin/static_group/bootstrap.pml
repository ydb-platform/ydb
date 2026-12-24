/* G0 fixes three DCs with three disks each. Two roots propose different
 * initial layouts. Each layout can independently meet its storage quorum.
 * The founding vote survives group moves on the original physical disks. */
#define ALL 511
#define TWO(x) (((x) & ((x) - 1)) != 0)
#define DC(m, i) (((m) >> (3 * (i))) & 7)
#define COUNT(m) (TWO(DC(m, 0)) + TWO(DC(m, 1)) + TWO(DC(m, 2)))
#define GLOBAL(m) (COUNT(m) >= 2)

#ifdef WEAK_BOOTSTRAP
#define FOUND(m) GLOBAL(m)
#else
#define FOUND(m) (COUNT(m) == 3)
#endif

#ifdef SELF_AUTHORIZE
/* The target accepts its own layout without consulting any founder. */
#define CAN_START(m) ((m) == 0)
#else
#define CAN_START(m) FOUND(m)
#endif

init {
    short accepted, prepared, surviving, possible;
    byte lost;
    bool firstChosen, adopted, complete;

    atomic {
        /* Ballot 1 may have durable votes still awaiting delivery. */
        select(accepted : 0 .. ALL);
        complete = FOUND(accepted);
        select(lost : 0 .. 2);
        surviving = accepted & ~(7 << (3 * lost));

        /* Ballot 2 starts on an arbitrary subset of the original roster.
         * Its promises exclude further votes in ballot 1 on those disks. */
        select(prepared : 0 .. ALL);
        if
        :: GLOBAL(prepared) && complete ->
            assert((prepared & surviving) != 0)
        :: else -> skip
        fi;
        if
        :: CAN_START(prepared) ->
            possible = accepted | (ALL ^ prepared);
            firstChosen = FOUND(possible);
            adopted = (prepared & surviving) != 0;
            assert(!firstChosen || adopted);
        :: else -> skip
        fi
    }
}
