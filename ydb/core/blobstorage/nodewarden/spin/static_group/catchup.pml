/* C missed OFF (G3) and two legacy Replaces (G4,G5). A,B and a replica
 * confirmed G5. C runs the new binary until its own disk catches up. */
#define LATEST 5
#define REENABLED 6
#define CHILD 7

byte disk = 1;
byte accepted = 2;
bool reenabled, voted;

active proctype DelayedAccept() {
    atomic {
        if
        :: disk == 1 -> disk = 2; accepted = 3
        :: else -> skip
        fi
    }
}

active proctype EnableAgain() {
    if
    :: skip
    :: reenabled = true;
        atomic { disk = REENABLED; accepted = CHILD; voted = true }
    fi
}

active proctype Return() {
    byte before, vote, target = 4;
    do
    :: atomic { before = disk; vote = accepted };
        if
#ifndef SKIP_FRESH
        /* RequireFresh rejects the delayed G4 publication. Retry with G5. */
        :: reenabled -> break
        :: target < LATEST -> target = LATEST
#endif
        :: else ->
            atomic {
                if
#ifndef SKIP_CAS
                :: before != disk || vote != accepted -> skip
#endif
                :: else ->
                    disk = target;
                    accepted = 0;
                    assert(!voted || accepted == CHILD);
                    assert(target == LATEST);
                    break
                fi
            }
        fi
    od;
    assert(reenabled || (disk == LATEST && !accepted))
}
