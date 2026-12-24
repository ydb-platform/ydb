/* One block-4-2 group. Each publication below abstracts a successful quorum
 * decision. The returning keeper knows a dead address and one relay, but no
 * new voter. The relay is bound to the current root throughout recovery. */
#ifndef LEGACY_GATE
#define LEGACY_GATE 0
#endif
#ifndef NO_CONTACT
#define NO_CONTACT 0
#endif
#define SIZE 8
#define OLD ((1 << SIZE) - 1)
#define NEW (OLD << SIZE)
#define LAST (2 + SIZE)

int group = OLD;
int advanced;
byte published = 1;
byte cached = 1;
byte child = 1;
bit healed;

chan bindRequest = [1] of {byte};
chan push = [1] of {byte};
chan reversePush = [1] of {byte};
chan update = [1] of {byte};

active proctype Cluster() {
    int online = OLD;
    int slot = 1;
    byte reported;

    /* Replace adds hosts while all of their PDisks are still offline. */
    (group & online) == group;
    published++;
    do
    :: slot <= OLD ->
        online = online | (slot << SIZE);
        group = (group & ~slot) | (slot << SIZE);
        assert((group & online) == group);
        advanced = advanced | group;
        published++;
        slot = slot << 1
    :: else -> break
    od;
    assert(group == NEW);
    healed = 1;

    push?reported;
    if
    :: reported < published -> reversePush!published
    :: else -> skip
    fi
}

active proctype Relay() {
    byte generation;
    bindRequest?generation;
    push!generation;
    reversePush?generation;
    update!generation
}

active proctype ReturningTree() {
    bit connectedQuorum;
    bit prepareFailed;
    bit nextPeer;
    byte oldVotes;
    byte disk;
    byte received;

    healed;
    for (disk : 0 .. SIZE-1) {
        if
        :: !(advanced & (1 << disk)) -> oldVotes++
        :: else -> skip
        fi
    };
    if
    :: connectedQuorum = 0
    :: connectedQuorum = 1
    fi;
    do
    :: connectedQuorum && (LEGACY_GATE || !prepareFailed) ->
        prepareFailed = (oldVotes <= SIZE/2)
    :: else ->
        nextPeer = 1 - nextPeer;
        if
        :: !nextPeer && !NO_CONTACT -> bindRequest!cached; break
        :: else -> skip
        fi
    od;
    update?received;
    assert(received > cached && received <= published);
    cached = received;
    child = cached
}

ltl catch_up { <> (healed && cached == LAST && child == LAST) }
