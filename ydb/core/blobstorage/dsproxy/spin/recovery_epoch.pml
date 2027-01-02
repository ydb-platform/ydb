/*
 * One DSProxy request within cooldown, all VDisks upgraded.
 * A Member runs one enabled event at a time, including delivery of an
 * already formed reply. See README.md for quorum projections and controls.
 */
#ifdef BLOCK42
#define BLOCK
#define N 6
#define QUORUM 6
#define BASELINES 4
#define LOSSES 1
#define CAN_WIPE(i) (i == 0)
#else
#define N 3
#define LOSSES 2
#ifdef BLOCK
#define QUORUM 2
#define BASELINES 2
#define CAN_WIPE(i) (recovering == 0)
#else
#define QUORUM 3
#define BASELINES 1
#define CAN_WIPE(i) true
#endif
#endif

/* VDisk state. known is a block record or evidence of the blob in Hull.
 * It is never consulted by the proxy. A snapshot carries no blob payload. */
byte epoch[N];
byte guid[N];
bool known[N];
byte recovery[N]; /* self and the donors already sampled, zero when serving */
byte donors[N];
byte recovering;
byte wipes;

/* With one outstanding request per disk, the only observable property
 * of its issue count is whether it differs from NumRecoveryEpochMismatches.
 * This equality can change only on a mismatch or a new send. */
mtype = { Deferred, Write, WriteReply, Status, StatusReply, Vote };
mtype phase[N];
byte sampled[N];
bool stale[N];
byte ackGuid[N];
byte replyGuid[N];
byte replyEpoch[N];
bool ok;

#ifdef WITNESS
bool retried;
#endif
#ifdef STATUS_ERROR
bool failed;
#endif

inline send_write(d) {
    phase[d] = Write;
    stale[d] = false;
#ifdef EARLY_STAMP
    replyEpoch[d] = epoch[d];
#endif
    printf("send write %d\n", d)
}

/* ProcessReplyWithCooldown waits for a candidate quorum. Put checks for
 * expired records after each event. Both exclude every stale vote. */
inline evaluate() {
    byte votes;
    byte k;
    votes = 0;
    for (k : 0 .. N-1) {
        votes = votes + (phase[k] == Vote)
    }
    if
#ifdef BLOCK
    :: votes >= QUORUM ->
#else
    :: true ->
#endif
        for (k : 0 .. N-1) {
            if
            :: phase[k] == Vote && stale[k] ->
                phase[k] = Status;
                stale[k] = false;
                votes--;
                printf("send status %d\n", k)
            :: else -> skip
            fi
        };
        ok = votes >= QUORUM;
        if
        :: ok -> printf("proxy OK\n")
        :: else -> skip
        fi
#ifdef BLOCK
    :: else -> skip
#endif
    fi;
    votes = 0;
    k = 0
}

/* Only successful data replies go through CompareRecoveryEpoch.
 * The queue's live value is irrelevant once SampleRecoveryEpochs ran. */
#ifdef IGNORE_UNKNOWN
#define CHECK_SAMPLE(d) (sampled[d] != 0)
#else
#define CHECK_SAMPLE(d) true
#endif

inline receive_write(d) {
    byte j;
    printf("write reply %d guid %d epoch %d sampled %d\n",
           d, replyGuid[d], replyEpoch[d], sampled[d]);
    if
    :: replyEpoch[d] != 0 && replyEpoch[d] != sampled[d] && CHECK_SAMPLE(d) ->
        sampled[d] = replyEpoch[d];
        printf("epoch mismatch on %d\n", d);
        for (j : 0 .. N-1) {
            stale[j] = true
        };
        j = 0
    :: else -> skip
    fi;
    replyEpoch[d] = 0;
    ackGuid[d] = replyGuid[d];
    phase[d] = Vote
}

inline receive_status(d) {
    printf("status reply %d guid %d stale %d\n", d, replyGuid[d], stale[d]);
    if
#ifndef IGNORE_GUID
    :: replyGuid[d] != ackGuid[d] ->
        ackGuid[d] = 0;
#ifdef WITNESS
        if
        :: recovery[d] == 0 && !known[d] && replyGuid[d] == guid[d] -> retried = true
        :: else -> skip
        fi;
#endif
        send_write(d)
    :: else ->
#else
    :: true ->
#endif
#ifdef RECEIPT_TIME
        stale[d] = false;
#endif
        phase[d] = Vote
    fi
}

#define CAN_DONATE(src,dst) (recovery[src] == 0 && recovery[dst] != 0 && !(recovery[dst] & (1 << src)))

/* LostDataRecovery on the donor's Skeleton mailbox. No incremental
 * propagation is needed for the check. Individual snapshots can race. */
inline baseline(src,dst) {
#ifndef NO_FENCE
    epoch[src]++;
#endif
    printf("baseline %d -> %d epoch %d contains %d\n", src, dst, epoch[src], known[src]);
    known[dst] = known[dst] || known[src];
    recovery[dst] = recovery[dst] | (1 << src);
    donors[dst]++
}

proctype Member(byte i) {
end:
    do
    :: atomic {
        !ok && wipes < LOSSES && recovery[i] == 0 && CAN_WIPE(i) ->
        wipes++;
        recovering++;
        recovery[i] = 1 << i;
        known[i] = false;
        guid[i]++;
        epoch[i]++;
        printf("wipe %d new guid %d\n", i, guid[i])
    }
    :: atomic { CAN_DONATE(i,0) -> baseline(i,0) }
#ifndef BLOCK42
    :: atomic { CAN_DONATE(i,1) -> baseline(i,1) }
    :: atomic { CAN_DONATE(i,2) -> baseline(i,2) }
#endif
    :: atomic {
        donors[i] >= BASELINES ->
        recovery[i] = 0;
        donors[i] = 0;
        recovering--;
        printf("recovered %d knows %d\n", i, known[i])
    }
    :: atomic {
        !ok && phase[i] == Deferred ->
#ifdef RESAMPLE
        sampled[i] = epoch[i];
#endif
        send_write(i)
    }
    :: atomic {
        !ok && phase[i] == Write && recovery[i] == 0 ->
        known[i] = true;
        replyGuid[i] = guid[i];
#ifndef EARLY_STAMP
        replyEpoch[i] = epoch[i];
#endif
#ifdef LEGACY
        if :: i == 1 -> replyEpoch[i] = 0 :: else -> skip fi;
#endif
        phase[i] = WriteReply;
        printf("apply %d guid %d epoch %d\n", i, replyGuid[i], replyEpoch[i])
    }
    :: atomic {
        !ok && phase[i] == Status && recovery[i] == 0 ->
        replyGuid[i] = guid[i];
        phase[i] = StatusReply;
        printf("answer status %d guid %d\n", i, replyGuid[i])
    }
#ifdef STATUS_ERROR
    :: atomic {
        !ok && phase[i] == Status && !failed ->
        failed = true;
        replyGuid[i] = 0;
        phase[i] = StatusReply
    }
#endif
    :: atomic {
        !ok && (phase[i] == WriteReply || phase[i] == StatusReply) ->
        if
        :: phase[i] == WriteReply -> receive_write(i)
        :: else -> receive_status(i)
        fi;
        replyGuid[i] = 0;
        evaluate()
    }
    od
}

init {
    byte d;
    atomic {
        for (d : 0 .. N-1) {
            guid[d] = 1;
            epoch[d] = 1;
#ifdef BLOCK42
            sampled[d] = epoch[d];
#elif defined(IGNORE_UNKNOWN) || defined(LEGACY)
            sampled[d] = (d == 1 -> 0 : epoch[d]);
#else
            if
            :: sampled[d] = 0
            :: sampled[d] = epoch[d]
            fi;
#endif
#ifndef BLOCK
            /* A failed primary can be replaced long after the first send. */
            if
            :: d == 1 -> phase[d] = Deferred
            :: true -> send_write(d)
            fi;
#else
            send_write(d);
#endif
            run Member(d)
        }
    };
    /* Freeze the votes at OK and let outstanding recoveries finish.
     * No further write can repair a hole on behalf of this request. */
    atomic {
        ok && recovering == 0 ->
        for (d : 0 .. N-1) {
            if
            :: phase[d] == Vote -> assert(known[d])
            :: else -> skip
            fi
        };
#ifdef WITNESS
        assert(!retried)
#endif
    }
}
