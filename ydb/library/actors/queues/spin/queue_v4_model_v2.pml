/* Bounded model of TMPMCRingQueueV4Correct in ../mpmc_ring_queue_v4_correct.h. */
#ifndef QUEUE_SIZE
#define QUEUE_SIZE 2
#endif
#ifndef PRODUCERS
#define PRODUCERS 2
#endif
#ifndef CONSUMERS
#define CONSUMERS 2
#endif
#ifndef ITEMS_PER_PRODUCER
#define ITEMS_PER_PRODUCER 2
#endif
#ifndef POP_ATTEMPTS
#define POP_ATTEMPTS 2
#endif

#define ELEMENTS (PRODUCERS * ITEMS_PER_PRODUCER)
#define SAFE_OVERHEAD (CONSUMERS / 2)
#define FULL_QUEUE_WINDOW (QUEUE_SIZE - 1)
#define OVERTAKEN_BIT 256
#define EMPTY 0

typedef Slot {
    byte value;
    short overtakens;
}

Slot buffer[QUEUE_SIZE];
int head;
int tail;
short overtaken_slots;
chan overtaken_queue = [ELEMENTS] of { byte };

bool accepted[ELEMENTS + 1];
bool consumed[ELEMENTS + 1];
byte remaining_workers = PRODUCERS + CONSUMERS;

inline try_push(value) {
    int current_tail;
    byte index;

    do
    :: d_step {
        current_tail = tail;
        tail++;
        index = current_tail % QUEUE_SIZE;
    };
    atomic {
        if
        :: buffer[index].value != EMPTY ->
            buffer[index].overtakens--;
        :: buffer[index].value == EMPTY && buffer[index].overtakens <= 0 ->
            buffer[index].value = value;
            accepted[value] = true;
            goto push_end;
        :: else ->
            buffer[index].overtakens--;
            goto push_overtaken;
        fi
    };
    if
    :: head + QUEUE_SIZE <= current_tail + FULL_QUEUE_WINDOW -> break;
    :: else -> skip;
    fi
    od;
    goto push_end;

push_overtaken:
    atomic {
        overtaken_queue!value;
        accepted[value] = true;
    };
    overtaken_slots++;
push_end:
    skip;
}

inline try_pop(value) {
    short snapshot;
    int tail_snapshot;
    int head_snapshot;
    byte index;

    value = EMPTY;
    snapshot = overtaken_slots;
    if
    :: snapshot != 0 && snapshot != OVERTAKEN_BIT ->
        do
        :: atomic {
            if
            :: snapshot == 0 || snapshot == OVERTAKEN_BIT -> break;
            :: snapshot != 0 && snapshot != OVERTAKEN_BIT && snapshot == overtaken_slots ->
                overtaken_slots = OVERTAKEN_BIT | (snapshot - 1);
                goto pop_overtaken;
            :: else ->
                snapshot = overtaken_slots;
            fi
        }
        od;
        tail_snapshot = tail;
        head_snapshot = head;
        if
        :: head_snapshot >= tail_snapshot -> goto pop_end;
        :: else -> skip;
        fi;
    :: snapshot == OVERTAKEN_BIT ->
        tail_snapshot = tail;
        head_snapshot = head;
        if
        :: tail_snapshot >= head_snapshot + SAFE_OVERHEAD ->
            atomic {
                if
                :: overtaken_slots == OVERTAKEN_BIT -> overtaken_slots = 0;
                :: else -> skip;
                fi
            };
        :: else ->
            if
            :: head_snapshot >= tail_snapshot -> goto pop_end;
            :: else -> skip;
            fi;
        fi;
    :: else -> skip;
    fi;

    d_step {
        index = head % QUEUE_SIZE;
        head++;
    };
    atomic {
        if
        :: buffer[index].value == EMPTY -> buffer[index].overtakens++;
        :: else ->
            value = buffer[index].value;
            buffer[index].value = EMPTY;
        fi
    };
    goto pop_end;

pop_overtaken:
    overtaken_queue?value;
pop_end:
    skip;
}

inline record_pop(value) {
    d_step {
        if
        :: value != EMPTY ->
            assert(accepted[value]);
            assert(!consumed[value]);
            consumed[value] = true;
        :: else -> skip;
        fi
    }
}

proctype Producer(byte id) {
    byte value = id * ITEMS_PER_PRODUCER + 1;
    do
    :: value <= (id + 1) * ITEMS_PER_PRODUCER ->
        try_push(value);
        value++;
    :: else -> break;
    od;
    remaining_workers--;
}

proctype Consumer() {
    byte attempt;
    byte value;
    do
    :: attempt < POP_ATTEMPTS ->
        try_pop(value);
        record_pop(value);
        attempt++;
    :: else -> break;
    od;
    remaining_workers--;
}

init {
    byte id;
    byte value;
    int drain_attempts;

    assert(ELEMENTS < OVERTAKEN_BIT);
    assert(QUEUE_SIZE >= 2 && QUEUE_SIZE <= 64);
    atomic {
        for (id : 0 .. PRODUCERS - 1) {
            run Producer(id);
        }
        for (id : 1 .. CONSUMERS) {
            run Consumer();
        }
    };

    remaining_workers == 0;
    /* A failed push is allowed. Every accepted value must be available to drain. */
    drain_attempts = tail + ELEMENTS + 1;
    do
    :: drain_attempts > 0 ->
        try_pop(value);
        record_pop(value);
        drain_attempts--;
    :: else -> break;
    od;
    for (id : 1 .. ELEMENTS) {
        assert(accepted[id] == consumed[id]);
    }
}
