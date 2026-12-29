/* Eight voters and eight empty replicas in one DC. All remain online.
 * Accept and publication on the voters are one step. */
#define VOTERS 8
#define DISKS 16
#define LEGACY(n) ((n) > DISKS / 2)
#ifdef SKIP_EXIT_CHECK
#define CAN_ACCEPT(n) true
#else
#define CAN_ACCEPT(n) LEGACY(n)
#endif

mtype = { ON, RETRY, OFF };

init {
    mtype phase = ON;
    byte nonempty = VOTERS;
    byte installed;
    do
    :: phase == ON ->
        if
        :: CAN_ACCEPT(nonempty) -> phase = OFF; installed = VOTERS
        :: else -> phase = RETRY
        fi
    :: phase != OFF && nonempty < DISKS -> nonempty++; phase = ON
    :: phase == OFF && installed < nonempty -> installed++
    :: phase == OFF && nonempty < DISKS && LEGACY(nonempty) ->
        nonempty++; installed++
    :: timeout ->
        assert(LEGACY(installed));
        assert(installed == DISKS);
        break
    od
}
