/* ON expanded from eight voters to sixteen disks in one DC. The eight
 * new replicas are empty. All disks remain online. Accept and the OFF
 * checkpoints on all eight voters are one step, so legacy needs one
 * more disk. Replicas are interchangeable. */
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
    /* While ON, the prepared root answers RequireFresh. Retry the
     * rejected request after a background checkpoint makes progress. */
    :: phase != OFF && nonempty < DISKS -> nonempty++; phase = ON
    :: phase == OFF && installed < nonempty -> installed++
    /* An empty disk needs RequireFresh even for OFF. Legacy collection
     * can count nonempty disks only, including those still on ON. */
    :: phase == OFF && nonempty < DISKS && LEGACY(nonempty) ->
        nonempty++; installed++
    :: timeout ->
        assert(LEGACY(installed));
        assert(installed == DISKS);
        break
    od
}
