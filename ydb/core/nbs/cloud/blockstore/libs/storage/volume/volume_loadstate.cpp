#include "volume_actor.h"
#include "volume_database.h"

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

////////////////////////////////////////////////////////////////////////////////

bool TVolumeActor::PrepareLoadState(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxVolume::TLoadState& args)
{
    Y_UNUSED(ctx);

    TVolumeDatabase db(tx.DB);
    return db.ReadPartitionTabletId(&args.PartitionTabletId);
}

void TVolumeActor::ExecuteLoadState(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxVolume::TLoadState& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);
}

void TVolumeActor::CompleteLoadState(
    const TActorContext& ctx,
    TTxVolume::TLoadState& args)
{
    PartitionTabletId = args.PartitionTabletId;

    LOG_INFO(
        ctx,
        NKikimrServices::NBS_VOLUME,
        "Loaded partition tablet id %lu",
        PartitionTabletId);

    if (PartitionTabletId) {
        RequestVolumeMetadata(ctx);
    }

    // The partition stores the disk configuration that SchemeShard sends
    // through the volume. On restart, the volume requests metadata from the
    // partition because SchemeShard does not resend UpdateVolumeConfig on
    // every restart.
    //
    // Activate the volume without waiting for the reply to avoid a deadlock.
    // If the volume restarts after persisting PartitionTabletId but before
    // forwarding UpdateVolumeConfig, the partition cannot return metadata
    // and the volume cannot receive SchemeShard's retry until it is active.
    SignalTabletActive(ctx);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NStorage
