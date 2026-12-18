#include "volume_actor.h"
#include "volume_database.h"

namespace NYdb::NBS::NStorage {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

////////////////////////////////////////////////////////////////////////////////

bool TVolumeActor::PrepareStorePartitionTabletId(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxVolume::TStorePartitionTabletId& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TVolumeActor::ExecuteStorePartitionTabletId(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxVolume::TStorePartitionTabletId& args)
{
    Y_UNUSED(ctx);

    TVolumeDatabase db(tx.DB);
    db.StorePartitionTabletId(args.PartitionTabletId);

    // TODO: Load the disk metadata from the partition's applied configuration
    // at volume startup instead of persisting a separate VolumeConfig copy
    // in the volume database. Until the metadata is available, the control API
    // should return a not-ready error.
    db.StoreVolumeConfig(args.Record.GetVolumeConfig());
}

void TVolumeActor::CompleteStorePartitionTabletId(
    const TActorContext& ctx,
    TTxVolume::TStorePartitionTabletId& args)
{
    PartitionTabletId = args.PartitionTabletId;
    VolumeConfig = args.Record.GetVolumeConfig();

    ForwardUpdateVolumeConfig(ctx, args.Record);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NStorage
