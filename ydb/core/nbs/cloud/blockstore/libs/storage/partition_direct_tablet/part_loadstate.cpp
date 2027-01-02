#include "part_database.h"
#include "partition_direct_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>

#include <util/generic/fwd.h>

#include <algorithm>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

namespace {

////////////////////////////////////////////////////////////////////////////////

using TDirectBlockGroupsConnections =
    ::NYdb::NBS::PartitionDirect::NProto::TDirectBlockGroupsConnections;
using TDirectBlockGroupConnections =
    ::NYdb::NBS::PartitionDirect::NProto::TDirectBlockGroupConnections;

// Whether the vchunk belongs to this DirectBlockGroup.
bool BelongsToDirectBlockGroup(ui32 vChunkIndex, size_t dbgId)
{
    return GetDirectBlockGroupIndex(
               vChunkIndex,
               DefaultVolumeDirectBlockGroupCount) == dbgId;
}

// The slots the last run marked Removed.
THostMask FindDeadSlots(const TDirectBlockGroupConnections& connections)
{
    THostMask deadSlots;
    for (size_t slot = 0; slot < connections.ConnectionsSize(); ++slot) {
        if (connections.GetConnections(slot).GetRemovedFromBSC()) {
            deadSlots.Set(static_cast<THostIndex>(slot));
        }
    }
    return deadSlots;
}

// The config without the dead slots: the live ones keep their order and move
// to the front.
TVChunkConfig MakeCompactedConfig(
    const TVChunkConfig& config,
    THostMask deadSlots)
{
    THostRoles pbufferHosts;
    THostRoles ddiskHosts;
    THostMask enabledHosts;
    THostIndex liveSlot = 0;
    for (THostIndex slot = 0; slot < config.GetHostCount(); ++slot) {
        if (deadSlots.Get(slot)) {
            continue;
        }
        if (!config.GetDisabledHosts().Get(slot)) {
            enabledHosts.Set(liveSlot);
        }
        pbufferHosts.AppendRole(config.GetPBufferRole(slot));
        ddiskHosts.AppendRole(config.GetDDiskRole(slot));
        ++liveSlot;
    }
    return TVChunkConfig::Make(
        config.GetVChunkIndex(),
        std::move(pbufferHosts),
        std::move(ddiskHosts),
        enabledHosts);
}

// The dirty map constructor matches persisted entries to hosts by position,
// so the state is compacted by the same pass.
TDirtyMapStateProto MakeCompactedDirtyMapState(
    const TDirtyMapStateProto& state,
    THostMask deadSlots)
{
    TDirtyMapStateProto result;
    for (size_t slot = 0; slot < state.DDiskStatesSize(); ++slot) {
        if (!deadSlots.Get(static_cast<THostIndex>(slot))) {
            *result.AddDDiskStates() = state.GetDDiskStates(slot);
        }
    }
    // The restore barrier is not per slot: it survives the compaction.
    *result.MutableRestoreBarrier() = state.GetRestoreBarrier();
    return result;
}

// The connections without the dead slots.
TDirectBlockGroupConnections MakeCompactedConnections(
    const TDirectBlockGroupConnections& connections,
    THostMask deadSlots)
{
    TDirectBlockGroupConnections result = connections;
    result.ClearConnections();
    for (size_t slot = 0; slot < connections.ConnectionsSize(); ++slot) {
        if (!deadSlots.Get(static_cast<THostIndex>(slot))) {
            *result.AddConnections() = connections.GetConnections(slot);
        }
    }
    return result;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareLoadState(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TLoadState& args)
{
    Y_UNUSED(ctx);

    TPartitionDatabase db(tx.DB);

    std::initializer_list<bool> results = {
        db.ReadVolumeConfig(args.VolumeConfig),
        db.ReadDirectBlockGroupsConnections(args.DirectBlockGroupsConnections),
        db.ReadAllVChunkConfigs(args.VChunkConfigs),
        db.ReadAllDirtyMapStates(args.DirtyMapStates),
        db.ReadAllTouchedVChunks(args.TouchedVChunks),
        db.ReadAddHostInProgress(args.AddHostInProgress),
        db.ReadRemoveHostInProgress(args.RemoveHostInProgress),
        db.ReadPBufferRetirements(args.PBufferRetirements),
    };

    bool ready = std::accumulate(
        results.begin(),
        results.end(),
        true,
        std::logical_and<>());

    return ready;
}

void TPartitionActor::ExecuteLoadState(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TLoadState& args)
{
    Y_UNUSED(ctx);

    if (!args.DirectBlockGroupsConnections.Defined()) {
        return;
    }

    // The dead slots leave the persisted state here, in the load tx: the
    // numbering may shift, and no vchunk exists yet to notice.
    TPartitionDatabase db(tx.DB);
    auto& connections = *args.DirectBlockGroupsConnections;
    bool connectionsChanged = false;

    for (size_t dbgId = 0;
         dbgId < connections.DirectBlockGroupConnectionsSize();
         ++dbgId)
    {
        auto* dbgConnections =
            connections.MutableDirectBlockGroupConnections(dbgId);
        const THostMask deadSlots = FindDeadSlots(*dbgConnections);
        if (deadSlots.Count() == 0) {
            continue;
        }

        for (auto& [vChunkIndex, config]: args.VChunkConfigs) {
            if (BelongsToDirectBlockGroup(vChunkIndex, dbgId)) {
                config = MakeCompactedConfig(config, deadSlots);
                db.StoreVChunkConfig(config);
            }
        }
        for (auto& [vChunkIndex, state]: args.DirtyMapStates) {
            if (BelongsToDirectBlockGroup(vChunkIndex, dbgId)) {
                state = MakeCompactedDirtyMapState(state, deadSlots);
                db.StoreDirtyMapState(vChunkIndex, state);
            }
        }

        // Older tablets did not persist pending unregisters. An endpoint
        // already reused by a live slot must not be unregistered.
        const auto& slots = dbgConnections->GetConnections();
        for (const auto& connection: slots) {
            if (!connection.GetRemovedFromBSC() ||
                connection.GetPBufferRetirementRecorded())
            {
                continue;
            }
            const auto id =
                connection.GetPersistentBufferDDiskId().SerializeAsString();
            const bool reused = std::ranges::any_of(
                slots,
                [&id](const auto& slot)
                {
                    return !slot.GetRemovedFromBSC() &&
                           slot.GetPersistentBufferDDiskId()
                                   .SerializeAsString() == id;
                });
            const auto retirement = std::pair{static_cast<ui32>(dbgId), id};
            if (!reused &&
                std::ranges::find(args.PBufferRetirements, retirement) ==
                    args.PBufferRetirements.end())
            {
                db.StorePBufferRetirement(dbgId, id);
                args.PBufferRetirements.push_back(retirement);
            }
        }

        *dbgConnections = MakeCompactedConnections(*dbgConnections, deadSlots);
        connectionsChanged = true;
    }

    if (connectionsChanged) {
        db.StoreDirectBlockGroupsConnections(connections);
    }
}

void TPartitionActor::CompleteLoadState(
    const TActorContext& ctx,
    TTxPartition::TLoadState& args)
{
    if (args.VolumeConfig.Defined()) {
        VolumeConfig = *args.VolumeConfig;
        ReportDiskId(ctx);

        if (args.DirectBlockGroupsConnections.Defined()) {
            DDiskBlockGroupAllocated = true;
            TouchedVChunks = std::move(args.TouchedVChunks);
            Start(
                ctx,
                std::move(*args.DirectBlockGroupsConnections),
                args.VChunkConfigs,
                args.DirtyMapStates);

            for (const auto& [dbgId, pbufferId]: args.PBufferRetirements) {
                StartPBufferRetirement(ctx, dbgId, pbufferId);
            }

            // An add-host was in flight at the last restart: hold the single
            // in-flight slot and replay the BSController request once the fast
            // path service is ready (see HandleFastPathServiceReady).
            if (args.AddHostInProgress.Defined()) {
                const auto& intent = *args.AddHostInProgress;
                const auto& dbgConn =
                    DirectBlockGroupsConnections.GetDirectBlockGroupConnections(
                        intent.GetDirectBlockGroupId());

                Y_ABORT_UNLESS(
                    intent.GetDBGConnectionsConfigGeneration() ==
                        dbgConn.GetDBGConnectionsConfigGeneration(),
                    "AddHost plan was decided on DBG connections config "
                    "generation %u, the group is at %u",
                    intent.GetDBGConnectionsConfigGeneration(),
                    dbgConn.GetDBGConnectionsConfigGeneration());
                Y_ABORT_UNLESS(
                    intent.GetLiveHostCount() == LiveHostCount(dbgConn),
                    "AddHost plan was decided on %u live hosts, the group "
                    "has %lu",
                    intent.GetLiveHostCount(),
                    LiveHostCount(dbgConn));

                AddHostInFlight = TAddHostInFlight{
                    .DirectBlockGroupId = intent.GetDirectBlockGroupId(),
                    .LiveHostCount = intent.GetLiveHostCount(),
                    .DBGConnectionsConfigGeneration =
                        intent.GetDBGConnectionsConfigGeneration(),
                };
            }

            // A remove-host was in flight at the last restart; re-send the
            // deletion once the fast path service is ready.
            if (args.RemoveHostInProgress.Defined()) {
                const auto& intent = *args.RemoveHostInProgress;
                const auto& dbgConn =
                    DirectBlockGroupsConnections.GetDirectBlockGroupConnections(
                        intent.GetDirectBlockGroupId());

                Y_ABORT_UNLESS(
                    intent.GetDBGConnectionsConfigGeneration() ==
                        dbgConn.GetDBGConnectionsConfigGeneration(),
                    "RemoveHost plan was decided on DBG connections config "
                    "generation %u, the group is at %u",
                    intent.GetDBGConnectionsConfigGeneration(),
                    dbgConn.GetDBGConnectionsConfigGeneration());

                RemoveHostInFlight = TRemoveHostInFlight{
                    .DirectBlockGroupId = intent.GetDirectBlockGroupId(),
                    .DDiskId = intent.GetDDiskId(),
                    .PBufferId = intent.GetPersistentBufferDDiskId(),
                    .DBGConnectionsConfigGeneration =
                        intent.GetDBGConnectionsConfigGeneration(),
                };
            }
        }
    }

    // Pipes stay closed until VolumeConfig and an in-flight host operation
    // are loaded, so an earlier UpdateVolumeConfig cannot look like the
    // initial allocation.
    SignalTabletActive(ctx);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
