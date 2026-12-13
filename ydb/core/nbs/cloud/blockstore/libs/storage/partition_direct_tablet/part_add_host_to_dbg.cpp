#include "part_database.h"
#include "partition_direct_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/fast_path_service.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

#include <algorithm>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NTabletFlatExecutor;

using TDirectBlockGroupsConnections =
    ::NYdb::NBS::PartitionDirect::NProto::TDirectBlockGroupsConnections;

namespace {

////////////////////////////////////////////////////////////////////////////////

// Builds in `updated` the connections the add will store in the local db.
NProto::TError AddConnection(
    const TDirectBlockGroupsConnections& connections,
    const TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult& msg,
    size_t dbgId,
    ui32 expectedCurrent,
    TDirectBlockGroupsConnections* updated)
{
    const auto response = ValidateAllocationResponse(
        msg,
        dbgId,
        static_cast<size_t>(expectedCurrent) + 1);
    if (HasError(response.Error)) {
        return response.Error;
    }
    const auto& group = *response.Group;

    const auto& newDDiskId = group.GetDDiskId(expectedCurrent);
    const auto& newPBufferId =
        group.GetPersistentBufferDDiskId(expectedCurrent);

    const TString newDDiskIdBytes = newDDiskId.SerializeAsString();
    const TString newPBufferIdBytes = newPBufferId.SerializeAsString();
    for (const auto& conn:
         connections.GetDirectBlockGroupConnections(dbgId).GetConnections())
    {
        // A dead slot's ids are freed in BSC and may be granted to the
        // new host.
        if (conn.GetRemovedFromBSC()) {
            continue;
        }
        if (conn.GetDDiskId().SerializeAsString() == newDDiskIdBytes ||
            conn.GetPersistentBufferDDiskId().SerializeAsString() ==
                newPBufferIdBytes)
        {
            return MakeError(
                E_REJECTED,
                "BSController returned a DDisk/PBuffer already in this DBG");
        }
    }

    *updated = connections;
    auto* dbgConnections = updated->MutableDirectBlockGroupConnections(dbgId);
    auto* connection = dbgConnections->AddConnections();
    connection->MutableDDiskId()->CopyFrom(newDDiskId);
    connection->MutablePersistentBufferDDiskId()->CopyFrom(newPBufferId);
    dbgConnections->SetDBGConnectionsConfigGeneration(
        dbgConnections->GetDBGConnectionsConfigGeneration() + 1);
    return {};
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareStartAddHost(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TStartAddHost& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TPartitionActor::ExecuteStartAddHost(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TStartAddHost& args)
{
    Y_UNUSED(ctx);

    TPartitionDatabase db(tx.DB);

    TTxPartition::TAddHostInProgress proto;
    proto.SetDirectBlockGroupId(args.DirectBlockGroupId);
    proto.SetLiveHostCount(args.LiveHostCount);
    proto.SetDBGConnectionsConfigGeneration(
        args.DBGConnectionsConfigGeneration);
    db.StoreAddHostInProgress(proto);
}

void TPartitionActor::CompleteStartAddHost(
    const TActorContext& ctx,
    TTxPartition::TStartAddHost& args)
{
    SendAllocateDDiskForAddHost(ctx, args.DirectBlockGroupId);
}

////////////////////////////////////////////////////////////////////////////////

bool TPartitionActor::PrepareAddHostToDBG(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TAddHostToDBG& args)
{
    Y_UNUSED(ctx);
    Y_UNUSED(tx);
    Y_UNUSED(args);

    return true;
}

void TPartitionActor::ExecuteAddHostToDBG(
    const TActorContext& ctx,
    TTransactionContext& tx,
    TTxPartition::TAddHostToDBG& args)
{
    Y_UNUSED(ctx);

    TPartitionDatabase db(tx.DB);
    // Store the connection and clear the intent in one tx, so they commit
    // together: recovery never sees a half-applied add.
    db.StoreDirectBlockGroupsConnections(args.DirectBlockGroupsConnections);
    db.ClearAddHostInProgress();
}

void TPartitionActor::CompleteAddHostToDBG(
    const TActorContext& ctx,
    TTxPartition::TAddHostToDBG& args)
{
    const size_t dbgId = args.DirectBlockGroupId;

    LOG_INFO(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s AddHost persisted dbgId=%lu newHostIndex=%s",
        LogTitle.GetWithTime().c_str(),
        dbgId,
        PrintHostIndex(args.NewHostIndex).c_str());

    Y_ABORT_UNLESS(FastPathService);

    const auto& dbgConnections =
        args.DirectBlockGroupsConnections.GetDirectBlockGroupConnections(dbgId);

    // The generation must not change between restarts.
    Y_ABORT_UNLESS(
        static_cast<size_t>(args.NewHostIndex) + 1 ==
            dbgConnections.ConnectionsSize(),
        "AddHost plan points at %lu, the connection is at %lu",
        static_cast<size_t>(args.NewHostIndex),
        dbgConnections.ConnectionsSize() - 1);

    const auto& newConnection =
        dbgConnections.GetConnections(args.NewHostIndex);

    auto dbgPtr = FastPathService->GetDirectBlockGroup(dbgId);
    Y_ABORT_UNLESS(dbgPtr);
    auto executor = dbgPtr->GetExecutor();
    executor->ExecuteSimple(
        [dbgPtr,
         newHostIndex = args.NewHostIndex,
         dbgConnectionsConfigGeneration =
             dbgConnections.GetDBGConnectionsConfigGeneration(),
         newDDiskId = newConnection.GetDDiskId(),
         newPBufferId = newConnection.GetPersistentBufferDDiskId()]() mutable
        {
            dbgPtr->OnAddHostSucceeded(
                newHostIndex,
                std::move(newDDiskId),
                std::move(newPBufferId),
                dbgConnectionsConfigGeneration);
        });

    AddHostInFlight.reset();
}

////////////////////////////////////////////////////////////////////////////////

void TPartitionActor::HandleAddHostAllocationResult(
    const TEvBlobStorage::TEvControllerAllocateDDiskBlockGroupResult::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto* msg = ev->Get();

    if (!AddHostInFlight.has_value()) {
        LOG_WARN(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s AddHost response with no in-flight request, cookie=%lu",
            LogTitle.GetWithTime().c_str(),
            ev->Cookie);
        return;
    }

    const size_t dbgId = AddHostInFlight->DirectBlockGroupId;

    const auto& dbgConnections =
        DirectBlockGroupsConnections.GetDirectBlockGroupConnections(dbgId);
    // BSC lists live hosts only, dead slots have no resources there.
    const ui32 expectedCurrent =
        static_cast<ui32>(LiveHostCount(dbgConnections));
    Y_ABORT_UNLESS(
        expectedCurrent == AddHostInFlight->LiveHostCount,
        "AddHost plan was decided on %u live hosts, the group has %u",
        AddHostInFlight->LiveHostCount,
        expectedCurrent);
    // Host indices are positions in Connections, dead entries included, so
    // the new host takes the position after the last entry.
    const auto newHostIndex =
        static_cast<THostIndex>(dbgConnections.ConnectionsSize());

    TDirectBlockGroupsConnections updated;
    if (auto error = AddConnection(
            DirectBlockGroupsConnections,
            *msg,
            dbgId,
            expectedCurrent,
            &updated);
        HasError(error))
    {
        // Not cancelled: the intent stays persisted, so it is retried on the
        // next recovery until BSController grants the DDisk.
        LOG_WARN(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s AddHost (dbgId=%lu) not completed, kept for retry on "
            "recovery: %s",
            LogTitle.GetWithTime().c_str(),
            dbgId,
            FormatError(error).Quote().c_str());
        return;
    }

    const auto pbufferId =
        updated.GetDirectBlockGroupConnections(dbgId)
            .GetConnections(newHostIndex)
            .GetPersistentBufferDDiskId()
            .SerializeAsString();
    const auto retirement = std::pair{static_cast<ui32>(dbgId), pbufferId};
    if (std::ranges::any_of(
            PBufferRetirements,
            [&retirement](const auto& entry)
            {
                return entry.second == retirement;
            }))
    {
        // BSC already granted the allocation. Keep the AddHost intent
        // until the previous registration and its token have been retired.
        AddHostInFlight->WaitingForPBuffer = pbufferId;
        return;
    }

    DirectBlockGroupsConnections = updated;

    ExecuteTx(
        ctx,
        CreateTx<TAddHostToDBG>(std::move(updated), dbgId, newHostIndex));
}

void TPartitionActor::HandleAddHostToDBG(
    const TEvPartitionDirectPrivate::TEvAddHostToDBG::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Y_ABORT_UNLESS(FastPathService);

    const auto* msg = ev->Get();
    const size_t dbgId = msg->DirectBlockGroupId;
    const ui32 dbgConnectionsConfigGeneration =
        msg->DBGConnectionsConfigGeneration;

    LOG_INFO(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Handle AddHost to dbgId=%lu, DBG connections config generation %u",
        LogTitle.GetWithTime().c_str(),
        dbgId,
        dbgConnectionsConfigGeneration);

    // The request always carries a DBG's own index so an out-of-range dbgId is
    // a bug, not a bad request.
    const size_t dbgCount =
        DirectBlockGroupsConnections.DirectBlockGroupConnectionsSize();
    Y_ABORT_UNLESS(
        dbgId < dbgCount,
        "AddHost for out-of-range dbgId=%lu (have %lu DBGs)",
        dbgId,
        dbgCount);

    if (!ValidateAddHostToDBGRequest(
            ctx,
            dbgId,
            dbgConnectionsConfigGeneration))
    {
        return;
    }

    const auto liveHostCount = static_cast<ui32>(LiveHostCount(
        DirectBlockGroupsConnections.GetDirectBlockGroupConnections(dbgId)));

    // Persist the intent before the BSController request (sent from the tx's
    // completion). A crash after the DDisk is allocated but before the
    // connection is persisted then leaves a durable intent, replayed on
    // restart.
    AddHostInFlight = TAddHostInFlight{
        .DirectBlockGroupId = dbgId,
        .LiveHostCount = liveHostCount,
        .DBGConnectionsConfigGeneration = dbgConnectionsConfigGeneration,
    };

    ExecuteTx(
        ctx,
        CreateTx<TStartAddHost>(
            dbgId,
            liveHostCount,
            dbgConnectionsConfigGeneration));
}

bool TPartitionActor::ValidateAddHostToDBGRequest(
    const TActorContext& ctx,
    size_t dbgId,
    ui32 dbgConnectionsConfigGeneration)
{
    if (AddHostInFlight.has_value()) {
        RejectAddHost(ctx, dbgId, "Another AddHost is already in progress");
        return false;
    }
    if (RemoveHostInFlight.has_value()) {
        RejectAddHost(ctx, dbgId, "A RemoveHost is already in progress");
        return false;
    }
    // Authoritative AddHost gate: reads the persisted connection count under
    // the single-in-flight guard above, so it cannot overshoot MaxHostCount or
    // race a concurrent add. The DBG's own DDiskConnections lags, so it cannot
    // gate.
    const auto& dbgConn =
        DirectBlockGroupsConnections.GetDirectBlockGroupConnections(dbgId);
    const size_t currentSize = dbgConn.GetConnections().size();

    if (currentSize >= MaxHostCount) {
        RejectAddHost(
            ctx,
            dbgId,
            TStringBuilder()
                << "slot budget exhausted (" << MaxHostCount
                << "), restart the tablet to compact the dead slots");
        return false;
    }
    if (currentSize == 0) {
        RejectAddHost(ctx, dbgId, "AddHost on an empty DBG is not supported");
        return false;
    }

    if (dbgConnectionsConfigGeneration !=
        dbgConn.GetDBGConnectionsConfigGeneration())
    {
        RejectAddHost(
            ctx,
            dbgId,
            TStringBuilder()
                << "AddHost was decided on DBG connections config generation "
                << dbgConnectionsConfigGeneration << ", the group is at "
                << dbgConn.GetDBGConnectionsConfigGeneration());
        return false;
    }

    return true;
}

void TPartitionActor::RejectAddHost(
    const NActors::TActorContext& ctx,
    size_t dbgId,
    const TString& message)
{
    auto error = MakeError(E_REJECTED, message);

    LOG_ERROR(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s AddHost failed (dbgId=%lu): %s",
        LogTitle.GetWithTime().c_str(),
        dbgId,
        FormatError(error).Quote().c_str());

    auto dbgPtr = FastPathService->GetDirectBlockGroup(dbgId);
    Y_ABORT_UNLESS(dbgPtr);
    auto executor = dbgPtr->GetExecutor();
    executor->ExecuteSimple([dbgPtr, error]()
                            { dbgPtr->OnAddHostFailed(error); });
}

void TPartitionActor::SendAllocateDDiskForAddHost(
    const TActorContext& ctx,
    size_t dbgId)
{
    if (CurrentStateFunc() == &TThis::StateDelete) {
        LOG_INFO(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s Skip AddHost BSC send during delete dbgId=%lu",
            LogTitle.GetWithTime().c_str(),
            dbgId);
        return;
    }

    Y_ABORT_UNLESS(AddHostInFlight.has_value());

    const ui64 regionCount = GetRegionCount(
        VolumeConfig.GetPartitions(0).GetBlockCount(),
        VolumeConfig.GetBlockSize(),
        StorageConfig->GetVChunkSize());
    const ui32 vChunkPerDbgCount = GetVChunkCountPerDirectBlockGroup(
        regionCount,
        DefaultVolumeDirectBlockGroupCount);

    // NumDDisks is the desired final state in live hosts (dead slots have no
    // resources in BSC), so a re-sent request is idempotent.
    const ui32 numDDisks = static_cast<ui32>(
        LiveHostCount(
            DirectBlockGroupsConnections.GetDirectBlockGroupConnections(
                dbgId)) +
        1);
    auto request = MakeAllocateDDiskBlockGroupRequest();

    auto* op = request->Record.AddDirectBlockGroupOperations();
    op->SetDirectBlockGroupId(dbgId);
    auto* define = op->MutableDefineDirectBlockGroup();
    define->SetNumDDisks(numDDisks);
    define->SetNumChunksPerDDisk(vChunkPerDbgCount);
    define->SetNumPersistentBuffers(numDDisks);

    SendToBsc(
        ctx,
        EBscRequest::AddHost,
        THolder<IEventBase>(request.release()));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
