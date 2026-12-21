#include "transport_chaos_injector.h"

#include "ddisk_helpers.h"

#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>

#include <library/cpp/threading/future/future.h>

#include <util/system/guard.h>
#include <util/system/yassert.h>

#include <atomic>
#include <memory>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

using namespace NKikimrBlobStorage::NDDisk;

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename T>
NThreading::TFuture<T> MakeUndeliveredFuture()
{
    T result;
    SetErrorStatus(TReplyStatus::ERROR, UndeliveryErrorMessage, result);
    return NThreading::MakeFuture(std::move(result));
}

// Replaces received replies from nodes that were disabled or lost write
// replies when the request was sent, without suppressing the underlying
// request.
void InjectUndeliveryErrors(
    const TSet<ui32>& disabledNodeIds,
    IStorageTransport::TEvWriteToManyPersistentBuffersResult* result)
{
    for (auto& pBufferResult: *result->MutableResult()) {
        if (disabledNodeIds.contains(
                pBufferResult.GetPersistentBufferId().GetNodeId()))
        {
            SetErrorStatus(
                TReplyStatus::ERROR,
                UndeliveryErrorMessage,
                *pBufferResult.MutableResult());
        }
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TTransportChaosInjector::TTransportChaosInjector(
    TStorageTransportPtr underlyingTransport)
    : UnderlyingTransport(std::move(underlyingTransport))
{
    Y_ABORT_UNLESS(UnderlyingTransport);
}

void TTransportChaosInjector::DisableNode(ui32 nodeId)
{
    RemoveNode(NodesWithLostWriteReplies, nodeId);
    AddNode(DisabledNodes, nodeId);
}

void TTransportChaosInjector::EnableNode(ui32 nodeId)
{
    RemoveNode(DisabledNodes, nodeId);
    RemoveNode(NodesWithLostWriteReplies, nodeId);
}

bool TTransportChaosInjector::IsNodeDisabled(ui32 nodeId) const
{
    return DisabledNodes.AtomicLoad()->NodeIds.contains(nodeId);
}

void TTransportChaosInjector::LoseWriteRepliesFromNode(ui32 nodeId)
{
    RemoveNode(DisabledNodes, nodeId);
    AddNode(NodesWithLostWriteReplies, nodeId);
}

bool TTransportChaosInjector::AreWriteRepliesLost(ui32 nodeId) const
{
    return NodesWithLostWriteReplies.AtomicLoad()->NodeIds.contains(nodeId);
}

void TTransportChaosInjector::ArmFaultRule(TFaultRule rule)
{
    TGuard lock(FaultRulesLock);
    auto next = MakeIntrusive<TFaultRules>();
    next->Items = FaultRules.AtomicLoad()->Items;
    next->Items.push_back(std::move(rule));
    FaultRules.AtomicStore(next);
}

void TTransportChaosInjector::ClearFaultRules()
{
    TGuard lock(FaultRulesLock);
    FaultRules.AtomicStore(MakeIntrusive<TFaultRules>());
}

TVector<TFaultRule> TTransportChaosInjector::GetFaultRules() const
{
    return FaultRules.AtomicLoad()->Items;
}

IStorageTransport::TConnectResultFutures TTransportChaosInjector::Connect(
    const THostConnection& connection)
{
    if (!IsNodeDisabled(connection.DDiskId.NodeId)) {
        return UnderlyingTransport->Connect(connection);
    }

    const auto disconnectPromise = NThreading::NewPromise<ui32>();
    return {
        .ConnectFuture = MakeUndeliveredFuture<TEvConnectResult>(),
        .DisconnectFuture = disconnectPromise.GetFuture(),
    };
}

NThreading::TFuture<IStorageTransport::TEvReadPersistentBufferResult>
TTransportChaosInjector::ReadFromPBuffer(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const TPBufferKey pBufferKey,
    const NKikimr::NDDisk::TReadInstruction instruction,
    const TGuardedSgList& data,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvReadPersistentBufferResult>();
    }
    return UnderlyingTransport->ReadFromPBuffer(
        connection,
        selector,
        pBufferKey,
        instruction,
        data,
        span);
}

NThreading::TFuture<IStorageTransport::TEvReadResult>
TTransportChaosInjector::ReadFromDDisk(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const NKikimr::NDDisk::TReadInstruction instruction,
    const TGuardedSgList& data,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvReadResult>();
    }
    return UnderlyingTransport
        ->ReadFromDDisk(connection, selector, instruction, data, span);
}

NThreading::TFuture<IStorageTransport::TEvWritePersistentBufferResult>
TTransportChaosInjector::WriteToPBuffer(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const ui64 lsn,
    const NKikimr::NDDisk::TWriteInstruction instruction,
    const TGuardedSgList& data,
    const TBlockChecksums& checksums,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvWritePersistentBufferResult>();
    }

    auto future = UnderlyingTransport->WriteToPBuffer(
        connection,
        selector,
        lsn,
        instruction,
        data,
        checksums,
        span);
    if (!AreWriteRepliesLost(connection.DDiskId.NodeId)) {
        return future;
    }

    // The write is delivered, its reply is not.
    return future.Apply(
        [](const NThreading::TFuture<TEvWritePersistentBufferResult>&)
        {
            TEvWritePersistentBufferResult result;
            SetErrorStatus(TReplyStatus::ERROR, UndeliveryErrorMessage, result);
            return result;
        });
}

void TTransportChaosInjector::WriteToManyPBuffers(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const ui64 lsn,
    const NKikimr::NDDisk::TWriteInstruction instruction,
    TVector<NKikimrBlobStorage::NDDisk::TDDiskId> persistentBufferIds,
    TDuration replyTimeout,
    const TGuardedSgList& data,
    const TBlockChecksums& checksums,
    std::shared_ptr<NWilson::TSpan> span,
    TWriteToManyPBuffersCallback callback)
{
    Y_ABORT_UNLESS(!persistentBufferIds.empty());

    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        const auto response = MakeFailedIndirectWriteResult(
            TReplyStatus::ERROR,
            UndeliveryErrorMessage,
            persistentBufferIds[0],
            {persistentBufferIds.begin(), persistentBufferIds.end()});
        callback(response->Record, std::move(span));
        return;
    }

    TSet<ui32> silentNodes;
    for (const auto& ddiskId: persistentBufferIds) {
        const ui32 nodeId = ddiskId.GetNodeId();
        if (IsNodeDisabled(nodeId) || AreWriteRepliesLost(nodeId)) {
            silentNodes.insert(nodeId);
        }
    }

    if (AreWriteRepliesLost(connection.DDiskId.NodeId)) {
        // The coordinator gets the request and writes to every PBuffer, but
        // its replies are lost. It may reply in parts, and the caller gets
        // one undelivery for all the disks.
        auto underlyingCallback = std::move(callback);
        callback = [persistentBufferIds,
                    replied = std::make_shared<std::atomic_flag>(),
                    underlyingCallback = std::move(underlyingCallback)]   //
            (const TEvWriteToManyPersistentBuffersResult& result,
             std::shared_ptr<NWilson::TSpan> span) mutable
        {
            Y_UNUSED(result);
            if (replied->test_and_set()) {
                return;
            }
            const auto response = MakeFailedIndirectWriteResult(
                TReplyStatus::ERROR,
                UndeliveryErrorMessage,
                persistentBufferIds[0],
                {persistentBufferIds.begin(), persistentBufferIds.end()});
            underlyingCallback(response->Record, std::move(span));
        };
    } else if (silentNodes) {
        auto underlyingCallback = std::move(callback);
        callback = [silentNodes = std::move(silentNodes),
                    underlyingCallback = std::move(underlyingCallback)]   //
            (const TEvWriteToManyPersistentBuffersResult& result,
             std::shared_ptr<NWilson::TSpan> span) mutable
        {
            auto resultWithChaos = result;
            InjectUndeliveryErrors(silentNodes, &resultWithChaos);
            underlyingCallback(resultWithChaos, std::move(span));
        };
    }

    UnderlyingTransport->WriteToManyPBuffers(
        connection,
        selector,
        lsn,
        instruction,
        std::move(persistentBufferIds),
        replyTimeout,
        data,
        checksums,
        std::move(span),
        std::move(callback));
}

NThreading::TFuture<IStorageTransport::TEvWriteResult>
TTransportChaosInjector::WriteToDDisk(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const NKikimr::NDDisk::TWriteInstruction instruction,
    const TGuardedSgList& data,
    const TBlockChecksums& checksums,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvWriteResult>();
    }
    return UnderlyingTransport->WriteToDDisk(
        connection,
        selector,
        instruction,
        data,
        checksums,
        span);
}

NThreading::TFuture<IStorageTransport::TEvSyncResult>
TTransportChaosInjector::SyncWithPBuffer(
    const THostConnection& pbufferConnection,
    const THostConnection& ddiskConnection,
    TVector<NKikimr::NDDisk::TBlockSelector> selectors,
    TVector<TPBufferKey> pBufferKeys,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(pbufferConnection.DDiskId.NodeId) ||
        IsNodeDisabled(ddiskConnection.DDiskId.NodeId))
    {
        return MakeUndeliveredFuture<TEvSyncResult>();
    }
    return UnderlyingTransport->SyncWithPBuffer(
        pbufferConnection,
        ddiskConnection,
        std::move(selectors),
        std::move(pBufferKeys),
        span);
}

NThreading::TFuture<IStorageTransport::TEvErasePersistentBufferResult>
TTransportChaosInjector::BatchEraseFromPBuffer(
    const THostConnection& connection,
    TVector<TPBufferKey> pBufferKeys,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvErasePersistentBufferResult>();
    }
    return UnderlyingTransport->BatchEraseFromPBuffer(
        connection,
        std::move(pBufferKeys),
        span);
}

NThreading::TFuture<IStorageTransport::TEvErasePersistentBufferResult>
TTransportChaosInjector::BarrierEraseFromPBuffer(
    const THostConnection& connection,
    const ui64 lsn,
    NWilson::TSpan* span)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvErasePersistentBufferResult>();
    }
    return UnderlyingTransport->BarrierEraseFromPBuffer(connection, lsn, span);
}

NThreading::TFuture<IStorageTransport::TEvListPersistentBufferResult>
TTransportChaosInjector::ListPBufferEntries(const THostConnection& connection)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvListPersistentBufferResult>();
    }
    return UnderlyingTransport->ListPBufferEntries(connection);
}

NThreading::TFuture<IStorageTransport::TEvDeleteTabletChunksResult>
TTransportChaosInjector::DeleteTabletChunks(const THostConnection& connection)
{
    if (IsNodeDisabled(connection.DDiskId.NodeId)) {
        return MakeUndeliveredFuture<TEvDeleteTabletChunksResult>();
    }
    return UnderlyingTransport->DeleteTabletChunks(connection);
}

void TTransportChaosInjector::AddNode(THotSwap<TNodeSet>& nodes, ui32 nodeId)
{
    const auto current = nodes.AtomicLoad();
    if (current->NodeIds.contains(nodeId)) {
        return;
    }

    auto next = MakeIntrusive<TNodeSet>();
    next->NodeIds = current->NodeIds;
    next->NodeIds.insert(nodeId);
    nodes.AtomicStore(next);
}

void TTransportChaosInjector::RemoveNode(THotSwap<TNodeSet>& nodes, ui32 nodeId)
{
    const auto current = nodes.AtomicLoad();
    if (!current->NodeIds.contains(nodeId)) {
        return;
    }

    auto next = MakeIntrusive<TNodeSet>();
    next->NodeIds = current->NodeIds;
    next->NodeIds.erase(nodeId);
    nodes.AtomicStore(next);
}

////////////////////////////////////////////////////////////////////////////////

TTransportWithChaosInjectorControlPtr CreateTransportChaosInjector(
    TStorageTransportPtr underlyingTransport)
{
    return std::make_shared<TTransportChaosInjector>(
        std::move(underlyingTransport));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
