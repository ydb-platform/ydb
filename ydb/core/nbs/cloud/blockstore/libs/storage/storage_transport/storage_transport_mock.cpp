#include "storage_transport_mock.h"

#include "ddisk_helpers.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_checksums.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>

namespace {

// Attaches checksums to a successful read. A set override is copied as-is,
// so a test can return a wrong count. Otherwise the result gets one zero
// per ChecksumUnitSize bytes of the selector.
template <typename TResult>
void AttachReadChecksums(
    TResult& result,
    ui32 sizeBytes,
    const std::optional<TVector<ui64>>& overrideChecksums)
{
    using NKikimrBlobStorage::NDDisk::TReplyStatus;
    if (result.GetStatus() != TReplyStatus::OK) {
        return;
    }

    if (overrideChecksums) {
        for (const ui64 checksum: *overrideChecksums) {
            result.AddChecksums(checksum);
        }
        return;
    }

    const ui32 count = sizeBytes / NYdb::NBS::NBlockStore::ChecksumUnitSize;
    for (ui32 i = 0; i < count; ++i) {
        result.AddChecksums(0);
    }
}

}   // namespace

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

////////////////////////////////////////////////////////////////////////////////

using namespace NKikimrBlobStorage::NDDisk;

TStorageTransportMock::TStorageTransportMock(ui32 baseNodeId)
{
    DDiskIds.reserve(DirectBlockGroupHostCount);
    PBufferIds.reserve(DirectBlockGroupHostCount);
    for (ui32 i = 0; i < DirectBlockGroupHostCount; ++i) {
        DDiskIds.emplace_back(baseNodeId + i, 1, i);
        PBufferIds.emplace_back(
            baseNodeId + DirectBlockGroupHostCount + i,
            1,
            i);
    }
}

TEvConnectResult TStorageTransportMock::MakeConnectResult(
    ui64 ddiskInstanceGuid,
    TReplyStatusE status)
{
    TEvConnectResult result;
    result.SetStatus(status);
    result.SetDDiskInstanceGuid(ddiskInstanceGuid);
    return result;
}

TStorageTransportMock::TEvListPersistentBufferResult
TStorageTransportMock::MakeListing(
    const TVector<TPBufferKey>& keys,
    ui32 vChunkIndex)
{
    TEvListPersistentBufferResult result;
    result.SetStatus(TReplyStatus::OK);
    for (const auto& key: keys) {
        auto* record = result.AddRecords();
        record->SetGeneration(key.Generation);
        record->SetLsn(key.Lsn);
        record->MutableSelector()->SetVChunkIndex(vChunkIndex);
        record->MutableSelector()->SetOffsetInBytes(0);
        record->MutableSelector()->SetSize(DefaultBlockSize);
    }
    return result;
}

void TStorageTransportMock::SetPBufferListing(
    const TVector<TPBufferKey>& keys,
    ui32 vChunkIndex)
{
    ListPBufferEntriesResult =
        NThreading::MakeFuture(MakeListing(keys, vChunkIndex));
}

TStorageTransportMock::TConnectPromise TStorageTransportMock::SetPendingConnect(
    EConnectionType type,
    const TDDiskId& ddiskId)
{
    auto promise = NThreading::NewPromise<TEvConnectResult>();
    PendingConnects[MakeKey(type, ddiskId)] = promise;
    return promise;
}

TVector<NKikimr::NDDisk::TQueryCredentials>
TStorageTransportMock::GetConnectCredentials(
    EConnectionType type,
    const TDDiskId& ddiskId) const
{
    const auto key = MakeKey(type, ddiskId);
    if (auto it = ConnectCredentials.find(key); it != ConnectCredentials.end())
    {
        return it->second;
    }
    return {};
}

void TStorageTransportMock::FireDisconnect(
    EConnectionType type,
    const TDDiskId& ddiskId,
    ui32 nodeId)
{
    const auto key = MakeKey(type, ddiskId);

    if (auto it = StoredDisconnectFutures.find(key);
        it != StoredDisconnectFutures.end())
    {
        auto disconnectPromises = std::move(it->second);
        StoredDisconnectFutures.erase(it);
        for (auto& disconnectPromise: disconnectPromises) {
            disconnectPromise.SetValue(nodeId);
        }
    }

    if (auto it = PendingReadsFromDDisk.find(key);
        it != PendingReadsFromDDisk.end())
    {
        TEvReadResult err;
        err.SetStatus(TReplyStatus::OUTDATED);
        err.SetErrorReason("Session broken");
        auto promise = std::move(it->second);
        PendingReadsFromDDisk.erase(it);
        promise.SetValue(std::move(err));
    }

    if (auto it = PendingWritesToDDisk.find(key);
        it != PendingWritesToDDisk.end())
    {
        TEvWriteResult err;
        err.SetStatus(TReplyStatus::OUTDATED);
        err.SetErrorReason("Session broken");
        auto promise = std::move(it->second);
        PendingWritesToDDisk.erase(it);
        promise.SetValue(std::move(err));
    }
}

TStorageTransportMock::TReadPromise
TStorageTransportMock::SetPendingReadFromDDisk(
    EConnectionType type,
    const TDDiskId& ddiskId)
{
    auto promise = NThreading::NewPromise<TEvReadResult>();
    PendingReadsFromDDisk[MakeKey(type, ddiskId)] = promise;
    return promise;
}

TStorageTransportMock::TWritePromise
TStorageTransportMock::SetPendingWriteToDDisk(
    EConnectionType type,
    const TDDiskId& ddiskId)
{
    auto promise = NThreading::NewPromise<TEvWriteResult>();
    PendingWritesToDDisk[MakeKey(type, ddiskId)] = promise;
    return promise;
}

IStorageTransport::TConnectResultFutures TStorageTransportMock::Connect(
    const THostConnection& connection)
{
    const auto key = MakeKey(connection);
    ConnectCredentials[key].push_back(connection.Credentials);

    auto disconnectPromise = NThreading::NewPromise<ui32>();
    StoredDisconnectFutures[key].push_back(disconnectPromise);

    if (auto it = PendingConnects.find(key); it != PendingConnects.end()) {
        return IStorageTransport::TConnectResultFutures{
            .ConnectFuture = it->second.GetFuture(),
            .DisconnectFuture = disconnectPromise.GetFuture()};
    }

    return IStorageTransport::TConnectResultFutures{
        .ConnectFuture = NThreading::MakeFuture(
            MakeConnectResult(DefaultDDiskInstanceGuid, DefaultConnectStatus)),
        .DisconnectFuture = disconnectPromise.GetFuture()};
}

NThreading::TFuture<TEvReadPersistentBufferResult>
TStorageTransportMock::ReadFromPBuffer(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const TPBufferKey pBufferKey,
    const NKikimr::NDDisk::TReadInstruction instruction,
    const TGuardedSgList& data,
    NWilson::TSpan* span)
{
    Y_UNUSED(connection, pBufferKey, instruction, data, span);

    TEvReadPersistentBufferResult result;
    result.SetStatus(ReadFromPBufferStatus);
    AttachReadChecksums(result, selector.Size, ReadChecksums);
    return NThreading::MakeFuture(std::move(result));
}

NThreading::TFuture<TEvReadResult> TStorageTransportMock::ReadFromDDisk(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const NKikimr::NDDisk::TReadInstruction instruction,
    const TGuardedSgList& data,
    NWilson::TSpan* span)
{
    Y_UNUSED(instruction, span);

    const auto key = MakeKey(connection);
    if (auto it = PendingReadsFromDDisk.find(key);
        it != PendingReadsFromDDisk.end())
    {
        return it->second.GetFuture();
    }

    TEvReadResult result;
    if (!data.Acquire()) {
        SetCantAcquireStatus(result);
    } else {
        result.SetStatus(ReadFromDDiskStatus);
        AttachReadChecksums(result, selector.Size, ReadChecksums);
    }
    return NThreading::MakeFuture(std::move(result));
}

NThreading::TFuture<TEvWritePersistentBufferResult>
TStorageTransportMock::WriteToPBuffer(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const ui64 lsn,
    const NKikimr::NDDisk::TWriteInstruction instruction,
    const TGuardedSgList& data,
    const TBlockChecksums& checksums,
    NWilson::TSpan* span)
{
    Y_UNUSED(connection, selector, lsn, instruction, data, span);
    LastWriteChecksums = checksums;

    TEvWritePersistentBufferResult result;
    result.SetStatus(WriteToPBufferStatus);
    return NThreading::MakeFuture(std::move(result));
}

void TStorageTransportMock::WriteToManyPBuffers(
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
    Y_UNUSED(connection, selector, lsn, instruction, replyTimeout, data);

    LastWriteToManyPBuffersDiskIds = persistentBufferIds;
    LastWriteChecksums = checksums;

    TEvWriteToManyPersistentBuffersResult result;
    auto addResult = [&](const NKikimrBlobStorage::NDDisk::TDDiskId& ddiskId,
                         TReplyStatusE status)
    {
        auto& r = *result.AddResult();
        r.MutableResult()->SetStatus(status);
        r.MutablePersistentBufferId()->SetNodeId(ddiskId.GetNodeId());
        r.MutablePersistentBufferId()->SetPDiskId(ddiskId.GetPDiskId());
        r.MutablePersistentBufferId()->SetDDiskSlotId(ddiskId.GetDDiskSlotId());
    };

    if (WriteToManyPBuffersUndelivered) {
        result = MakeFailedIndirectWriteResult(
                     TReplyStatus::ERROR,
                     UndeliveryErrorMessage,
                     persistentBufferIds.front(),
                     {persistentBufferIds.begin(), persistentBufferIds.end()})
                     ->Record;
    } else {
        for (const auto& ddiskId: persistentBufferIds) {
            addResult(ddiskId, WriteToManyPBufferStatus);
        }
    }

    callback(result, std::move(span));
}

NThreading::TFuture<TEvWriteResult> TStorageTransportMock::WriteToDDisk(
    const THostConnection& connection,
    const NKikimr::NDDisk::TBlockSelector& selector,
    const NKikimr::NDDisk::TWriteInstruction instruction,
    const TGuardedSgList& data,
    const TBlockChecksums& checksums,
    NWilson::TSpan* span)
{
    Y_UNUSED(selector, instruction, data, span);
    LastWriteChecksums = checksums;

    const auto key = MakeKey(connection);
    if (auto it = PendingWritesToDDisk.find(key);
        it != PendingWritesToDDisk.end())
    {
        return it->second.GetFuture();
    }

    TEvWriteResult result;
    result.SetStatus(WriteToDDiskStatus);
    return NThreading::MakeFuture(std::move(result));
}

NThreading::TFuture<TEvSyncResult> TStorageTransportMock::SyncWithPBuffer(
    const THostConnection& pbufferConnection,
    const THostConnection& ddiskConnection,
    TVector<NKikimr::NDDisk::TBlockSelector> selectors,
    TVector<TPBufferKey> pBufferKeys,
    NWilson::TSpan* span)
{
    Y_UNUSED(pbufferConnection, ddiskConnection, pBufferKeys, span);

    TEvSyncResult result;
    result.SetStatus(SyncWithPBufferStatus);
    for (const auto& selector: selectors) {
        Y_UNUSED(selector);
        auto& r = *result.AddSegmentResults();
        r.SetStatus(SyncWithPBufferStatus);
    }
    return NThreading::MakeFuture(std::move(result));
}

NThreading::TFuture<TEvErasePersistentBufferResult>
TStorageTransportMock::BatchEraseFromPBuffer(
    const THostConnection& connection,
    TVector<TPBufferKey> pBufferKeys,
    NWilson::TSpan* span)
{
    Y_UNUSED(connection, pBufferKeys, span);

    Y_ABORT("BatchEraseFromPBuffer is not expected in this test");
}

NThreading::TFuture<TEvErasePersistentBufferResult>
TStorageTransportMock::BarrierEraseFromPBuffer(
    const THostConnection& connection,
    ui64 lsn,
    NWilson::TSpan* span)
{
    Y_UNUSED(span);

    BarrierErases.emplace_back(connection.DDiskId.NodeId, lsn);
    TEvErasePersistentBufferResult result;
    result.SetStatus(TReplyStatus::OK);
    return NThreading::MakeFuture(std::move(result));
}

NThreading::TFuture<TEvListPersistentBufferResult>
TStorageTransportMock::ListPBufferEntries(const THostConnection& connection)
{
    RequestedPBufferIds.push_back(connection.DDiskId);
    LastListRequestTokens[connection.DDiskId] =
        connection.Credentials.ConnectionToken;

    if (const auto it = ListResponsesByPBufferId.find(connection.DDiskId);
        it != ListResponsesByPBufferId.end())
    {
        return it->second;
    }

    if (ListPBufferEntriesResult.Initialized()) {
        return ListPBufferEntriesResult;
    }

    TEvListPersistentBufferResult result;
    result.SetStatus(TReplyStatus::OK);
    return NThreading::MakeFuture(std::move(result));
}

NThreading::TFuture<TEvDeleteTabletChunksResult>
TStorageTransportMock::DeleteTabletChunks(const THostConnection& connection)
{
    Y_UNUSED(connection);

    TEvDeleteTabletChunksResult result;
    result.SetStatus(DeleteTabletChunksStatus);
    return NThreading::MakeFuture(std::move(result));
}

TStorageTransportMock::TKey TStorageTransportMock::MakeKey(
    EConnectionType type,
    const TDDiskId& ddiskId)
{
    return TKey{
        .ConnectionType = static_cast<int>(type),
        .NodeId = ddiskId.NodeId,
        .PDiskId = ddiskId.PDiskId,
        .DDiskSlotId = ddiskId.DDiskSlotId};
}

TStorageTransportMock::TKey TStorageTransportMock::MakeKey(
    const THostConnection& connection)
{
    return MakeKey(connection.ConnectionType, connection.DDiskId);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
