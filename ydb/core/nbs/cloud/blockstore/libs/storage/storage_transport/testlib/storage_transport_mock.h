#pragma once

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/storage_transport.h>

#include <ydb/core/protos/blobstorage_ddisk.pb.h>

#include <library/cpp/threading/future/future.h>

#include <util/generic/map.h>
#include <util/generic/vector.h>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

////////////////////////////////////////////////////////////////////////////////

// Deterministic mock of IStorageTransport for DirectBlockGroup tests.
//
// Capabilities:
//  - Connect(): immediate successful TEvConnectResult by default (host becomes
//    Locked right away), or a deferred future via a TPromise the test resolves
//    later (host stays NotLocked until then).
//  - ReadFromDDisk/WriteToDDisk/ReadFromPBuffer/WriteToPBuffer: configurable
//    reply status (OK by default).
//  - ListPBufferEntries: uses the response for this PBuffer, or the default.
//  - Everything else aborts until a test actually needs it.
//
// File:
// ydb/core/nbs/cloud/blockstore/libs/storage/storage_transport/testlib/storage_transport_mock.h
// Threads: tests call it from the test thread and from the DBG executor.
// Concurrent calls on one mock are not promised; tests today do not share
// one mock across threads without the executor.
// Lifetime: the test owns the shared_ptr. Destroy after the DBG or injector
// that holds it has stopped using it.
class TStorageTransportMock: public IStorageTransport
{
public:
    using EConnectionType = THostConnection::EConnectionType;
    using TReplyStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
    using TReplyStatusE = NKikimrBlobStorage::NDDisk::TReplyStatus_E;
    using TDDiskId = NKikimr::NBsController::TDDiskId;
    using TConnectPromise = NThreading::TPromise<TEvConnectResult>;
    using TReadPromise = NThreading::TPromise<TEvReadResult>;
    using TWritePromise = NThreading::TPromise<TEvWriteResult>;

    // Default reply status used for immediate (non-pending) responses.
    TReplyStatusE DefaultConnectStatus = TReplyStatus::OK;
    TReplyStatusE ReadFromDDiskStatus = TReplyStatus::OK;
    TReplyStatusE WriteToDDiskStatus = TReplyStatus::OK;
    TReplyStatusE ReadFromPBufferStatus = TReplyStatus::OK;
    TReplyStatusE WriteToPBufferStatus = TReplyStatus::OK;
    TReplyStatusE WriteToManyPBufferStatus = TReplyStatus::OK;
    TReplyStatusE SyncWithPBufferStatus = TReplyStatus::OK;
    TReplyStatusE DeleteTabletChunksStatus = TReplyStatus::OK;

    // When set, WriteToManyPBuffers replies as an undelivered request.
    bool WriteToManyPBuffersUndelivered = false;

    // Every barrier erase sent: (pbuffer node id, barrier lsn).
    TVector<std::pair<ui32, ui64>> BarrierErases;

    // Per-PBuffer listing responses override ListPBufferEntriesResult.
    TMap<TDDiskId, NThreading::TFuture<TEvListPersistentBufferResult>>
        ListResponsesByPBufferId;

    // Fallback response; an unset future gives an empty successful listing.
    NThreading::TFuture<TEvListPersistentBufferResult> ListPBufferEntriesResult;

    // PBuffer IDs requested for listing, in request order.
    TVector<TDDiskId> RequestedPBufferIds;

    // The connection token sent with the last listing request to a PBuffer.
    TMap<TDDiskId, std::optional<NKikimr::NDDisk::TConnectionToken>>
        LastListRequestTokens;

    // Captures the ordered persistentBufferIds of the last WriteToManyPBuffers
    // call (the first element is expected to be the coordinator's DDisk).
    TVector<NKikimrBlobStorage::NDDisk::TDDiskId>
        LastWriteToManyPBuffersDiskIds;

    // Checksums of the last WriteToDDisk, WriteToPBuffer or
    // WriteToManyPBuffers call.
    TBlockChecksums LastWriteChecksums;

    // DDiskInstanceGuid reported in an immediate successful connect.
    ui64 DefaultDDiskInstanceGuid = 1;

    explicit TStorageTransportMock(ui32 baseNodeId = 100);
    ~TStorageTransportMock() override = default;

    [[nodiscard]] const TVector<TDDiskId>& GetDDiskIds() const
    {
        return DDiskIds;
    }

    [[nodiscard]] const TVector<TDDiskId>& GetPBufferIds() const
    {
        return PBufferIds;
    }

    // Builds a successful connect result with the given instance guid.
    [[nodiscard]] static TEvConnectResult MakeConnectResult(
        ui64 ddiskInstanceGuid = 1,
        TReplyStatusE status = TReplyStatus::OK);

    // Builds a successful listing with one block-sized record per key.
    [[nodiscard]] static TEvListPersistentBufferResult MakeListing(
        const TVector<TPBufferKey>& keys,
        ui32 vChunkIndex = 0);

    // Makes ListPBufferEntries reply with MakeListing(keys, vChunkIndex).
    void SetPBufferListing(
        const TVector<TPBufferKey>& keys,
        ui32 vChunkIndex = 0);

    // Marks the connection for (type, ddiskId) as pending: the next Connect()
    // returns an unresolved future. The returned promise must be resolved by
    // the test (e.g. with MakeConnectResult(...)) to unblock the host.
    TConnectPromise SetPendingConnect(
        EConnectionType type,
        const TDDiskId& ddiskId);

    [[nodiscard]] TVector<NKikimr::NDDisk::TQueryCredentials>
    GetConnectCredentials(EConnectionType type, const TDDiskId& ddiskId) const;

    // Simulates an IC break for the given host: resolves the disconnect
    // futures of all Connect() calls since the previous break.
    void FireDisconnect(
        EConnectionType type,
        const TDDiskId& ddiskId,
        ui32 nodeId = 1);

    TReadPromise SetPendingReadFromDDisk(
        EConnectionType type,
        const TDDiskId& ddiskId);

    TWritePromise SetPendingWriteToDDisk(
        EConnectionType type,
        const TDDiskId& ddiskId);

    TConnectResultFutures Connect(const THostConnection& connection) override;

    NThreading::TFuture<TEvReadPersistentBufferResult> ReadFromPBuffer(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        const TPBufferKey pBufferKey,
        const NKikimr::NDDisk::TReadInstruction instruction,
        const TGuardedSgList& data,
        NWilson::TSpan* span) override;

    NThreading::TFuture<TEvReadResult> ReadFromDDisk(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        const NKikimr::NDDisk::TReadInstruction instruction,
        const TGuardedSgList& data,
        NWilson::TSpan* span) override;

    NThreading::TFuture<TEvWritePersistentBufferResult> WriteToPBuffer(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        const ui64 lsn,
        const NKikimr::NDDisk::TWriteInstruction instruction,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        NWilson::TSpan* span) override;

    void WriteToManyPBuffers(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        const ui64 lsn,
        const NKikimr::NDDisk::TWriteInstruction instruction,
        TVector<NKikimrBlobStorage::NDDisk::TDDiskId> persistentBufferIds,
        TDuration replyTimeout,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        std::shared_ptr<NWilson::TSpan> span,
        TWriteToManyPBuffersCallback callback) override;

    NThreading::TFuture<TEvWriteResult> WriteToDDisk(
        const THostConnection& connection,
        const NKikimr::NDDisk::TBlockSelector& selector,
        const NKikimr::NDDisk::TWriteInstruction instruction,
        const TGuardedSgList& data,
        const TBlockChecksums& checksums,
        NWilson::TSpan* span) override;

    NThreading::TFuture<TEvSyncResult> SyncWithPBuffer(
        const THostConnection& pbufferConnection,
        const THostConnection& ddiskConnection,
        TVector<NKikimr::NDDisk::TBlockSelector> selectors,
        TVector<TPBufferKey> pBufferKeys,
        NWilson::TSpan* span) override;

    NThreading::TFuture<TEvErasePersistentBufferResult> BatchEraseFromPBuffer(
        const THostConnection& connection,
        TVector<TPBufferKey> pBufferKeys,
        NWilson::TSpan* span) override;

    NThreading::TFuture<TEvErasePersistentBufferResult> BarrierEraseFromPBuffer(
        const THostConnection& connection,
        ui64 lsn,
        NWilson::TSpan* span) override;

    NThreading::TFuture<TEvListPersistentBufferResult> ListPBufferEntries(
        const THostConnection& connection) override;

    NThreading::TFuture<TEvDeleteTabletChunksResult> DeleteTabletChunks(
        const THostConnection& connection) override;

private:
    // (connection type, node, pdisk, slot) uniquely identifies a host.
    struct TKey
    {
        int ConnectionType = 0;
        ui32 NodeId = 0;
        ui32 PDiskId = 0;
        ui32 DDiskSlotId = 0;

        auto operator<=>(const TKey& other) const = default;
    };

    [[nodiscard]] static TKey MakeKey(
        EConnectionType type,
        const TDDiskId& ddiskId);

    [[nodiscard]] static TKey MakeKey(const THostConnection& connection);

    TVector<TDDiskId> DDiskIds;
    TVector<TDDiskId> PBufferIds;

    TMap<TKey, TConnectPromise> PendingConnects;
    // ConnectCredentials stores the credentials of every Connect() call
    // observed for the given (type, ddiskId), ordered by call.
    TMap<TKey, TVector<NKikimr::NDDisk::TQueryCredentials>> ConnectCredentials;

    // disconnectCB of every Connect() per host. Like the IC transport, a
    // disconnect fires those of all attempts since the previous disconnect,
    // failed and pending attempts included (the IC transport skips only
    // undelivered connects).
    TMap<TKey, TVector<NThreading::TPromise<ui32>>> StoredDisconnectFutures;

    // In-flight pending DDisk reads/writes.
    TMap<TKey, TReadPromise> PendingReadsFromDDisk;
    TMap<TKey, TWritePromise> PendingWritesToDDisk;
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
