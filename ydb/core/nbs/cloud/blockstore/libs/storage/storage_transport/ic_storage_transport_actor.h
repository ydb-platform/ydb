#pragma once

#include "ddisk_helpers.h"
#include "direct_session_registry.h"
#include "ic_storage_transport_events.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/public.h>

#include <ydb/core/blobstorage/ddisk/ddisk.h>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

////////////////////////////////////////////////////////////////////////////////

class TICStorageTransportActor
    : public NActors::TActorBootstrapped<TICStorageTransportActor>
{
private:
    TLogTitle LogTitle;
    // Optional: when set, DirectSession handles from TEvNodeConnected are
    // published here for TICDirectStorageTransport datapath sends.
    const std::shared_ptr<TDirectSessionRegistry> DirectSessionRegistry;
    const bool EnableChecksums;

    ui64 RequestIdGenerator = 0;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvConnect>>
        ConnectRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvReadFromPBuffer>>
        ReadFromPBufferRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvReadFromDDisk>>
        ReadFromDDiskRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvWriteToPBuffer>>
        WriteToPBufferRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvWriteToDDisk>>
        WriteToDDiskRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvSyncWithPBuffer>>
        FlushFromPBufferRequests;

    THashMap<
        ui64,
        std::unique_ptr<TEvTransportPrivate::TEvBatchEraseFromPBuffer>>
        BatchEraseFromPBufferRequests;

    THashMap<
        ui64,
        std::unique_ptr<TEvTransportPrivate::TEvBarrierEraseFromPBuffer>>
        BarrierEraseFromPBufferRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvListPBufferEntries>>
        ListPBufferEntriesRequests;

    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvDeleteTabletChunks>>
        DeleteTabletChunksRequests;

    struct TWriteToManyPBuffersReqInfo
    {
        std::unique_ptr<TEvTransportPrivate::TEvWriteToManyPBuffers> Request;
        TSet<NKikimrBlobStorage::NDDisk::TDDiskId, TDDiskIdLess> WaitingReplies;
    };

    THashMap<ui64, TWriteToManyPBuffersReqInfo> WriteToManyPBuffersRequests;

    // Subscribed nodes with disconnect promises
    THashMap<ui64, TVector<NThreading::TPromise<ui32>>> ICSubscribedNodes;

public:
    TICStorageTransportActor(
        const TDiskDescription& diskDescription,
        ui32 dbgIndex,
        bool enableChecksums,
        std::shared_ptr<TDirectSessionRegistry> directSessionRegistry =
            nullptr);

    ~TICStorageTransportActor() override;

    void Bootstrap(const NActors::TActorContext& ctx);

private:
    STFUNC(StateWork);

    void HandleConnect(
        const TEvTransportPrivate::TEvConnect::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleConnectUndelivery(
        const NKikimr::NDDisk::TEvConnect::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleConnectResult(
        const NKikimr::NDDisk::TEvConnectResult::TPtr& ev,
        const NActors::TActorContext& ctx);
    void CompleteConnect(
        ui64 requestId,
        TEvTransportPrivate::TConnect::TResult result,
        TEvTransportPrivate::TConnect& request);
    void CompletePBufferConnection(ui64 requestId, ui32 status, TString reason);
    void HandleGetPersistentBufferRegistrationTokenResult(
        const NKikimr::NDDisk::TEvGetPersistentBufferRegistrationTokenResult::
            TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleGetPersistentBufferRegistrationTokenUndelivery(
        const NKikimr::NDDisk::TEvGetPersistentBufferRegistrationToken::TPtr&
            ev,
        const NActors::TActorContext& ctx);
    void HandleRegisterPersistentBufferResult(
        const NKikimr::NDDisk::TEvRegisterPersistentBufferResult::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleRegisterPersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvRegisterPersistentBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void SendPBufferRegistration(
        ui64 requestId,
        const NActors::TActorContext& ctx);
    void HandleRegistrationRetry(
        const NActors::TEvents::TEvWakeup::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleWritePersistentBuffer(
        const TEvTransportPrivate::TEvWriteToPBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWritePersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvWritePersistentBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWritePersistentBufferResult(
        const NKikimr::NDDisk::TEvWritePersistentBufferResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleWriteToManyPersistentBuffers(
        const TEvTransportPrivate::TEvWriteToManyPBuffers::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWriteToManyPersistentBuffersUndelivery(
        const NKikimr::NDDisk::TEvWritePersistentBuffers::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWriteToManyPersistentBuffersResult(
        const NKikimr::NDDisk::TEvWritePersistentBuffersResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleWriteToDDisk(
        const TEvTransportPrivate::TEvWriteToDDisk::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWriteToDDiskUndelivery(
        const NKikimr::NDDisk::TEvWrite::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleWriteToDDiskResult(
        const NKikimr::NDDisk::TEvWriteResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleBatchErasePersistentBuffer(
        const TEvTransportPrivate::TEvBatchEraseFromPBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleBarrierErasePersistentBuffer(
        const TEvTransportPrivate::TEvBarrierEraseFromPBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleBatchErasePersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvBatchErasePersistentBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleBarrierErasePersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvErasePersistentBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleErasePersistentBufferResult(
        const NKikimr::NDDisk::TEvErasePersistentBufferResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleReadPersistentBuffer(
        const TEvTransportPrivate::TEvReadFromPBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleReadPersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvReadPersistentBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleReadPersistentBufferResult(
        const NKikimr::NDDisk::TEvReadPersistentBufferResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleRead(
        const TEvTransportPrivate::TEvReadFromDDisk::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleReadUndelivery(
        const NKikimr::NDDisk::TEvRead::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleReadResult(
        const NKikimr::NDDisk::TEvReadResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleSyncWithPersistentBuffer(
        const TEvTransportPrivate::TEvSyncWithPBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleSyncWithPersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvSync::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleSyncWithPersistentBufferResult(
        const NKikimr::NDDisk::TEvSyncResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleListPersistentBuffer(
        const TEvTransportPrivate::TEvListPBufferEntries::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleListPersistentBufferUndelivery(
        const NKikimr::NDDisk::TEvListPersistentBuffer::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleListPersistentBufferResult(
        const NKikimr::NDDisk::TEvListPersistentBufferResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void HandleDeleteTabletChunks(
        const TEvTransportPrivate::TEvDeleteTabletChunks::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleDeleteTabletChunksUndelivery(
        const NKikimr::NDDisk::TEvDeleteTabletChunks::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleDeleteTabletChunksResult(
        const NKikimr::NDDisk::TEvDeleteTabletChunksResult::TPtr& ev,
        const NActors::TActorContext& ctx);

    void PassAway() override;
    void RejectAllSessionRequestsForNode(
        ui32 nodeId,
        const NActors::TActorContext& ctx);

    void HandleICNodeConnected(
        const NActors::TEvInterconnect::TEvNodeConnected::TPtr& ev,
        const NActors::TActorContext& ctx);
    void HandleICNodeDisconnected(
        const NActors::TEvInterconnect::TEvNodeDisconnected::TPtr& ev,
        const NActors::TActorContext& ctx);
};

////////////////////////////////////////////////////////////////////////////////

NActors::TActorId CreateTransportActor(
    const TDiskDescription& diskDescription,
    ui32 dbgIndex,
    bool enableChecksums,
    std::shared_ptr<TDirectSessionRegistry> directSessionRegistry = nullptr);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
