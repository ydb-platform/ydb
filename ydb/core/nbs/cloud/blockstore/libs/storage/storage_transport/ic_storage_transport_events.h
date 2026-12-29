#pragma once

#include "storage_transport.h"

#include <ydb/core/nbs/cloud/blockstore/libs/kikimr/events.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/disable_copy.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/guarded_sglist.h>

#include <ydb/core/blobstorage/ddisk/ddisk.h>
#include <ydb/core/mind/bscontroller/types.h>

#include <functional>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

////////////////////////////////////////////////////////////////////////////////

struct TEvTransportPrivate
{
    struct TConnect: TDisableCopyMove
    {
        using TResult = NKikimrBlobStorage::NDDisk::TEvConnectResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        // Retain session credentials until PB registration has been verified.
        TResult ConnectionResult;
        NThreading::TPromise<TResult> ConnectPromise =
            NThreading::NewPromise<TResult>();
        NThreading::TPromise<ui32> DisconnectPromise =
            NThreading::NewPromise<ui32>();
        // Issued by the PB once; reuse on BUSY/OVERLOADED retries.
        ui64 RegistrationToken = 0;

        TConnect(
            const NActors::TActorId& serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials)
            : ServiceId(serviceId)
            , Credentials(credentials)
        {}

        ~TConnect();
    };

    struct TWriteToPBuffer: TDisableCopyMove
    {
        using TResult =
            NKikimrBlobStorage::NDDisk::TEvWritePersistentBufferResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const NKikimr::NDDisk::TBlockSelector Selector;
        const ui64 Lsn;
        const NKikimr::NDDisk::TWriteInstruction Instruction;
        const TGuardedSgList Data;
        // Checksums of Data. Empty means the transport computes them.
        const TBlockChecksums Checksums;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TWriteToPBuffer(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            const NKikimr::NDDisk::TBlockSelector& selector,
            const ui64 lsn,
            const NKikimr::NDDisk::TWriteInstruction instruction,
            const TGuardedSgList& data,
            const TBlockChecksums& checksums,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Selector(selector)
            , Lsn(lsn)
            , Instruction(instruction)
            , Data(data)
            , Checksums(checksums)
            , TraceId(std::move(traceId))

        {}

        ~TWriteToPBuffer();
    };

    struct TWriteToDDisk: TDisableCopyMove
    {
        using TResult = NKikimrBlobStorage::NDDisk::TEvWriteResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const NKikimr::NDDisk::TBlockSelector Selector;
        const NKikimr::NDDisk::TWriteInstruction Instruction;
        const TGuardedSgList Data;
        // Checksums of Data. Empty means the transport computes them.
        const TBlockChecksums Checksums;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TWriteToDDisk(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            const NKikimr::NDDisk::TBlockSelector& selector,
            const NKikimr::NDDisk::TWriteInstruction instruction,
            const TGuardedSgList& data,
            const TBlockChecksums& checksums,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Selector(selector)
            , Instruction(instruction)
            , Data(data)
            , Checksums(checksums)
            , TraceId(std::move(traceId))

        {}

        ~TWriteToDDisk();
    };

    struct TBatchEraseFromPBuffer: TDisableCopyMove
    {
        using TResult =
            NKikimrBlobStorage::NDDisk::TEvErasePersistentBufferResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const TVector<TPBufferKey> PBufferKeys;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TBatchEraseFromPBuffer(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            TVector<TPBufferKey> pBufferKeys,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , PBufferKeys(std::move(pBufferKeys))
            , TraceId(std::move(traceId))
        {}

        ~TBatchEraseFromPBuffer();
    };

    struct TBarrierEraseFromPBuffer: TDisableCopyMove
    {
        using TResult =
            NKikimrBlobStorage::NDDisk::TEvErasePersistentBufferResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const ui64 Lsn;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TBarrierEraseFromPBuffer(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            ui64 lsn,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Lsn(lsn)
            , TraceId(std::move(traceId))
        {}

        ~TBarrierEraseFromPBuffer();
    };

    struct TReadFromPBuffer: TDisableCopyMove
    {
        using TResult =
            NKikimrBlobStorage::NDDisk::TEvReadPersistentBufferResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const NKikimr::NDDisk::TBlockSelector Selector;
        const TPBufferKey PBufferKey;
        const NKikimr::NDDisk::TReadInstruction Instruction;
        TGuardedSgList Data;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TReadFromPBuffer(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            const NKikimr::NDDisk::TBlockSelector& selector,
            const TPBufferKey pBufferKey,
            const NKikimr::NDDisk::TReadInstruction instruction,
            const TGuardedSgList& data,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Selector(selector)
            , PBufferKey(pBufferKey)
            , Instruction(instruction)
            , Data(data)
            , TraceId(std::move(traceId))

        {}

        ~TReadFromPBuffer();
    };

    struct TReadFromDDisk: TDisableCopyMove
    {
        using TResult = NKikimrBlobStorage::NDDisk::TEvReadResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const NKikimr::NDDisk::TBlockSelector Selector;
        const NKikimr::NDDisk::TReadInstruction Instruction;
        TGuardedSgList Data;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TReadFromDDisk(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            const NKikimr::NDDisk::TBlockSelector& selector,
            const NKikimr::NDDisk::TReadInstruction instruction,
            TGuardedSgList data,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Selector(selector)
            , Instruction(instruction)
            , Data(std::move(data))
            , TraceId(std::move(traceId))
        {}

        ~TReadFromDDisk();
    };

    struct TSyncWithPBuffer: TDisableCopyMove
    {
        using TResult = NKikimrBlobStorage::NDDisk::TEvSyncResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const TVector<NKikimr::NDDisk::TBlockSelector> Selectors;
        const TVector<TPBufferKey> PBufferKeys;
        const NKikimr::NBsController::TDDiskId PBufferId;
        const NKikimr::NDDisk::TQueryCredentials PBufferCredentials;
        NWilson::TTraceId TraceId;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TSyncWithPBuffer(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            TVector<NKikimr::NDDisk::TBlockSelector> selectors,
            TVector<TPBufferKey> pBufferKeys,
            const NKikimr::NBsController::TDDiskId& pBufferId,
            const NKikimr::NDDisk::TQueryCredentials& pBufferCredentials,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Selectors(std::move(selectors))
            , PBufferKeys(std::move(pBufferKeys))
            , PBufferId(pBufferId)
            , PBufferCredentials(pBufferCredentials)
            , TraceId(std::move(traceId))
        {}

        ~TSyncWithPBuffer();
    };

    struct TListPBufferEntries: TDisableCopyMove
    {
        using TResult =
            NKikimrBlobStorage::NDDisk::TEvListPersistentBufferResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TListPBufferEntries(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials)
            : ServiceId(serviceId)
            , Credentials(credentials)
        {}

        ~TListPBufferEntries();
    };

    struct TDeleteTabletChunks: TDisableCopyMove
    {
        using TResult = NKikimrBlobStorage::NDDisk::TEvDeleteTabletChunksResult;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        NThreading::TPromise<TResult> Promise =
            NThreading::NewPromise<TResult>();

        TDeleteTabletChunks(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials)
            : ServiceId(serviceId)
            , Credentials(credentials)
        {}

        ~TDeleteTabletChunks();
    };

    // TODO delete this 'using' after name's fix on the YDB's side.
    using TProtoEvWriteToManyPersistentBuffersResult =
        NKikimrBlobStorage::NDDisk::TEvWritePersistentBuffersResult;
    using TProtoEvWriteToManyPersistentBuffers =
        NKikimrBlobStorage::NDDisk::TEvWritePersistentBuffers;

    struct TWriteToManyPBuffers: TDisableCopyMove
    {
        using TResult = TProtoEvWriteToManyPersistentBuffersResult;
        using TCallback = std::function<void(const TResult&)>;

        const NActors::TActorId ServiceId;
        const NKikimr::NDDisk::TQueryCredentials Credentials;
        const NKikimr::NDDisk::TBlockSelector Selector;
        const ui64 Lsn;
        const NKikimr::NDDisk::TWriteInstruction Instruction;
        const TVector<NKikimrBlobStorage::NDDisk::TDDiskId> PersistentBufferIds;
        const TDuration ReplyTimeout;

        const TGuardedSgList Data;
        // Checksums of Data. Empty means the transport computes them.
        const TBlockChecksums Checksums;
        const TCallback Callback;

        NWilson::TTraceId TraceId;
        size_t CallbackCallCount = 0;

        TWriteToManyPBuffers(
            const NActors::TActorId serviceId,
            const NKikimr::NDDisk::TQueryCredentials& credentials,
            const NKikimr::NDDisk::TBlockSelector& selector,
            const ui64 lsn,
            const NKikimr::NDDisk::TWriteInstruction instruction,
            TVector<NKikimrBlobStorage::NDDisk::TDDiskId> persistentBufferIds,
            const TDuration replyTimeout,
            const TGuardedSgList& data,
            const TBlockChecksums& checksums,
            TCallback callback,
            NWilson::TTraceId traceId)
            : ServiceId(serviceId)
            , Credentials(credentials)
            , Selector(selector)
            , Lsn(lsn)
            , Instruction(instruction)
            , PersistentBufferIds(std::move(persistentBufferIds))
            , ReplyTimeout(replyTimeout)
            , Data(data)
            , Checksums(checksums)
            , Callback(std::move(callback))
            , TraceId(std::move(traceId))
        {
            Y_ABORT_UNLESS(Callback);
        }

        ~TWriteToManyPBuffers();

        void Reply(const TResult& result);
    };

    enum EEvents
    {
        EvConnect,
        EvWriteToPBuffer,
        EvWriteToDDisk,
        EvBatchEraseFromPBuffer,
        EvBarrierEraseFromPBuffer,
        EvReadFromPBuffer,
        EvReadFromDDisk,
        EvSyncWithPBuffer,
        EvListPBufferEntries,
        EvWriteToManyPBuffers,
        EvDeleteTabletChunks,
        EvRecoveryTimeout,
    };

    // Bounds one PB handshake or one List attempt, including remote I/O.
    struct TEvRecoveryTimeout
        : NActors::TEventLocal<TEvRecoveryTimeout, EvRecoveryTimeout>
    {
        const ui64 RequestId;

        explicit TEvRecoveryTimeout(ui64 requestId)
            : RequestId(requestId)
        {}
    };

    using TEvConnect = TRequestEvent<TConnect, EEvents::EvConnect>;

    using TEvReadFromPBuffer =
        TRequestEvent<TReadFromPBuffer, EEvents::EvReadFromPBuffer>;

    using TEvReadFromDDisk =
        TRequestEvent<TReadFromDDisk, EEvents::EvReadFromDDisk>;

    using TEvWriteToPBuffer =
        TRequestEvent<TWriteToPBuffer, EEvents::EvWriteToPBuffer>;

    using TEvWriteToDDisk =
        TRequestEvent<TWriteToDDisk, EEvents::EvWriteToDDisk>;

    using TEvSyncWithPBuffer =
        TRequestEvent<TSyncWithPBuffer, EEvents::EvSyncWithPBuffer>;

    using TEvBatchEraseFromPBuffer =
        TRequestEvent<TBatchEraseFromPBuffer, EEvents::EvBatchEraseFromPBuffer>;

    using TEvBarrierEraseFromPBuffer = TRequestEvent<
        TBarrierEraseFromPBuffer,
        EEvents::EvBarrierEraseFromPBuffer>;

    using TEvListPBufferEntries =
        TRequestEvent<TListPBufferEntries, EEvents::EvListPBufferEntries>;

    using TEvWriteToManyPBuffers =
        TRequestEvent<TWriteToManyPBuffers, EEvents::EvWriteToManyPBuffers>;

    using TEvDeleteTabletChunks =
        TRequestEvent<TDeleteTabletChunks, EEvents::EvDeleteTabletChunks>;
};

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
