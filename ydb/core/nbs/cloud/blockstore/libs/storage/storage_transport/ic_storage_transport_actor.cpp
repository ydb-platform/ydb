#include "ic_storage_transport_actor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_checksums.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/disk_description.h>

#include <ydb/core/nbs/cloud/storage/core/libs/actors/helpers.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/error_utils.h>

#include <ydb/library/actors/util/rope.h>

namespace NYdb::NBS::NBlockStore::NStorage::NTransport {

using namespace NActors;
using namespace NKikimr;

static_assert(ChecksumUnitSize == NDDisk::IntegrityUnitSize);

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TEvent, typename TMap>
void RejectAllPending(TMap& map)
{
    for (auto& request: map) {
        TEvent event;
        SetErrorStatus(
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
            DestroyErrorMessage,
            event.Record);
        request.second->Promise.SetValue(std::move(event.Record));
    }
    map.clear();
}

void RejectAllPending(
    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvConnect>>& map)
{
    for (auto& request: map) {
        NKikimrBlobStorage::NDDisk::TEvConnectResult record;
        SetErrorStatus(
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
            DestroyErrorMessage,
            record);
        request.second->ConnectPromise.SetValue(std::move(record));
    }
    map.clear();
}

template <typename T>
void SetUndeliveryError(T& record)
{
    SetErrorStatus(
        NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
        UndeliveryErrorMessage,
        record);
}

template <typename T>
void SetSessionBrokenError(T& record)
{
    SetErrorStatus(
        NKikimrBlobStorage::NDDisk::TReplyStatus::OUTDATED,
        SessionBrokenErrorMessage,
        record);
}

template <typename TEvent, typename TMap>
void RejectRequestsForNode(TMap& map, ui32 nodeId)
{
    for (auto it = map.begin(); it != map.end();) {
        auto& request = it->second;
        if (request->ServiceId.NodeId() == nodeId) {
            TEvent event;
            SetSessionBrokenError(event.Record);
            request->Promise.SetValue(std::move(event.Record));

            map.erase(it++);
        } else {
            ++it;
        }
    }
}

void RejectRequestsForNode(
    THashMap<ui64, std::unique_ptr<TEvTransportPrivate::TEvConnect>>& map,
    ui32 nodeId)
{
    for (auto it = map.begin(); it != map.end();) {
        auto& request = it->second;
        if (request->ServiceId.NodeId() == nodeId) {
            const bool toPBuffer =
                request->Credentials.RequestKind ==
                NKikimrBlobStorage::NDDisk::TQueryCredentials::
                    REQUEST_KIND_TO_PERSISTENT_BUFFER;
            if (toPBuffer) {
                // Nobody watches the disconnect of a PBuffer connection.
                NKikimrBlobStorage::NDDisk::TEvConnectResult record;
                SetUndeliveryError(record);
                request->ConnectPromise.SetValue(std::move(record));
            } else {
                request->DisconnectPromise.SetValue(nodeId);
            }

            map.erase(it++);
        } else {
            ++it;
        }
    }
}

// Attaches the payload. A non-empty checksums vector is the caller's
// checksums and is sent verbatim. An empty vector is a temporary fallback:
// compute the checksums after the copy when checksums are enabled.
template <typename TRequest>
void AttachPayload(
    TRequest& request,
    TRope rope,
    const TBlockChecksums& checksums,
    bool enableChecksums)
{
    if (!checksums.empty()) {
        Y_DEBUG_ABORT_UNLESS(
            checksums.size() == rope.size() / ChecksumUnitSize);
        request.AddPayloadWithChecksum(std::move(rope), checksums);
        return;
    }

    if (enableChecksums) {
        request.AddPayloadThenChecksum(std::move(rope));
    } else {
        request.AddPayload(std::move(rope));
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TActorId CreateTransportActor(
    const TDiskDescription& diskDescription,
    ui32 dbgIndex,
    bool enableChecksums,
    std::shared_ptr<TDirectSessionRegistry> directSessionRegistry)
{
    auto actor = std::make_unique<TICStorageTransportActor>(
        diskDescription,
        dbgIndex,
        enableChecksums,
        std::move(directSessionRegistry));

    return TActivationContext::Register(
        actor.release(),
        TActorId(),
        TMailboxType::ReadAsFilled,
        NKikimr::AppData()->SystemPoolId);
}

////////////////////////////////////////////////////////////////////////////////

TICStorageTransportActor::TICStorageTransportActor(
    const TDiskDescription& diskDescription,
    ui32 dbgIndex,
    bool enableChecksums,
    std::shared_ptr<TDirectSessionRegistry> directSessionRegistry)
    : LogTitle(
          GetCycleCount(),
          TLogTitle::TInterconnectTransport{
              .DiskId = diskDescription.DiskId,
              .TabletId = diskDescription.TabletId,
              .Generation = diskDescription.Generation,
              .DBGIndex = dbgIndex})
    , DirectSessionRegistry(std::move(directSessionRegistry))
    , EnableChecksums(enableChecksums)
{}

TICStorageTransportActor::~TICStorageTransportActor()
{
    RejectAllPending(ConnectRequests);
    RejectAllPending<NDDisk::TEvReadPersistentBufferResult>(
        ReadFromPBufferRequests);
    RejectAllPending<NDDisk::TEvReadResult>(ReadFromDDiskRequests);
    RejectAllPending<NDDisk::TEvWritePersistentBufferResult>(
        WriteToPBufferRequests);
    RejectAllPending<NDDisk::TEvWriteResult>(WriteToDDiskRequests);
    RejectAllPending<NDDisk::TEvSyncResult>(FlushFromPBufferRequests);
    RejectAllPending<NDDisk::TEvErasePersistentBufferResult>(
        BatchEraseFromPBufferRequests);
    RejectAllPending<NDDisk::TEvErasePersistentBufferResult>(
        BarrierEraseFromPBufferRequests);
    RejectAllPending<NDDisk::TEvListPersistentBufferResult>(
        ListPBufferEntriesRequests);
    RejectAllPending<NDDisk::TEvDeleteTabletChunksResult>(
        DeleteTabletChunksRequests);

    for (auto& [id, requestInfo]: WriteToManyPBuffersRequests) {
        auto response = MakeWritePersistentBuffersResult(
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
            DestroyErrorMessage,
            requestInfo.Request->PersistentBufferIds);
        requestInfo.Request->Reply(response->Record);
    }
}

void TICStorageTransportActor::Bootstrap(const TActorContext& ctx)
{
    Y_UNUSED(ctx);
    Become(&TThis::StateWork);
}

void TICStorageTransportActor::HandleConnect(
    const TEvTransportPrivate::TEvConnect::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ++RequestIdGenerator;
    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvConnect with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto [it, inserted] =
        ConnectRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    const auto& request = *it->second;
    // Keep track of the subscription even if this attempt never connects.
    ICSubscribedNodes.try_emplace(request.ServiceId.NodeId());

    SendWithUndeliveryTracking(
        ctx,
        request.ServiceId,
        std::make_unique<NDDisk::TEvConnect>(request.Credentials),
        requestId,
        NWilson::TTraceId(),
        ESubscribeOnSession::Yes);
}

void TICStorageTransportActor::HandleConnectUndelivery(
    const NKikimr::NDDisk::TEvConnect::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvConnect undelivery with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ConnectRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result = NKikimrBlobStorage::NDDisk::TEvConnectResult();
        SetUndeliveryError(result);
        request.ConnectPromise.SetValue(std::move(result));
        ConnectRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_WARN(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ConnectEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleConnectResult(
    const NDDisk::TEvConnectResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvConnectResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ConnectRequests.FindPtr(requestId)) {
        auto& request = **r;
        if (ev->Get()->Record.GetStatus() ==
                NKikimrBlobStorage::NDDisk::TReplyStatus::OK &&
            request.Credentials.RequestKind ==
                NKikimrBlobStorage::NDDisk::TQueryCredentials::
                    REQUEST_KIND_TO_PERSISTENT_BUFFER)
        {
            request.ConnectionResult = ev->Get()->Record;
            SendPBufferRegistration(requestId, ctx);
            return;
        }
        CompleteConnect(requestId, std::move(ev->Get()->Record), request);
    } else {
        // That means that request is already completed
        LOG_WARN(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ConnectEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::CompleteConnect(
    ui64 requestId,
    TEvTransportPrivate::TConnect::TResult result,
    TEvTransportPrivate::TConnect& request)
{
    // A failed attempt has no live connection to notify on session loss.
    if (result.GetStatus() == NKikimrBlobStorage::NDDisk::TReplyStatus::OK) {
        ICSubscribedNodes[request.ServiceId.NodeId()].push_back(
            std::move(request.DisconnectPromise));
    }
    request.ConnectPromise.SetValue(std::move(result));
    ConnectRequests.erase(requestId);
}

void TICStorageTransportActor::CompletePBufferConnection(
    ui64 requestId,
    ui32 status,
    TString reason)
{
    if (auto* r = ConnectRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result = std::move(request.ConnectionResult);
        result.SetStatus(
            static_cast<NKikimrBlobStorage::NDDisk::TReplyStatus::E>(status));
        result.SetErrorReason(std::move(reason));
        CompleteConnect(requestId, std::move(result), request);
    }
}

void TICStorageTransportActor::HandleGetPersistentBufferRegistrationTokenResult(
    const NDDisk::TEvGetPersistentBufferRegistrationTokenResult::TPtr& ev,
    const TActorContext& ctx)
{
    if (auto* r = ConnectRequests.FindPtr(ev->Cookie)) {
        const auto& result = ev->Get()->Record;
        if (result.GetStatus() != NKikimrBlobStorage::NDDisk::TReplyStatus::OK)
        {
            CompletePBufferConnection(
                ev->Cookie,
                result.GetStatus(),
                result.GetErrorReason());
            return;
        }
        (*r)->RegistrationToken = result.GetToken();
        SendPBufferRegistration(ev->Cookie, ctx);
    }
}

void TICStorageTransportActor::
    HandleGetPersistentBufferRegistrationTokenUndelivery(
        const NDDisk::TEvGetPersistentBufferRegistrationToken::TPtr& ev,
        const TActorContext& ctx)
{
    Y_UNUSED(ctx);
    NKikimrBlobStorage::NDDisk::TEvConnectResult result;
    SetUndeliveryError(result);
    CompletePBufferConnection(
        ev->Cookie,
        result.GetStatus(),
        result.GetErrorReason());
}

void TICStorageTransportActor::HandleRegisterPersistentBufferUndelivery(
    const NDDisk::TEvRegisterPersistentBuffer::TPtr& ev,
    const TActorContext& ctx)
{
    Y_UNUSED(ctx);
    NKikimrBlobStorage::NDDisk::TEvConnectResult result;
    SetUndeliveryError(result);
    CompletePBufferConnection(
        ev->Cookie,
        result.GetStatus(),
        result.GetErrorReason());
}

void TICStorageTransportActor::SendPBufferRegistration(
    ui64 requestId,
    const TActorContext& ctx)
{
    if (auto* r = ConnectRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto credentials = request.Credentials;
        credentials.DDiskInstanceGuid =
            request.ConnectionResult.GetDDiskInstanceGuid();
        credentials.ConnectionToken.emplace(
            request.ConnectionResult.GetConnectionToken());
        if (!request.RegistrationToken) {
            SendWithUndeliveryTracking(
                ctx,
                request.ServiceId,
                std::make_unique<
                    NDDisk::TEvGetPersistentBufferRegistrationToken>(
                    credentials),
                requestId,
                NWilson::TTraceId(),
                ESubscribeOnSession::No);
            return;
        }
        SendWithUndeliveryTracking(
            ctx,
            request.ServiceId,
            std::make_unique<NDDisk::TEvRegisterPersistentBuffer>(
                credentials,
                request.RegistrationToken),
            requestId,
            NWilson::TTraceId(),
            ESubscribeOnSession::No);
    }
}

void TICStorageTransportActor::HandleRegistrationRetry(
    const TEvents::TEvWakeup::TPtr& ev,
    const TActorContext& ctx)
{
    SendPBufferRegistration(ev->Get()->Tag, ctx);
}

void TICStorageTransportActor::HandleRegisterPersistentBufferResult(
    const NDDisk::TEvRegisterPersistentBufferResult::TPtr& ev,
    const TActorContext& ctx)
{
    auto* r = ConnectRequests.FindPtr(ev->Cookie);
    if (!r) {
        return;
    }
    const auto& result = ev->Get()->Record;
    using TStatus = NKikimrBlobStorage::NDDisk::TReplyStatus;
    if (result.GetStatus() == TStatus::BUSY ||
        result.GetStatus() == TStatus::OVERLOADED)
    {
        // Reuse the issued token. A retry must not extend the registration
        // lifetime or revive a registration after its removal.
        ctx.Schedule(
            TDuration::MilliSeconds(100),
            new TEvents::TEvWakeup(ev->Cookie));
        return;
    }
    if (result.GetStatus() != TStatus::OK &&
        result.GetStatus() != TStatus::INCORRECT_REQUEST)
    {
        CompletePBufferConnection(
            ev->Cookie,
            result.GetStatus(),
            result.GetErrorReason());
        return;
    }
    const auto& request = **r;
    auto credentials = request.Credentials;
    credentials.DDiskInstanceGuid =
        request.ConnectionResult.GetDDiskInstanceGuid();
    credentials.ConnectionToken.emplace(
        request.ConnectionResult.GetConnectionToken());
    // A duplicate registration is rejected. Verify that the existing
    // registration is still served before publishing the connected session to
    // the partition.
    SendWithUndeliveryTracking(
        ctx,
        request.ServiceId,
        std::make_unique<NDDisk::TEvListPersistentBuffer>(credentials),
        ev->Cookie,
        NWilson::TTraceId(),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleWritePersistentBuffer(
    const TEvTransportPrivate::TEvWriteToPBuffer::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;
    auto [it, inserted] =
        WriteToPBufferRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvWriteToPBuffer with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto guard = msg->Data.Acquire()) {
        auto request = std::make_unique<NDDisk::TEvWritePersistentBuffer>(
            msg->Credentials,
            msg->Selector,
            msg->Lsn,
            msg->Instruction);

        const auto& sglist = guard.Get();
        TRope rope = TRope::Uninitialized(SgListGetSize(sglist));
        SgListCopy(sglist, CreateSgList(rope));
        AttachPayload(
            *request,
            std::move(rope),
            msg->Checksums,
            EnableChecksums);
        // TODO(RFC 006): checksums should be computed by the Partition and
        // carried down to here rather than recomputed post-copy; computing it
        // after SgListCopy only covers corruption from this point on and bakes
        // in anything already wrong upstream of the copy.

        SendWithUndeliveryTracking(
            ctx,
            msg->ServiceId,
            std::move(request),
            requestId,
            std::move(msg->TraceId),
            ESubscribeOnSession::No);

        return;
    }

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvWriteToPBuffer with requestId# %lu was failed - can't "
        "acquire data. Returning an immediate error.",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto errorResponse =
        std::make_unique<NDDisk::TEvWritePersistentBufferResult>();
    SetCantAcquireStatus(errorResponse->Record);

    ctx.Send(MakeHolder<IEventHandle>(
        ctx.SelfID,
        ctx.SelfID,
        errorResponse.release(),
        0,           // flags
        requestId,   // cookie
        nullptr,
        std::move(msg->TraceId)));
}

void TICStorageTransportActor::HandleWritePersistentBufferResult(
    const NDDisk::TEvWritePersistentBufferResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvWritePersistentBufferResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = WriteToPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        WriteToPBufferRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s WritePersistentBufferEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleWritePersistentBufferUndelivery(
    const NKikimr::NDDisk::TEvWritePersistentBuffer::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvWritePersistentBuffer undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = WriteToPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result =
            NKikimrBlobStorage::NDDisk::TEvWritePersistentBufferResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        WriteToPBufferRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s WritePersistentBufferEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleWriteToManyPersistentBuffers(
    const TEvTransportPrivate::TEvWriteToManyPBuffers::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;
    TSet<NKikimrBlobStorage::NDDisk::TDDiskId, TDDiskIdLess> waitingReplies;
    for (const auto& diskId: msg->PersistentBufferIds) {
        waitingReplies.emplace(diskId);
    }

    auto [it, inserted] = WriteToManyPBuffersRequests.emplace(
        requestId,
        TWriteToManyPBuffersReqInfo{
            .Request =
                std::unique_ptr<TEvTransportPrivate::TEvWriteToManyPBuffers>(
                    ev->Release().Release()),
            .WaitingReplies = std::move(waitingReplies),
        });
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent WriteToManyPersistentBuffers/TEvWriteToPBuffers with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto guard = msg->Data.Acquire()) {
        auto request =
            std::make_unique<NKikimr::NDDisk::TEvWritePersistentBuffers>(
                msg->Credentials,
                msg->Selector,
                msg->Lsn,
                msg->Instruction,
                msg->PersistentBufferIds,
                msg->ReplyTimeout.MicroSeconds());

        const auto& sglist = guard.Get();
        TRope rope = TRope::Uninitialized(SgListGetSize(sglist));
        SgListCopy(sglist, CreateSgList(rope));
        AttachPayload(
            *request,
            std::move(rope),
            msg->Checksums,
            EnableChecksums);
        // TODO(RFC 006): checksums should be computed by the Partition and
        // carried down to here rather than recomputed post-copy; computing it
        // after SgListCopy only covers corruption from this point on and bakes
        // in anything already wrong upstream of the copy.

        SendWithUndeliveryTracking(
            ctx,
            msg->ServiceId,
            std::move(request),
            requestId,
            std::move(msg->TraceId),
            ESubscribeOnSession::No);
        return;
    }

    LOG_ERROR(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent WriteToManyPersistentBuffers/TEvWriteToPBuffers with "
        "requestId# %lu was failed - can't acquire data. Immediate error's "
        "returning.",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto errorResponse = MakeWritePersistentBuffersResult(
        NKikimrBlobStorage::NDDisk::TReplyStatus::UNKNOWN,
        CantAcquireDataErrorMessage,
        msg->PersistentBufferIds);
    ctx.Send(MakeHolder<IEventHandle>(
        ctx.SelfID,
        ctx.SelfID,
        errorResponse.release(),
        0,           // flags
        requestId,   // cookie
        nullptr,
        std::move(msg->TraceId)));
}

void TICStorageTransportActor::HandleWriteToManyPersistentBuffersUndelivery(
    const NKikimr::NDDisk::TEvWritePersistentBuffers::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvWritePersistentBuffers undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = WriteToManyPBuffersRequests.FindPtr(requestId)) {
        auto& requestInfo = *r;
        auto& request = *requestInfo.Request;

        // Undelivery completes every pending indirect target.
        auto response = MakeFailedIndirectWriteResult(
            NKikimrBlobStorage::NDDisk::TReplyStatus::ERROR,
            UndeliveryErrorMessage,
            request.PersistentBufferIds[0],
            requestInfo.WaitingReplies);
        request.Reply(response->Record);
        WriteToManyPBuffersRequests.erase(requestId);
    } else {
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s WriteToManyPersistentBuffersEvent with requestId# %lu not "
            "found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleWriteToManyPersistentBuffersResult(
    const NKikimr::NDDisk::TEvWritePersistentBuffersResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvWriteToManyPersistentBuffersResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = WriteToManyPBuffersRequests.FindPtr(requestId)) {
        auto& requestInfo = *r;
        auto& request = *requestInfo.Request;
        auto& waitingReplies = requestInfo.WaitingReplies;

        request.Reply(ev->Get()->Record);

        for (const auto& singlePBufferResponse: ev->Get()->Record.GetResult()) {
            waitingReplies.erase(singlePBufferResponse.GetPersistentBufferId());
        }

        if (waitingReplies.empty()) {
            WriteToManyPBuffersRequests.erase(requestId);
        }
    } else {
        LOG_WARN(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s TEvWriteToManyPersistentBuffersResult with requestId# %lu not "
            "found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleWriteToDDisk(
    const TEvTransportPrivate::TEvWriteToDDisk::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;
    auto [it, inserted] =
        WriteToDDiskRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent HandleWriteToDDisk with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto guard = msg->Data.Acquire()) {
        auto request = std::make_unique<NDDisk::TEvWrite>(
            msg->Credentials,
            msg->Selector,
            msg->Instruction);

        const auto& sglist = guard.Get();
        TRope rope = TRope::Uninitialized(SgListGetSize(sglist));
        SgListCopy(sglist, CreateSgList(rope));
        AttachPayload(
            *request,
            std::move(rope),
            msg->Checksums,
            EnableChecksums);

        SendWithUndeliveryTracking(
            ctx,
            msg->ServiceId,
            std::move(request),
            requestId,
            std::move(msg->TraceId),
            ESubscribeOnSession::No);
        return;
    }

    LOG_INFO(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent HandleWriteToDDisk with requestId# %lu was failed - can't "
        "acquire data. Returning an immediate error.",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto errorResponse = std::make_unique<NKikimr::NDDisk::TEvWriteResult>();
    SetCantAcquireStatus(errorResponse->Record);

    ctx.Send(MakeHolder<IEventHandle>(
        ctx.SelfID,
        ctx.SelfID,
        errorResponse.release(),
        0,           // flags
        requestId,   // cookie
        nullptr,
        std::move(msg->TraceId)));
}

void TICStorageTransportActor::HandleWriteToDDiskUndelivery(
    const NKikimr::NDDisk::TEvWrite::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvWrite undelivery with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = WriteToDDiskRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result = NKikimrBlobStorage::NDDisk::TEvWriteResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        WriteToDDiskRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s HandleWriteToDDiskEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleWriteToDDiskResult(
    const NKikimr::NDDisk::TEvWriteResult::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received HandleWriteToDDiskResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = WriteToDDiskRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        WriteToDDiskRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s HandleWriteToDDiskResult with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleBatchErasePersistentBuffer(
    const TEvTransportPrivate::TEvBatchEraseFromPBuffer::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;
    auto [it, inserted] = BatchEraseFromPBufferRequests.emplace(
        requestId,
        ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvBatchEraseFromPBuffer with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto request = std::make_unique<NDDisk::TEvBatchErasePersistentBuffer>(
        msg->Credentials);
    for (const auto& pBufferKey: msg->PBufferKeys) {
        request->AddErase(pBufferKey.Lsn, pBufferKey.Generation);
    }

    ctx.Send(MakeHolder<IEventHandle>(
        msg->ServiceId,
        ctx.SelfID,
        request.release(),
        0,           // flags
        requestId,   // cookie
        nullptr,
        std::move(msg->TraceId)));
}

void TICStorageTransportActor::HandleBarrierErasePersistentBuffer(
    const TEvTransportPrivate::TEvBarrierEraseFromPBuffer::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;
    auto [it, inserted] = BarrierEraseFromPBufferRequests.emplace(
        requestId,
        ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvBarrierEraseFromPBuffer with requestId# %lu lsn# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId,
        msg->Lsn);

    auto request = std::make_unique<NDDisk::TEvErasePersistentBuffer>(
        msg->Credentials,
        msg->Lsn);

    SendWithUndeliveryTracking(
        ctx,
        msg->ServiceId,
        std::move(request),
        requestId,
        std::move(msg->TraceId),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleBatchErasePersistentBufferUndelivery(
    const NDDisk::TEvBatchErasePersistentBuffer::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvBatchErasePersistentBuffer undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = BatchEraseFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result =
            NKikimrBlobStorage::NDDisk::TEvErasePersistentBufferResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        BatchEraseFromPBufferRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s TEvBatchErasePersistentBuffer with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleBarrierErasePersistentBufferUndelivery(
    const NDDisk::TEvErasePersistentBuffer::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvErasePersistentBuffer undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = BarrierEraseFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result =
            NKikimrBlobStorage::NDDisk::TEvErasePersistentBufferResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        BarrierEraseFromPBufferRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s TEvErasePersistentBuffer with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleErasePersistentBufferResult(
    const NDDisk::TEvErasePersistentBufferResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvErasePersistentBufferResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = BatchEraseFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        BatchEraseFromPBufferRequests.erase(requestId);
        return;
    }
    if (auto* r = BarrierEraseFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        BarrierEraseFromPBufferRequests.erase(requestId);
        return;
    }
    // That means that request is already completed
    LOG_ERROR(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s ErasePersistentBufferEvent with requestId# %lu not found",
        LogTitle.GetWithTime().c_str(),
        requestId);
}

void TICStorageTransportActor::HandleReadPersistentBuffer(
    const TEvTransportPrivate::TEvReadFromPBuffer::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;

    auto [it, inserted] =
        ReadFromPBufferRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvReadFromPBuffer with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto request = std::make_unique<NDDisk::TEvReadPersistentBuffer>(
        msg->Credentials,
        msg->Selector,
        msg->PBufferKey.Lsn,
        msg->PBufferKey.Generation,
        msg->Instruction);

    SendWithUndeliveryTracking(
        ctx,
        msg->ServiceId,
        std::move(request),
        requestId,
        std::move(msg->TraceId),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleReadPersistentBufferUndelivery(
    const NKikimr::NDDisk::TEvReadPersistentBuffer::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvReadPersistentBuffer undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ReadFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result =
            NKikimrBlobStorage::NDDisk::TEvReadPersistentBufferResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        ReadFromPBufferRequests.erase(requestId);
    } else {
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ReadPersistentBufferEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleReadPersistentBufferResult(
    const NDDisk::TEvReadPersistentBufferResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvReadPersistentBufferResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    // That means that request is already completed
    if (auto* r = ReadFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        if (auto guard = request.Data.Acquire()) {
            const auto& sglist = guard.Get();
            SgListCopy(CreateSgList(ev->Get()->GetPayload()), sglist);
            request.Promise.SetValue(std::move(ev->Get()->Record));
        } else {
            LOG_INFO(
                ctx,
                NKikimrServices::NBS_PARTITION,
                "%s Received TEvReadPersistentBufferResult with requestId# %lu "
                "was failed - can't acquire data. Aborting.",
                LogTitle.GetWithTime().c_str(),
                requestId);

            NKikimrBlobStorage::NDDisk::TEvReadPersistentBufferResult
                errorResult;
            SetCantAcquireStatus(errorResult);
            request.Promise.SetValue(std::move(errorResult));
        }

        ReadFromPBufferRequests.erase(requestId);
    } else {
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ReadPersistentBufferEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleRead(
    const TEvTransportPrivate::TEvReadFromDDisk::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();
    const ui64 requestId = ++RequestIdGenerator;

    auto [it, inserted] =
        ReadFromDDiskRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvReadFromDDisk with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto request = std::make_unique<NDDisk::TEvRead>(
        msg->Credentials,
        msg->Selector,
        msg->Instruction);

    SendWithUndeliveryTracking(
        ctx,
        msg->ServiceId,
        std::move(request),
        requestId,
        std::move(msg->TraceId),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleReadUndelivery(
    const NKikimr::NDDisk::TEvRead::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvRead undelivery with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ReadFromDDiskRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result = NKikimrBlobStorage::NDDisk::TEvReadResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        ReadFromDDiskRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ReadEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleReadResult(
    const NDDisk::TEvReadResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvReadResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ReadFromDDiskRequests.FindPtr(requestId)) {
        auto& request = **r;
        if (auto guard = request.Data.Acquire()) {
            const auto& sglist = guard.Get();
            SgListCopy(CreateSgList(ev->Get()->GetPayload()), sglist);
            request.Promise.SetValue(std::move(ev->Get()->Record));
        } else {
            LOG_DEBUG(
                ctx,
                NKikimrServices::NBS_PARTITION,
                "%s Received TEvReadResult with requestId# %lu was failed - "
                "can't acquire data.",
                LogTitle.GetWithTime().c_str(),
                requestId);

            NKikimrBlobStorage::NDDisk::TEvReadResult errorResult;
            SetCantAcquireStatus(errorResult);
            request.Promise.SetValue(std::move(errorResult));
        }

        ReadFromDDiskRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ReadEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleSyncWithPersistentBuffer(
    const TEvTransportPrivate::TEvSyncWithPBuffer::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    // SyncWithPBuffer must only be issued for an established pbuffer
    // connection.
    Y_ABORT_UNLESS(msg->PBufferCredentials.DDiskInstanceGuid.has_value());

    const ui64 requestId = ++RequestIdGenerator;

    auto [it, inserted] =
        FlushFromPBufferRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvSyncWithPBuffer with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto request = std::make_unique<NDDisk::TEvSync>(msg->Credentials);
    const auto pBufferId = std::make_tuple(
        msg->PBufferId.NodeId,
        msg->PBufferId.PDiskId,
        msg->PBufferId.DDiskSlotId);

    Y_ABORT_UNLESS(msg->Selectors.size() == msg->PBufferKeys.size());
    for (size_t i = 0; i < msg->Selectors.size(); ++i) {
        request->AddSegmentFromPB(
            pBufferId,
            *msg->PBufferCredentials.DDiskInstanceGuid,
            msg->Selectors[i],
            msg->PBufferKeys[i].Lsn,
            msg->PBufferKeys[i].Generation);
    }

    SendWithUndeliveryTracking(
        ctx,
        msg->ServiceId,
        std::move(request),
        requestId,
        std::move(msg->TraceId),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleSyncWithPersistentBufferUndelivery(
    const NKikimr::NDDisk::TEvSync::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvSync undelivery with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = FlushFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result = NKikimrBlobStorage::NDDisk::TEvSyncResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        FlushFromPBufferRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s SyncEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleSyncWithPersistentBufferResult(
    const NDDisk::TEvSyncResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvSyncResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = FlushFromPBufferRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        FlushFromPBufferRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s SyncEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleListPersistentBuffer(
    const TEvTransportPrivate::TEvListPBufferEntries::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;

    ListPBufferEntriesRequests.emplace(requestId, ev->Release().Release());

    auto request =
        std::make_unique<NDDisk::TEvListPersistentBuffer>(msg->Credentials);

    SendWithUndeliveryTracking(
        ctx,
        msg->ServiceId,
        std::move(request),
        requestId,
        NWilson::TTraceId(),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleListPersistentBufferUndelivery(
    const NKikimr::NDDisk::TEvListPersistentBuffer::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;
    if (ConnectRequests.contains(requestId)) {
        NKikimrBlobStorage::NDDisk::TEvConnectResult result;
        SetUndeliveryError(result);
        CompletePBufferConnection(
            requestId,
            result.GetStatus(),
            result.GetErrorReason());
        return;
    }

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvListPersistentBuffer undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ListPBufferEntriesRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result =
            NKikimrBlobStorage::NDDisk::TEvListPersistentBufferResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        ListPBufferEntriesRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ListPBufferEntries with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleListPersistentBufferResult(
    const NDDisk::TEvListPersistentBufferResult::TPtr& ev,
    const TActorContext& ctx)
{
    auto requestId = ev->Cookie;
    if (ConnectRequests.contains(requestId)) {
        CompletePBufferConnection(
            requestId,
            ev->Get()->Record.GetStatus(),
            ev->Get()->Record.GetErrorReason());
        return;
    }

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received HandleListPersistentBufferResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = ListPBufferEntriesRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        ListPBufferEntriesRequests.erase(requestId);
    } else {
        // That means that request is already completed
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s ListPBufferEntries with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleDeleteTabletChunks(
    const TEvTransportPrivate::TEvDeleteTabletChunks::TPtr& ev,
    const TActorContext& ctx)
{
    auto* msg = ev->Get();

    const ui64 requestId = ++RequestIdGenerator;
    auto [it, inserted] =
        DeleteTabletChunksRequests.emplace(requestId, ev->Release().Release());
    Y_ABORT_UNLESS(inserted);

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Sent TEvDeleteTabletChunks with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    auto request =
        std::make_unique<NDDisk::TEvDeleteTabletChunks>(msg->Credentials);

    SendWithUndeliveryTracking(
        ctx,
        msg->ServiceId,
        std::move(request),
        requestId,
        NWilson::TTraceId(),
        ESubscribeOnSession::No);
}

void TICStorageTransportActor::HandleDeleteTabletChunksUndelivery(
    const NDDisk::TEvDeleteTabletChunks::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received NDDisk::TEvDeleteTabletChunks undelivery with "
        "requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = DeleteTabletChunksRequests.FindPtr(requestId)) {
        auto& request = **r;
        auto result = NKikimrBlobStorage::NDDisk::TEvDeleteTabletChunksResult();
        SetUndeliveryError(result);
        request.Promise.SetValue(std::move(result));
        DeleteTabletChunksRequests.erase(requestId);
    } else {
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s TEvDeleteTabletChunks with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::HandleDeleteTabletChunksResult(
    const NDDisk::TEvDeleteTabletChunksResult::TPtr& ev,
    const TActorContext& ctx)
{
    const ui64 requestId = ev->Cookie;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Received TEvDeleteTabletChunksResult with requestId# %lu",
        LogTitle.GetWithTime().c_str(),
        requestId);

    if (auto* r = DeleteTabletChunksRequests.FindPtr(requestId)) {
        auto& request = **r;
        request.Promise.SetValue(std::move(ev->Get()->Record));
        DeleteTabletChunksRequests.erase(requestId);
    } else {
        LOG_ERROR(
            ctx,
            NKikimrServices::NBS_PARTITION,
            "%s DeleteTabletChunksEvent with requestId# %lu not found",
            LogTitle.GetWithTime().c_str(),
            requestId);
    }
}

void TICStorageTransportActor::PassAway()
{
    for (auto& [nodeId, promises]: ICSubscribedNodes) {
        for (auto& promise: promises) {
            if (!promise.HasValue()) {
                promise.SetValue(nodeId);
            }
        }

        if (nodeId != SelfId().NodeId()) {
            Send(
                TActivationContext::InterconnectProxy(nodeId),
                std::make_unique<TEvents::TEvUnsubscribe>().release());
        }
    }
    ICSubscribedNodes.clear();
    if (DirectSessionRegistry) {
        DirectSessionRegistry->Clear();
    }
    NActors::IActor::PassAway();
}

void TICStorageTransportActor::RejectAllSessionRequestsForNode(
    ui32 nodeId,
    const NActors::TActorContext& ctx)
{
    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s All session's requests for node #%u were rejected",
        LogTitle.GetWithTime().c_str(),
        nodeId);

    RejectRequestsForNode(ConnectRequests, nodeId);
    RejectRequestsForNode<NDDisk::TEvReadPersistentBufferResult>(
        ReadFromPBufferRequests,
        nodeId);
    RejectRequestsForNode<NDDisk::TEvReadResult>(ReadFromDDiskRequests, nodeId);
    RejectRequestsForNode<NDDisk::TEvWritePersistentBufferResult>(
        WriteToPBufferRequests,
        nodeId);
    RejectRequestsForNode<NDDisk::TEvWriteResult>(WriteToDDiskRequests, nodeId);
    RejectRequestsForNode<NDDisk::TEvSyncResult>(
        FlushFromPBufferRequests,
        nodeId);
    RejectRequestsForNode<NDDisk::TEvErasePersistentBufferResult>(
        BatchEraseFromPBufferRequests,
        nodeId);
    RejectRequestsForNode<NDDisk::TEvErasePersistentBufferResult>(
        BarrierEraseFromPBufferRequests,
        nodeId);
    RejectRequestsForNode<NDDisk::TEvListPersistentBufferResult>(
        ListPBufferEntriesRequests,
        nodeId);
    RejectRequestsForNode<NDDisk::TEvDeleteTabletChunksResult>(
        DeleteTabletChunksRequests,
        nodeId);

    for (auto it = WriteToManyPBuffersRequests.begin();
         it != WriteToManyPBuffersRequests.end();)
    {
        auto& requestInfo = it->second;
        if (requestInfo.Request->ServiceId.NodeId() != nodeId) {
            ++it;
            continue;
        }

        auto response = MakeFailedIndirectWriteResult(
            NKikimrBlobStorage::NDDisk::TReplyStatus::OUTDATED,
            SessionBrokenErrorMessage,
            requestInfo.Request->PersistentBufferIds[0],
            requestInfo.WaitingReplies);
        requestInfo.Request->Reply(response->Record);
        WriteToManyPBuffersRequests.erase(it++);
    }
}

void TICStorageTransportActor::HandleICNodeConnected(
    const TEvInterconnect::TEvNodeConnected::TPtr& ev,
    const TActorContext& ctx)
{
    const ui32 nodeId = ev->Get()->NodeId;
    auto directSession = ev->Get()->DirectSession;

    LOG_DEBUG(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Node #%u connected, hasDirectSession# %s",
        LogTitle.GetWithTime().c_str(),
        nodeId,
        directSession ? "true" : "false");

    if (DirectSessionRegistry) {
        if (directSession) {
            DirectSessionRegistry->Set(
                nodeId,
                MakeSessionEntry(ctx.ActorSystem(), std::move(directSession)));
        } else {
            // Reconnect without a direct session must drop any previously
            // published entry so datapath cannot send on a stale session.
            DirectSessionRegistry->Reset(nodeId);
        }
    }
}

void TICStorageTransportActor::HandleICNodeDisconnected(
    const TEvInterconnect::TEvNodeDisconnected::TPtr& ev,
    const TActorContext& ctx)
{
    const ui32 nodeId = ev->Get()->NodeId;

    LOG_WARN(
        ctx,
        NKikimrServices::NBS_PARTITION,
        "%s Node #%u disconnected",
        LogTitle.GetWithTime().c_str(),
        nodeId);

    if (DirectSessionRegistry) {
        DirectSessionRegistry->Reset(nodeId);
    }

    auto it = ICSubscribedNodes.find(nodeId);
    if (it != ICSubscribedNodes.end()) {
        for (auto& disconnectPromise: it->second) {
            if (!disconnectPromise.HasValue()) {
                disconnectPromise.SetValue(nodeId);
            }
        }
        ICSubscribedNodes.erase(it);
    }

    RejectAllSessionRequestsForNode(nodeId, ctx);
}

///////////////////////////////////////////////////////////////////////////////

STFUNC(TICStorageTransportActor::StateWork)
{
    LOG_DEBUG(
        TActivationContext::AsActorContext(),
        NKikimrServices::NBS_PARTITION,
        "%s Processing event: %s from sender: %lu",
        LogTitle.GetWithTime().c_str(),
        ev->GetTypeName().data(),
        ev->Sender.LocalId());

    switch (ev->GetTypeRewrite()) {
        cFunc(TEvents::TEvPoison::EventType, PassAway);

        HFunc(TEvTransportPrivate::TEvConnect, HandleConnect);
        HFunc(NDDisk::TEvConnect, HandleConnectUndelivery);
        HFunc(NDDisk::TEvConnectResult, HandleConnectResult);
        HFunc(TEvents::TEvWakeup, HandleRegistrationRetry);
        HFunc(
            NDDisk::TEvGetPersistentBufferRegistrationTokenResult,
            HandleGetPersistentBufferRegistrationTokenResult);
        HFunc(
            NDDisk::TEvGetPersistentBufferRegistrationToken,
            HandleGetPersistentBufferRegistrationTokenUndelivery);
        HFunc(
            NDDisk::TEvRegisterPersistentBufferResult,
            HandleRegisterPersistentBufferResult);
        HFunc(
            NDDisk::TEvRegisterPersistentBuffer,
            HandleRegisterPersistentBufferUndelivery);

        HFunc(
            TEvTransportPrivate::TEvWriteToPBuffer,
            HandleWritePersistentBuffer);
        HFunc(
            NDDisk::TEvWritePersistentBuffer,
            HandleWritePersistentBufferUndelivery);
        HFunc(
            NDDisk::TEvWritePersistentBufferResult,
            HandleWritePersistentBufferResult);

        HFunc(
            TEvTransportPrivate::TEvWriteToManyPBuffers,
            HandleWriteToManyPersistentBuffers);
        HFunc(
            NKikimr::NDDisk::TEvWritePersistentBuffers,
            HandleWriteToManyPersistentBuffersUndelivery);
        HFunc(
            NKikimr::NDDisk::TEvWritePersistentBuffersResult,
            HandleWriteToManyPersistentBuffersResult);

        HFunc(TEvTransportPrivate::TEvWriteToDDisk, HandleWriteToDDisk);
        HFunc(NDDisk::TEvWrite, HandleWriteToDDiskUndelivery);
        HFunc(NDDisk::TEvWriteResult, HandleWriteToDDiskResult);

        HFunc(
            TEvTransportPrivate::TEvBatchEraseFromPBuffer,
            HandleBatchErasePersistentBuffer);
        HFunc(
            TEvTransportPrivate::TEvBarrierEraseFromPBuffer,
            HandleBarrierErasePersistentBuffer);
        HFunc(
            NDDisk::TEvBatchErasePersistentBuffer,
            HandleBatchErasePersistentBufferUndelivery);
        HFunc(
            NDDisk::TEvErasePersistentBuffer,
            HandleBarrierErasePersistentBufferUndelivery);
        HFunc(
            NDDisk::TEvErasePersistentBufferResult,
            HandleErasePersistentBufferResult);

        HFunc(
            TEvTransportPrivate::TEvReadFromPBuffer,
            HandleReadPersistentBuffer);
        HFunc(
            NDDisk::TEvReadPersistentBuffer,
            HandleReadPersistentBufferUndelivery);
        HFunc(
            NDDisk::TEvReadPersistentBufferResult,
            HandleReadPersistentBufferResult);

        HFunc(TEvTransportPrivate::TEvReadFromDDisk, HandleRead);
        HFunc(NDDisk::TEvRead, HandleReadUndelivery);
        HFunc(NDDisk::TEvReadResult, HandleReadResult);

        HFunc(
            TEvTransportPrivate::TEvSyncWithPBuffer,
            HandleSyncWithPersistentBuffer);
        HFunc(
            NKikimr::NDDisk::TEvSync,
            HandleSyncWithPersistentBufferUndelivery);
        HFunc(
            NKikimr::NDDisk::TEvSyncResult,
            HandleSyncWithPersistentBufferResult);

        HFunc(
            TEvTransportPrivate::TEvListPBufferEntries,
            HandleListPersistentBuffer);
        HFunc(
            NKikimr::NDDisk::TEvListPersistentBuffer,
            HandleListPersistentBufferUndelivery);
        HFunc(
            NKikimr::NDDisk::TEvListPersistentBufferResult,
            HandleListPersistentBufferResult);

        HFunc(
            TEvTransportPrivate::TEvDeleteTabletChunks,
            HandleDeleteTabletChunks);
        HFunc(
            NKikimr::NDDisk::TEvDeleteTabletChunks,
            HandleDeleteTabletChunksUndelivery);
        HFunc(
            NKikimr::NDDisk::TEvDeleteTabletChunksResult,
            HandleDeleteTabletChunksResult);

        HFunc(TEvInterconnect::TEvNodeDisconnected, HandleICNodeDisconnected);
        HFunc(TEvInterconnect::TEvNodeConnected, HandleICNodeConnected);

        default:
            LOG_ERROR(
                TActivationContext::AsActorContext(),
                NKikimrServices::NBS_PARTITION,
                "%s Unhandled event type: %u event %s ",
                LogTitle.GetWithTime().c_str(),
                ev->GetTypeRewrite(),
                ev->ToString().c_str());
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NTransport
