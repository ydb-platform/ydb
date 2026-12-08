#include "upload_workload_manager.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/path.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/common/session_id.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/services/workload_manager/gateway.h>

#include <variant>

namespace NKikimr::NTxProxy {

std::optional<TUploadStatus> TUploadWorkloadManager::StartBulkUpsert(const NActors::TActorContext& ctx, TStartParams params) {
    Y_DEBUG_ABORT_UNLESS(State == EState::Initial);
    auto* appData = AppData(ctx);
    auto& gateway = appData->WorkloadManagerGateway;
    if (!appData->FeatureFlags.GetEnableResourcePoolsForBulkUpsert() || !gateway) {
        State = EState::Bypassed;
        return std::nullopt;
    }

    auto context = params.GetBulkUpsertContext();
    if (!context) {
        State = EState::Bypassed;
        return std::nullopt;
    }
    if (!params.Domain) {
        State = EState::Rejected;
        return TUploadStatus(Ydb::StatusIds::INTERNAL_ERROR, "missing domain information for workload manager admission");
    }

    auto databaseId = CreateDatabaseId(params.Database, params.Domain->IsServerless(), params.Domain->DomainKey);
    auto userToken = context->UserToken;
    auto classifier = gateway->TryCreateBulkUpsertClassifier(databaseId, std::move(*context));
    if (!classifier) {
        State = EState::Bypassed;
        return std::nullopt;
    }

    auto result = classifier->Classify();
    if (std::holds_alternative<NWorkloadManager::TBypass>(result)) {
        State = EState::Bypassed;
        return std::nullopt;
    }
    if (const auto* reject = std::get_if<NWorkloadManager::TReject>(&result)) {
        State = EState::Rejected;
        return TUploadStatus(reject->Code, reject->Message);
    }

    auto& resolved = std::get<NWorkloadManager::TResolvedPoolId>(result);
    Context = { std::move(databaseId), std::move(resolved.PoolId) };
    if (resolved.SkipAdmission) {
        State = EState::Bypassed;
        return std::nullopt;
    }

    TString error;
    if (!params.CheckAccess(error)) {
        State = EState::Rejected;
        return TUploadStatus(Ydb::StatusIds::UNAUTHORIZED, error);
    }

    SessionId = NWorkloadManager::CreateSessionId("bulk-upsert");
    params.Span && params.Span.Event("WorkloadManagerAdmission", { { "pool_id", Context.PoolId } });
    ctx.Send(NWorkloadManager::MakeServiceId(ctx.SelfID.NodeId()),
        new NWorkloadManager::TEvPlaceRequestIntoPool(0, Context.DatabaseId, SessionId, Context.PoolId, std::move(userToken)),
        NActors::IEventHandle::FlagTrackDelivery, 0, params.Span.GetTraceId());
    State = EState::Waiting;
    return std::nullopt;
}

bool TUploadWorkloadManager::OnReply(const NWorkloadManager::TEvContinueRequest& reply) {
    Y_DEBUG_ABORT_UNLESS(State == EState::Waiting);
    using EAdmissionResult = NWorkloadManager::TEvContinueRequest::EAdmissionResult;
    // A disk-full response allows reads to proceed, but BulkUpsert always writes.
    if (reply.IsDiskFull() || reply.GetAdmissionResult() == EAdmissionResult::Reject) {
        State = EState::Rejected;
        SessionId.clear();
        return false;
    }
    if (reply.GetAdmissionResult() == EAdmissionResult::ContinueWithoutPool) {
        ContinueWithoutPool();
    } else {
        Context.PoolId = reply.PoolId;
        State = EState::Admitted;
    }
    return true;
}

bool TUploadWorkloadManager::OnUndelivered(const NActors::TEvents::TEvUndelivered& ev, const NActors::TActorContext& ctx) {
    if (ev.SourceType != NWorkloadManager::TWorkloadManagerEvents::EvPlaceRequestIntoPool) {
        return false;
    }

    Y_DEBUG_ABORT_UNLESS(State == EState::Waiting);
    YDB_LOG_WARN_CTX_COMP(ctx, NKikimrServices::RPC_REQUEST, "Workload manager admission request was not delivered",
        {"poolId", Context.PoolId}, {"sessionId", SessionId});
    ContinueWithoutPool();
    return true;
}

void TUploadWorkloadManager::ContinueWithoutPool() {
    State = EState::Admitted;
    Context = {};
    SessionId.clear();
}

void TUploadWorkloadManager::Cleanup(const NActors::TActorContext& ctx, TDuration duration, TDuration cpuConsumed) {
    if (SessionId) {
        ctx.Send(NWorkloadManager::MakeServiceId(ctx.SelfID.NodeId()),
            new NWorkloadManager::TEvCleanupRequest(Context.DatabaseId, SessionId, Context.PoolId, duration, cpuConsumed));
        SessionId.clear();
    }
}

}   // namespace NKikimr::NTxProxy
