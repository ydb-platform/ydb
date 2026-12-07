#include "upload_workload_manager.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/path.h>

#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/common/session_id.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/services/workload_manager/gateway.h>

namespace NKikimr::NTxProxy {

TUploadWorkloadManager::TStartResult TUploadWorkloadManager::StartBulkUpsert(const NActors::TActorContext& ctx, TStartParams params) {
    auto* appData = AppData(ctx);
    auto& gateway = appData->WorkloadManagerGateway;
    if (!appData->FeatureFlags.GetEnableResourcePoolsForBulkUpsert() || !gateway) {
        return EAction::Continue;
    }

    auto context = params.GetBulkUpsertContext();
    if (!context) {
        return EAction::Continue;
    }
    if (!params.Domain) {
        return TUploadStatus(Ydb::StatusIds::INTERNAL_ERROR, "missing domain information for workload manager admission");
    }

    auto databaseId = CreateDatabaseId(params.Database, params.Domain->IsServerless(), params.Domain->DomainKey);
    auto userToken = context->UserToken;
    auto classifier = gateway->TryCreateBulkUpsertClassifier(databaseId, std::move(*context));
    if (!classifier) {
        return EAction::Continue;
    }

    auto result = classifier->Classify();
    if (std::holds_alternative<NWorkloadManager::TBypass>(result)) {
        return EAction::Continue;
    }
    if (const auto* reject = std::get_if<NWorkloadManager::TReject>(&result)) {
        return TUploadStatus(reject->Code, reject->Message);
    }

    auto& resolved = std::get<NWorkloadManager::TResolvedPoolId>(result);
    Context = { std::move(databaseId), std::move(resolved.PoolId) };
    if (resolved.SkipAdmission) {
        return EAction::Continue;
    }

    TString error;
    if (!params.CheckAccess(error)) {
        return TUploadStatus(Ydb::StatusIds::UNAUTHORIZED, error);
    }

    SessionId = NWorkloadManager::CreateSessionId("bulk-upsert");
    params.Span && params.Span.Event("WorkloadManagerAdmission", { { "pool_id", Context.PoolId } });
    ctx.Send(NWorkloadManager::MakeServiceId(ctx.SelfID.NodeId()),
        new NWorkloadManager::TEvPlaceRequestIntoPool(0, Context.DatabaseId, SessionId, Context.PoolId, std::move(userToken)),
        NActors::IEventHandle::FlagTrackDelivery, 0, params.Span.GetTraceId());
    return EAction::Wait;
}

bool TUploadWorkloadManager::OnReply(const NWorkloadManager::TEvContinueRequest& reply) {
    using EAdmissionResult = NWorkloadManager::TEvContinueRequest::EAdmissionResult;
    // A disk-full response allows reads to proceed, but BulkUpsert always writes.
    if (reply.IsDiskFull() || reply.GetAdmissionResult() == EAdmissionResult::Reject) {
        SessionId.clear();
        return false;
    }
    if (reply.GetAdmissionResult() == EAdmissionResult::ContinueWithoutPool) {
        ContinueWithoutPool();
    } else {
        Context.PoolId = reply.PoolId;
    }
    return true;
}

void TUploadWorkloadManager::ContinueWithoutPool() {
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
