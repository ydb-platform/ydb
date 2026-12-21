#pragma once

#include "upload_rows_counters.h"

#include <ydb/core/tx/data_events/workload_manager_context.h>

#include <ydb/library/actors/core/events.h>
#include <ydb/services/workload_manager/bulk_upsert_classifier.h>

#include <util/generic/function_ref.h>

#include <optional>

namespace NWilson {
class TSpan;
}

namespace NKikimr::NWorkloadManager {
struct TEvContinueRequest;
}

namespace NKikimr::NTxProxy {

class TUploadWorkloadManager {
    enum class EState {
        Initial,  // Pool selection has not started.
        Bypassed, // The upload can proceed without requesting admission.
        Waiting,  // The placement request is awaiting a WLM reply.
        Admitted, // The wait is over. Resolve the table again before writing.
        Rejected  // The upload must return the admission error to the caller.
    };

public:
    struct TStartParams {
        const TString& Database;
        const NSchemeCache::TDomainInfo* Domain;
        TFunctionRef<std::optional<NWorkloadManager::TBulkUpsertContext>()> GetBulkUpsertContext;
        NWilson::TSpan& Span;
    };

    [[nodiscard]] std::optional<TUploadStatus> StartBulkUpsert(const NActors::TActorContext& ctx, TStartParams params);

    /// Returns true if the upload can continue, or false to forward the WLM error to the client.
    [[nodiscard]] bool OnReply(const NWorkloadManager::TEvContinueRequest& reply);
    [[nodiscard]] bool OnUndelivered(const NActors::TEvents::TEvUndelivered& ev, const NActors::TActorContext& ctx);

    bool IsWaiting() const {
        return State == EState::Waiting;
    }

    bool IsAdmitted() const {
        return State == EState::Admitted;
    }

    void Cleanup(const NActors::TActorContext& ctx, TDuration duration, TDuration cpuConsumed);

    template <typename TRecord>
    void ApplyToShardRequest(TRecord& record) const {
        Context.ApplyToShardRequest(record);
    }

    void SetSchedulerQueryId(ui64 queryId) {
        Context.SchedulerQueryId = queryId;
    }

    const TWorkloadManagerContext& GetContext() const {
        return Context;
    }

private:
    void ContinueWithoutPool();

    EState State = EState::Initial;
    TWorkloadManagerContext Context;
    // Non-empty while this upload owes WLM a cleanup.
    TString SessionId;
};

}   // namespace NKikimr::NTxProxy
