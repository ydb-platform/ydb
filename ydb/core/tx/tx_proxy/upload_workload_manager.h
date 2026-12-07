#pragma once

#include "upload_rows_counters.h"

#include <ydb/core/tx/data_events/workload_manager_context.h>

#include <ydb/services/workload_manager/bulk_upsert_classifier.h>

#include <util/generic/function_ref.h>

#include <optional>
#include <variant>

namespace NWilson {
class TSpan;
}

namespace NKikimr::NWorkloadManager {
struct TEvContinueRequest;
}

namespace NKikimr::NTxProxy {

class TUploadWorkloadManager {
public:
    enum class EAction {
        Continue,
        Wait
    };
    using TStartResult = std::variant<EAction, TUploadStatus>;

    struct TStartParams {
        const TString& Database;
        const NSchemeCache::TDomainInfo* Domain;
        TFunctionRef<std::optional<NWorkloadManager::TBulkUpsertContext>()> GetBulkUpsertContext;
        TFunctionRef<bool(TString&)> CheckAccess;
        NWilson::TSpan& Span;
    };

    [[nodiscard]] TStartResult StartBulkUpsert(const NActors::TActorContext& ctx, TStartParams params);

    /// Returns true if the upload can continue, or false to forward the WLM error to the client.
    [[nodiscard]] bool OnReply(const NWorkloadManager::TEvContinueRequest& reply);
    void ContinueWithoutPool();
    void Cleanup(const NActors::TActorContext& ctx, TDuration duration, TDuration cpuConsumed);

    template <typename TRecord>
    void ApplyToShardRequest(TRecord& record) const {
        Context.ApplyToShardRequest(record);
    }

    const TWorkloadManagerContext& GetContext() const {
        return Context;
    }

private:
    TWorkloadManagerContext Context;
    // Non-empty while this upload owes WLM a cleanup.
    TString SessionId;
};

}   // namespace NKikimr::NTxProxy
