#pragma once

#include <ydb/core/base/appdata_fwd.h>

#include <ydb/services/workload_manager/bulk_upsert_classifier.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/query_classifier.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/string/builder.h>

#include <atomic>
#include <memory>

namespace NKikimr::NWorkloadManager {

inline TString CreateRequestId(TStringBuf kind) {
    // Leased pool records can outlive the process that allocated their IDs.
    static const ui64 processEpoch = TInstant::Now().MicroSeconds();
    static std::atomic<ui64> sequence{ 0 };
    return TStringBuilder() << kind << '/' << processEpoch << '/' << sequence.fetch_add(1, std::memory_order_relaxed);
}

///
/// Client-side interface for the Workload Manager gateway.
/// Instance is created at node initialization and stored in
/// `AppData()->WorkloadManagerGateway`; consumers access it synchronously.
/// Must be called from an actor handler (uses the activation context).
/// Classifiers are applied as soon as they are loaded; until then queries go to the explicit pool or the default pool.
///
class IGateway {
public:
    virtual ~IGateway() = default;

    /// Creates a classifier for queries.
    /// Returns nullptr when:
    ///  - the workload manager has not published its state yet (still initializing),
    ///  - `databaseId` is empty, or
    ///  - resource pools are disabled for the database (feature flag off, or
    ///    serverless with resource pools on serverless off).
    [[nodiscard]] virtual std::shared_ptr<IQueryClassifier> TryCreateQueryClassifier(const TString& databaseId, TClassifyContext context) = 0;

    /// Creates a classifier for BulkUpsert requests.
    /// Returns nullptr when:
    ///  - the workload manager has not published its state yet,
    ///  - `databaseId` is empty, or
    ///  - resource pools are disabled globally or for this serverless database.
    [[nodiscard]] virtual std::shared_ptr<IClassifier> TryCreateBulkUpsertClassifier(const TString& databaseId, TBulkUpsertContext context) = 0;
};

}   // namespace NKikimr::NWorkloadManager
