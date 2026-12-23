#pragma once

#include <ydb/core/base/appdata_fwd.h>

#include <ydb/services/workload_manager/bulk_upsert_classifier.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/query_classifier.h>

#include <util/generic/string.h>

#include <memory>

namespace NKikimr::NWorkloadManager {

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

    /// Track a resource pool by name in the local resource pool registry.
    ///
    /// Currently, WLM discovers resource pools lazily through user queries
    /// and classifiers. Until automatic pool discovery is implemented,
    /// background consumers must explicitly call TrackPool to ensure
    /// their pools are registered with the local CPU scheduler.
    ///
    /// Call once per (databaseId, poolId) on each node. Repeated calls
    /// are idempotent. The registry tracks the pool across deletion
    /// and recreation, including recreation of a dedicated database at
    /// the same path. A new serverless database requires its own TrackPool.
    ///
    /// Registration is asynchronous. GetReadQuery may return an empty
    /// result until registration completes.
    ///
    /// TODO: Remove this method once automatic pool discovery is implemented.
    virtual void TrackPool(const TString& databaseId, const TString& poolId) = 0;

    // A cold or missing pool has no policy. A lookup also initiates its subscription.
    virtual std::optional<NResourcePool::TPoolSettings> GetPoolSettings(const TString& /*databaseId*/, const TString& /*poolId*/) {
        return std::nullopt;
    }

    // Follows the current configuration. An empty database id is checked against the global switch only.
    virtual bool IsResourcePoolsEnabled(const TString& /*databaseId*/) const {
        return false;
    }

    /// Creates a classifier for queries.
    /// Returns nullptr when:
    ///  - the workload manager has not published its state yet (still initializing),
    ///  - `databaseId` is empty, or
    ///  - resource pools are disabled for the database (feature flag off, or
    ///    serverless with resource pools on serverless off).
    [[nodiscard]] virtual IQueryClassifierPtr TryCreateQueryClassifier(const TString& databaseId, TClassifyContext context) = 0;

    /// Creates a classifier for BulkUpsert requests.
    /// Returns nullptr when:
    ///  - the workload manager has not published its state yet,
    ///  - `databaseId` is empty, or
    ///  - resource pools are disabled globally or for this serverless database.
    [[nodiscard]] virtual IClassifierPtr TryCreateBulkUpsertClassifier(const TString& databaseId, TBulkUpsertContext context) = 0;
};

}   // namespace NKikimr::NWorkloadManager
