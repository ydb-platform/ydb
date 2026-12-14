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

    /// Ask WLM to track a resource pool by name on this node. WLM normally starts
    /// tracking a pool lazily, for example when a user selects it for a query or a
    /// WLM classifier selects it. A pool used only by background work can therefore
    /// miss the trigger for registration with the local CPU scheduler.
    ///
    /// Call once per (databaseId, poolId). The guard watches the pool path and
    /// requests registration when it discovers the pool, including after deletion
    /// and recreation. Repeated calls share the same watch. Registration is
    /// asynchronous, so GetReadQuery may still return an empty result on return.
    ///
    /// TODO: Drive WLM pool discovery from SchemeShard lifecycle notifications
    /// via SchemeBoard so background consumers no longer need this explicit call.
    virtual void TrackPool(const TString& databaseId, const TString& poolId) = 0;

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
