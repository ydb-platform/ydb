#pragma once

#include <ydb/core/base/appdata_fwd.h>

#include <ydb/services/workload_manager/classifiers/bulk_upsert_classifier.h>
#include <ydb/services/workload_manager/classifiers/query_classifier.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/events.h>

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

    /// Asynchronously discover all pools of this database and register them with the local CPU scheduler.
    /// Call on every use. Repeated calls are idempotent and a database DROP ends tracking.
    virtual void TrackDatabase(const TString& databaseId) = 0;

    /// Checks schema membership only. Ready does not imply access or scheduler registration.
    /// Pending means the local registry will send TEvCheckPoolExistsResponse with the same cookie.
    /// The timeout includes delivery to the registry. A zero timeout returns Unavailable.
    /// Keep a caller-side deadline in case the service or the reply becomes unavailable.
    [[nodiscard]] virtual EPoolStatus CheckPoolExists(const TString& databaseId, const TString& poolId, NActors::TActorId replyTo, ui64 cookie,
        TDuration timeout = TDuration::Seconds(10)) = 0;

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
