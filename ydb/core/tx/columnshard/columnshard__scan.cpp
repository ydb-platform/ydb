#include "columnshard.h"
#include "columnshard__scan.h"
#include "columnshard_impl.h"

#include "engines/reader/transaction/tx_internal_scan.h"
#include "engines/reader/transaction/tx_scan.h"

<<<<<<< HEAD
#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
=======
#include <ydb/core/kqp/common/events/scan.h>
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
#include <ydb/core/protos/kqp.pb.h>

<<<<<<< HEAD
=======
#include <ydb/library/actors/core/log.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT TX_COLUMNSHARD

>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
namespace NKikimr::NColumnShard {

void TColumnShard::Handle(TEvDataShard::TEvKqpScan::TPtr& ev, const TActorContext& ctx) {
    const auto& record = ev->Get()->Record;
    ui64 txId = record.GetTxId();
    const auto& scanId = record.GetScanId();
    const auto pathId = TSchemeShardLocalPathId::FromProto(record);
    const auto& kqpSnapshot = record.GetSnapshot();
    const NOlap::TSnapshot requestedSnapshot(kqpSnapshot.GetStep(), kqpSnapshot.GetTxId());
    const auto maxReadVersion = SnapshotOrdering.GetMaxAllowedScanSnapshot(*ProgressTxController);
    auto readVersion = requestedSnapshot;
    if (const auto copySnapshot = TablesManager.GetCopyVersionOptional(pathId)) {
        // Every backup scan of the copy must see the snapshot at which it was created.
        readVersion = *copySnapshot;
    } else if (requestedSnapshot.IsZero()) {
        // Backup tests skip the read-only copy used by normal exports and send a snapshotless scan to the writable table.
        readVersion = maxReadVersion;
    }
    if (!readVersion.Valid()) {
        NOlap::NReader::SendScanError(
            TabletID(), ev->Sender, record.GetGeneration(), record.GetTablePath(), "invalid scan snapshot", readVersion.DebugString(), ctx);
        return;
    }
    if (record.HasLockTxId() && record.RangesSize() == 0) {
        NOlap::NReader::SendScanError(TabletID(), ev->Sender, record.GetGeneration(), record.GetTablePath(), "missing key range",
            "a locking scan requires at least one key range", ctx);
        return;
    }

<<<<<<< HEAD
    LOG_S_DEBUG("EvScan txId: " << txId << " scanId: " << scanId << " version: " << readVersion << " readable: " << maxReadVersion
                                << " at tablet " << TabletID());

    if (maxReadVersion < readVersion) {
        WaitingScans.emplace(readVersion, std::move(ev));
        WaitPlanStep(readVersion.GetPlanStep());
        return;
    }

=======
    YDB_LOG_DEBUG("EvScan at tablet",
        {"txId", txId},
        {"scanId", scanId},
        {"requested", requestedSnapshot},
        {"version", readVersion},
        {"readable", maxReadVersion},
        {"tabletID", TabletID()});

    // A copy has frozen data, but its path may be dropped by the requested snapshot.
    const auto& requiredSnapshot = std::max(requestedSnapshot, readVersion);
    if (!ScanGate.PassReadableSnapshot(ev, requiredSnapshot, maxReadVersion)) {
        WaitForScanPlanStep(requiredSnapshot.GetPlanStep());
        return;
    }

    auto targetConclusion = NOlap::NReader::BuildScanTarget(*this, record, readVersion);
    if (targetConclusion.IsFail()) {
        NOlap::NReader::SendScanError(TabletID(), ev->Sender, record.GetGeneration(), record.GetTablePath(), "cannot build scan target",
            targetConclusion.GetErrorMessage(), ctx);
        return;
    }
    NOlap::NReader::TScanTarget target = targetConclusion.DetachResult();
    if (!ScanGate.PassLoadedPortions(ev, target)) {
        return;
    }

    SnapshotOrdering.OnScanAdmitted(readVersion);
<<<<<<< HEAD
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
    ScanTxInFlight.insert({ txId, TAppData::TimeProvider->Now() });
    Counters.GetTabletCounters()->SetCounter(COUNTER_SCAN_IN_FLY, ScanTxInFlight.size());
    Execute(new NOlap::NReader::TTxScan(this, ev), ctx);
=======
    Execute(new NOlap::NReader::TTxScan(this, ev, std::move(target)), ctx);
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
}

void TColumnShard::Handle(TEvColumnShard::TEvInternalScan::TPtr& ev, const TActorContext& ctx) {
<<<<<<< HEAD
    Execute(new NOlap::NReader::TTxInternalScan(this, ev), ctx);
=======
    const auto& request = *ev->Get();
    const auto& readSnapshot = request.GetSnapshot();
    if (!ScanGate.PassReadableSnapshot(ev, readSnapshot, SnapshotOrdering.GetMaxAllowedScanSnapshot(*ProgressTxController))) {
        WaitForScanPlanStep(readSnapshot.GetPlanStep());
        return;
    }
    NOlap::NReader::TScanTarget target{ readSnapshot,
        TablesManager.BuildTableMetadataAccessor(
            "internal_request", request.GetPathId().GetInternalPathId(), request.GetPathId().GetSchemeShardLocalPathId(), readSnapshot),
        request.RangesFilter ? request.RangesFilter : std::make_shared<NOlap::TPKRangesFilter>(NOlap::TPKRangesFilter::BuildEmpty()) };
    if (!ScanGate.PassLoadedPortions(ev, target)) {
        return;
    }
    SnapshotOrdering.OnScanAdmitted(readSnapshot);
    Execute(new NOlap::NReader::TTxInternalScan(this, ev, std::move(target)), ctx);
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
}

}   // namespace NKikimr::NColumnShard
