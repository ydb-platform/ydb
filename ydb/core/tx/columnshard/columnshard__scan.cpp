#include "columnshard.h"
#include "columnshard__scan.h"
#include "columnshard_impl.h"

#include "engines/predicate/filter.h"
#include "engines/reader/transaction/tx_internal_scan.h"
#include "engines/reader/transaction/tx_scan.h"

#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/protos/kqp.pb.h>

#include <ydb/library/actors/core/log.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT TX_COLUMNSHARD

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

    YDB_LOG_DEBUG("EvScan at tablet",
        {"txId", txId},
        {"scanId", scanId},
        {"requested", requestedSnapshot},
        {"version", readVersion},
        {"readable", maxReadVersion},
        {"tabletID", TabletID()});

    // A copy has frozen data, but its path may be dropped by the requested snapshot.
    const auto& requiredSnapshot = std::max(requestedSnapshot, readVersion);
    if (requiredSnapshot > maxReadVersion) {
        WaitingScans.emplace(requiredSnapshot, ev.Release());
        Counters.GetTabletCounters()->SetCounter(COUNTER_SCANS_WAITING_SNAPSHOT, WaitingScans.size());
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

    SnapshotOrdering.OnScanAdmitted(readVersion);
    Execute(new NOlap::NReader::TTxScan(this, ev, std::move(target)), ctx);
}

void TColumnShard::Handle(TEvColumnShard::TEvInternalScan::TPtr& ev, const TActorContext& ctx) {
    const auto& request = *ev->Get();
    const auto& readSnapshot = request.GetSnapshot();
    if (readSnapshot > SnapshotOrdering.GetMaxAllowedScanSnapshot(*ProgressTxController)) {
        WaitingScans.emplace(readSnapshot, ev.Release());
        Counters.GetTabletCounters()->SetCounter(COUNTER_SCANS_WAITING_SNAPSHOT, WaitingScans.size());
        WaitForScanPlanStep(readSnapshot.GetPlanStep());
        return;
    }
    auto accessor = TablesManager.BuildTableMetadataAccessor(
        "internal_request", request.GetPathId().GetInternalPathId(), request.GetPathId().GetSchemeShardLocalPathId(), readSnapshot);
    if (accessor.IsFail()) {
        NOlap::NReader::SendScanError(TabletID(), ev->Sender, 1, TStringBuilder() << request.GetPathId(), "cannot build table metadata accessor",
            accessor.GetErrorMessage(), ctx);
        return;
    }
    NOlap::NReader::TScanTarget target{ readSnapshot, accessor.DetachResult(),
        request.RangesFilter ? request.RangesFilter : std::make_shared<NOlap::TPKRangesFilter>(NOlap::TPKRangesFilter::BuildEmpty()) };
    SnapshotOrdering.OnScanAdmitted(readSnapshot);
    Execute(new NOlap::NReader::TTxInternalScan(this, ev, std::move(target)), ctx);
}

}   // namespace NKikimr::NColumnShard
