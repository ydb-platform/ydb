#include "common.h"

#include <ydb/core/kqp/compute_actor/kqp_compute_events.h>
#include <ydb/core/tx/columnshard/transactions/locks/read_start.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap::NReader {

const TVersionedPresetSchemas& GetVersionedSchemas(NColumnShard::TColumnShard& shard) {
    static TVersionedPresetSchemas defaultSchemas(
        0, shard.GetStoragesManager(), shard.GetTablesManager().GetSchemaObjectsCache().GetObjectPtrVerified());
    return shard.GetIndexOptional() ? shard.GetIndexAs<TColumnEngineForLogs>().GetVersionedSchemas() : defaultSchemas;
}

void RegisterScanReadRange(NColumnShard::TColumnShard& shard, ui64 lockId, const TScanTarget& target) {
    const auto& table = *target.TableMetadataAccessor;
    const auto pathId = table.GetPathIdVerified();
    const auto schema = table.GetSnapshotSchemaVerified(GetVersionedSchemas(shard), target.Snapshot);
    auto event = std::make_shared<NTxInteractions::TEvReadStartWriter>(pathId, schema->GetIndexInfo().GetPrimaryKey(), target.PKRangesFilter);
    auto& operations = shard.GetOperationsManager();
    operations.AddEventForLock(lockId, event);

    const auto& tables = shard.GetTablesManager();
    const auto* index = tables.GetPrimaryIndexAsOptional<TColumnEngineForLogs>();
    const auto granule = index ? index->GetGranuleOptional(pathId.InternalPathId) : nullptr;
    if (!granule) {
        return;
    }
    const auto truncate = granule->GetLastTruncate();
    if (truncate && target.Snapshot <= *truncate && !tables.GetCopyVersionOptional(pathId.SchemeShardLocalPathId)) {
        operations.GetLockVerified(lockId).SetBroken();
    }
}

bool IsScanLockActive(const NColumnShard::TColumnShard& shard, ui64 lockId, const std::shared_ptr<NColumnShard::TLockSharingInfo>& scanLock) {
    const auto* lock = shard.GetOperationsManager().GetLockOptional(lockId);
    return lock && lock->GetSharingInfo() == scanLock && !lock->NeedsAborting();
}

void SendScanLockInvalidated(ui64 tabletId, const TActorId& recipient, ui32 scanGen, const TActorContext& ctx) {
    auto ev = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>(scanGen, tabletId);
    ev->Record.SetStatus(Ydb::StatusIds::ABORTED);
    const auto issue = NYql::YqlIssue(
        {}, NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED, TStringBuilder() << "Transaction lock invalidated on tablet " << tabletId);
    NYql::IssueToMessage(issue, ev->Record.MutableIssues()->Add());
    ctx.Send(recipient, ev.Release());
}

void SendScanError(const ui64 tabletId, const TActorId& scanComputeActor, const ui32 scanGen, const TString& table, const TString& problem,
    const TString& details, const TActorContext& ctx) {
    YDB_LOG_WARN("",
        {"event", "TTxScan failed"},
        {"problem", problem},
        {"details", details});

    auto ev = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>(scanGen, tabletId);
    ev->Record.SetStatus(Ydb::StatusIds::BAD_REQUEST);
    auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_BAD_REQUEST,
        TStringBuilder() << "Table " << table << " (shard " << tabletId << ") scan failed, reason: " << problem << "/" << details);
    NYql::IssueToMessage(issue, ev->Record.MutableIssues()->Add());

    ctx.Send(scanComputeActor, ev.Release());
}

TConclusion<TReadMetadataBase::TConstPtr> MakeReadMetadata(NColumnShard::TColumnShard* self, const NColumnShard::TScanCounters& scanCounters,
    const IScannerConstructor& scannerConstructor, const TReadDescription& read) {
    const TInstant startInstant = TAppData::TimeProvider->Now();
    auto newRange = scannerConstructor.BuildReadMetadata(self, read);
    if (newRange.IsFail()) {
        return TConclusionStatus::Fail(newRange.GetErrorMessage());
    }
    scanCounters.OnReadMetadata(TAppData::TimeProvider->Now() - startInstant);
    return TReadMetadataBase::TConstPtr(TValidator::CheckNotNull(newRange.DetachResult()));
}

}   // namespace NKikimr::NOlap::NReader
