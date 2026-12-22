#include "schemeshard_info_types.h"

#include "schemeshard_generated_column_utils.h"
#include "schemeshard_impl.h"
#include "schemeshard_path.h"
#include "schemeshard_import_helpers.h"  // for ValidateImportDstPath

#include <ydb/core/backup/regexp/regexp.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/tablet_flat/base/bloom_filter_defaults.h>
#include <ydb/core/base/channel_profiles.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/base/tx_processing.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/engine/mkql_proto.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/generated_column.pb.h>
#include <ydb/core/protos/table_metrics_settings.pb.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/util/pb.h>
#include <ydb/core/ydb_convert/table_description.h>

#include <yql/essentials/minikql/mkql_type_ops.h>

#include <util/generic/algorithm.h>
#include <util/generic/is_in.h>

namespace {

using namespace NKikimr::NSchemeShard;
using TDiskSpaceQuotas = TSubDomainInfo::TDiskSpaceQuotas;
using TQuotasPair = TDiskSpaceQuotas::TQuotasPair;
using TSmallBlobsQuotas = TSubDomainInfo::TSmallBlobsQuotas;

EQuotaUsageStatus CheckStoragePoolsQuotas(const THashMap<TString, ui64>& storagePoolsUsage,
                                         const THashMap<TString, TQuotasPair>& storagePoolsQuotas
) {
    bool softQuotaExceeded = false;
    for (const auto& [poolKind, totalSize] : storagePoolsUsage) {
        if (const auto* quota = storagePoolsQuotas.FindPtr(poolKind)) {
            // If a quota is equal to zero, then it sets no limit on the disk space usage.
            if (quota->HardQuota && totalSize > quota->HardQuota) {
                return EQuotaUsageStatus::AboveHardQuota;
            }
            if (quota->SoftQuota && totalSize >= quota->SoftQuota) {
                softQuotaExceeded = true;
            }
        }
    }
    return softQuotaExceeded
            ? EQuotaUsageStatus::InBetween
            : EQuotaUsageStatus::BelowSoftQuota;
}

EQuotaUsageStatus CalcDiskSpaceQuotaStatus(const TSubDomainInfo::TDiskSpaceQuotaView& view) {
    if (!view) {
        return EQuotaUsageStatus::BelowSoftQuota;
    }

    if (view.Mode == TSubDomainInfo::TDiskSpaceQuotaView::EMode::Overall) {
        // If a quota is equal to zero, then it sets no limit on the disk space usage.
        if (view.OverallQuotas.HardQuota && view.OverallUsage > view.OverallQuotas.HardQuota) {
            return EQuotaUsageStatus::AboveHardQuota;
        }
        if (!view.OverallQuotas.SoftQuota || view.OverallUsage < view.OverallQuotas.SoftQuota) {
            return EQuotaUsageStatus::BelowSoftQuota;
        }
        return EQuotaUsageStatus::InBetween;
    }

    return CheckStoragePoolsQuotas(view.StoragePoolsUsage, view.StoragePoolsQuotas);
}

/*
This is a workaround!
It makes sense only in the specific case where:
    - there are no multiple storage pools of the same kind
    - all storage pool kinds belong to the set {ssd*, hdd*, rot*, nvme*}
*/
EUserFacingStorageType GetUserFacingStorageType(const TString& poolKind) {
    if (poolKind.StartsWith("ssd") || poolKind.StartsWith("nvme")) {
        return EUserFacingStorageType::Ssd;
    }
    if (poolKind.StartsWith("hdd") || poolKind.StartsWith("rot")) {
        return EUserFacingStorageType::Hdd;
    }
    return EUserFacingStorageType::Ignored;
}

}

namespace NKikimr {
namespace NSchemeShard {

void FillTableStats(NKikimrTableStats::TTableStats* stats, const TPartitionStats& tableStats) {
    stats->SetRowCount(tableStats.RowCount);
    stats->SetDataSize(tableStats.DataSize);
    stats->SetIndexSize(tableStats.IndexSize);
    stats->SetByKeyFilterSize(tableStats.ByKeyFilterSize);
    stats->SetLastAccessTime(tableStats.LastAccessTime.MilliSeconds());
    stats->SetLastUpdateTime(tableStats.LastUpdateTime.MilliSeconds());
    stats->SetImmediateTxCompleted(tableStats.ImmediateTxCompleted);
    stats->SetPlannedTxCompleted(tableStats.PlannedTxCompleted);
    stats->SetTxRejectedByOverload(tableStats.TxRejectedByOverload);
    stats->SetTxRejectedBySpace(tableStats.TxRejectedBySpace);
    stats->SetTxCompleteLagMsec(tableStats.TxCompleteLag.MilliSeconds());
    stats->SetInFlightTxCount(tableStats.InFlightTxCount);

    stats->SetRowUpdates(tableStats.RowUpdates);
    stats->SetRowDeletes(tableStats.RowDeletes);
    stats->SetRowReads(tableStats.RowReads);
    stats->SetRangeReads(tableStats.RangeReads);
    stats->SetRangeReadRows(tableStats.RangeReadRows);

    stats->SetLocksAcquired(tableStats.LocksAcquired);
    stats->SetLocksWholeShard(tableStats.LocksWholeShard);
    stats->SetLocksBroken(tableStats.LocksBroken);

    stats->SetPartCount(tableStats.PartCount);
    stats->SetHasSchemaChanges(tableStats.HasSchemaChanges);

    auto* storagePoolsStats = stats->MutableStoragePools()->MutablePoolsUsage();
    for (const auto& [poolKind, stats] : tableStats.StoragePoolsStats) {
        auto* storagePoolStats = storagePoolsStats->Add();
        storagePoolStats->SetPoolKind(poolKind);
        storagePoolStats->SetDataSize(stats.DataSize);
        storagePoolStats->SetIndexSize(stats.IndexSize);
    }
}

void FillTableMetrics(NKikimrTabletBase::TMetrics* metrics, const TPartitionStats& tableStats) {
    metrics->SetCPU(tableStats.GetCurrentRawCpuUsage());
    metrics->SetMemory(tableStats.Memory);
    metrics->SetNetwork(tableStats.Network);
    metrics->SetStorage(tableStats.Storage);
    metrics->SetReadThroughput(tableStats.ReadThroughput);
    metrics->SetWriteThroughput(tableStats.WriteThroughput);
    metrics->SetReadIops(tableStats.ReadIops);
    metrics->SetWriteIops(tableStats.WriteIops);
}

void TSubDomainInfo::ApplyAuditSettings(const TSubDomainInfo::TMaybeAuditSettings& diff) {
    if (diff.Defined()) {
        const auto& input = diff.GetRef();
        if (AuditSettings.Defined()) {
            NKikimrSubDomains::TAuditSettings next = AuditSettings.GetRef();
            if (input.HasEnableDmlAudit()) {
                next.SetEnableDmlAudit(input.GetEnableDmlAudit());
            }
            if (input.ExpectedSubjectsSize() > 0) {
                next.ClearExpectedSubjects();
                // instead of CopyFrom, manually copy all but empty elements
                for (const auto& i : input.GetExpectedSubjects()) {
                    if (!i.empty()) {
                        next.AddExpectedSubjects(i);
                    }
                }
            }
            AuditSettings = next;
        } else {
            AuditSettings = input;
        }
    }
}

void TSubDomainInfo::UpdateCounters(IQuotaCounters* counters) {
    counters->SetPathCount(GetPathsInside() - GetBackupPaths() - GetSystemPaths());

    const auto shardsTotal = GetShardsInside();
    const auto backupShards = GetBackupShards();
    Y_ABORT_UNLESS(shardsTotal >= backupShards);
    counters->SetShardCount(shardsTotal - backupShards);
}

TDiskSpaceQuotas TSubDomainInfo::GetDiskSpaceQuotas() const {
    if (!DatabaseQuotas) {
        return {};
    }

    ui64 hardQuota = DatabaseQuotas->data_size_hard_quota();
    ui64 softQuota = DatabaseQuotas->data_size_soft_quota();

    if (!softQuota) {
        softQuota = hardQuota;
    } else if (!hardQuota) {
        hardQuota = softQuota;
    }

    THashMap<TString, TQuotasPair> storagePoolsQuotas;
    for (const auto& storageQuota : DatabaseQuotas->storage_quotas()) {
        ui64 unitHardQuota = storageQuota.data_size_hard_quota();
        ui64 unitSoftQuota = storageQuota.data_size_soft_quota();

        if (!unitSoftQuota) {
            unitSoftQuota = unitHardQuota;
        } else if (!unitHardQuota) {
            unitHardQuota = unitSoftQuota;
        }

        storagePoolsQuotas.emplace(storageQuota.unit_kind(), TQuotasPair{
                .HardQuota = unitHardQuota,
                .SoftQuota = unitSoftQuota
            }
        );
    }

    return TDiskSpaceQuotas{hardQuota, softQuota, std::move(storagePoolsQuotas)};
}

TSubDomainInfo::TDiskSpaceQuotaView TSubDomainInfo::GetDiskSpaceQuotaView() const {
    auto quotas = GetDiskSpaceQuotas();

    TDiskSpaceQuotaView view;
    // If the feature flag is turned off, then the storage pool quotas are ignored, otherwise the overall quota is ignored:
    // the ignored quotas are not accounted for when we make a decision to change the state of the subdomain.
    view.Mode = AppData()->FeatureFlags.GetEnableSeparateDiskSpaceQuotas()
        ? TDiskSpaceQuotaView::EMode::StoragePoolKinds
        : TDiskSpaceQuotaView::EMode::Overall;
    view.OverallQuotas = {.HardQuota = quotas.HardQuota, .SoftQuota = quotas.SoftQuota};
    view.OverallUsage = TotalDiskSpaceUsage();
    view.StoragePoolsQuotas = std::move(quotas.StoragePoolsQuotas);
    if (view.Mode == TDiskSpaceQuotaView::EMode::StoragePoolKinds) {
        // the overall mode compares only the total usage
        for (const auto& [poolKind, usage] : DiskSpaceUsage.StoragePoolsUsage) {
            view.StoragePoolsUsage.emplace(poolKind, usage.DataSize + usage.IndexSize);
        }
    }
    return view;
}

void TSubDomainInfo::RecomputeSmallBlobsStorageUnits() {
    SmallBlobsStorageUnits = 0;
    if (!DatabaseQuotas) {
        return;
    }

    // Columnshards report only the total small-blobs usage, not a per-pool split, so we
    // collapse the quota into a single budget to compare that total against
    ui64 diskHardQuotaBytes = 0;
    if (!AppData()->FeatureFlags.GetEnableSeparateDiskSpaceQuotas()) {
        diskHardQuotaBytes = DatabaseQuotas->data_size_hard_quota();
    } else {
        for (const auto& storageQuota : DatabaseQuotas->storage_quotas()) {
            diskHardQuotaBytes += storageQuota.data_size_hard_quota();
        }
    }

    constexpr ui64 TenTiB = 10ull << 40;
    SmallBlobsStorageUnits = static_cast<double>(diskHardQuotaBytes) / TenTiB;
}

TSmallBlobsQuotas TSubDomainInfo::GetSmallBlobsQuotas() const {
    if (!DatabaseQuotas || SmallBlobsStorageUnits <= 0.0) {
        return {};
    }

    const auto& config = AppData()->SmallBlobsQuotaConfig;

    const double softRatio = std::clamp(config.GetSoftRatio(), 0.0, 0.999);

    TSmallBlobsQuotas quotas;
    quotas.VolumeHardQuota = static_cast<ui64>(SmallBlobsStorageUnits * config.GetVolumeBytesPer10TiB());
    quotas.CountHardQuota = static_cast<ui64>(SmallBlobsStorageUnits * config.GetCountPer10TiB());
    quotas.VolumeSoftQuota = static_cast<ui64>(quotas.VolumeHardQuota * softRatio);
    quotas.CountSoftQuota = static_cast<ui64>(quotas.CountHardQuota * softRatio);
    return quotas;
}

bool TSubDomainInfo::ApplyQuotaExceededStatus(EQuotaUsageStatus status, bool& exceeded, ESimpleCounters counter, IQuotaCounters* counters) {
    if (status == EQuotaUsageStatus::AboveHardQuota && !exceeded) {
        counters->ChangeSimpleCounter(counter, +1);
        exceeded = true;
        ++DomainStateVersion;
        return true;
    }
    if (status == EQuotaUsageStatus::BelowSoftQuota && exceeded) {
        counters->ChangeSimpleCounter(counter, -1);
        exceeded = false;
        ++DomainStateVersion;
        return true;
    }
    return false;
}

bool TSubDomainInfo::CheckDiskSpaceQuotas(IQuotaCounters* counters) {
    // called on every table and topic statistics update: without quotas there is nothing to compare
    const auto status = DatabaseQuotas
        ? CalcDiskSpaceQuotaStatus(GetDiskSpaceQuotaView())
        : EQuotaUsageStatus::BelowSoftQuota;
    return ApplyQuotaExceededStatus(status, DiskQuotaExceeded, COUNTER_DISK_SPACE_QUOTA_EXCEEDED, counters);
}

void TSubDomainInfo::FillDiskSpaceQuotaUsage(NKikimrSubDomains::TDiskSpaceQuotaUsage& out) const {
    const auto view = GetDiskSpaceQuotaView();

    if (view.Mode == TDiskSpaceQuotaView::EMode::Overall) {
        out.SetMode(NKikimrSubDomains::TDiskSpaceQuotaUsage::MODE_OVERALL);
        auto* entry = out.AddEntries();
        entry->SetPoolKind("");
        entry->SetUsage(view.OverallUsage);
        entry->SetSoftQuota(view.OverallQuotas.SoftQuota);
        entry->SetHardQuota(view.OverallQuotas.HardQuota);
        return;
    }

    out.SetMode(NKikimrSubDomains::TDiskSpaceQuotaUsage::MODE_STORAGE_POOL_KINDS);
    struct TPoolKindEntry {
        ui64 Usage = 0;
        TQuotasPair Quotas{.HardQuota = 0, .SoftQuota = 0};
    };
    // sorted by pool kind to keep the output stable
    TMap<TString, TPoolKindEntry> entries;
    for (const auto& [poolKind, usage] : view.StoragePoolsUsage) {
        entries[poolKind].Usage = usage;
    }
    for (const auto& [poolKind, quotas] : view.StoragePoolsQuotas) {
        entries[poolKind].Quotas = quotas;
    }
    for (const auto& [poolKind, e] : entries) {
        // zeros are set explicitly, so that clients can tell them from missing values
        auto* entry = out.AddEntries();
        entry->SetPoolKind(poolKind);
        entry->SetUsage(e.Usage);
        entry->SetSoftQuota(e.Quotas.SoftQuota);
        entry->SetHardQuota(e.Quotas.HardQuota);
    }
}

bool TSubDomainInfo::CheckSmallBlobsQuotas(IQuotaCounters* counters) {
    const auto metricStatus = [](ui64 usage, ui64 hardQuota, ui64 softQuota) -> EQuotaUsageStatus {
        if (hardQuota && usage > hardQuota) {
            return EQuotaUsageStatus::AboveHardQuota;
        }
        if (!softQuota || usage < softQuota) {
            return EQuotaUsageStatus::BelowSoftQuota;
        }
        return EQuotaUsageStatus::InBetween;
    };

    const auto quotas = GetSmallBlobsQuotas();

    const EQuotaUsageStatus volumeStatus = metricStatus(SmallBlobsUsage.VolumeBytes, quotas.VolumeHardQuota, quotas.VolumeSoftQuota);
    const EQuotaUsageStatus countStatus = metricStatus(SmallBlobsUsage.Count, quotas.CountHardQuota, quotas.CountSoftQuota);

    EQuotaUsageStatus combinedStatus;
    if (volumeStatus == EQuotaUsageStatus::AboveHardQuota || countStatus == EQuotaUsageStatus::AboveHardQuota) {
        combinedStatus = EQuotaUsageStatus::AboveHardQuota;
    } else if (volumeStatus == EQuotaUsageStatus::BelowSoftQuota && countStatus == EQuotaUsageStatus::BelowSoftQuota) {
        combinedStatus = EQuotaUsageStatus::BelowSoftQuota;
    } else {
        combinedStatus = EQuotaUsageStatus::InBetween;
    }

    return ApplyQuotaExceededStatus(combinedStatus, SmallBlobsQuotaExceeded, COUNTER_SMALL_BLOBS_QUOTA_EXCEEDED, counters);
}

bool TSubDomainInfo::ApplyStorageSpaceState(bool exhausted, bool separateStorageSpaceErrors, IQuotaCounters* counters) {
    if (StorageSpaceExhausted != exhausted) {
        counters->ChangeSimpleCounter(COUNTER_STORAGE_SPACE_EXHAUSTED, exhausted ? +1 : -1);
    } else if (!exhausted || SeparateStorageSpaceErrors == separateStorageSpaceErrors) {
        return false;
    }
    SetStorageSpaceState(exhausted, separateStorageSpaceErrors);
    ++DomainStateVersion;
    return true;
}

bool TSubDomainInfo::CheckQuotas(IQuotaCounters* counters) {
    const ui64 versionBefore = DomainStateVersion;
    const bool diskQuotaChanged = CheckDiskSpaceQuotas(counters);
    const bool smallBlobsQuotaChanged = CheckSmallBlobsQuotas(counters);
    if (DomainStateVersion > versionBefore + 1) {
        DomainStateVersion = versionBefore + 1;
    }
    return diskQuotaChanged || smallBlobsQuotaChanged;
}

void TSubDomainInfo::CountSmallBlobsQuotas(IQuotaCounters* counters, const TSmallBlobsQuotas& prev, const TSmallBlobsQuotas& next) {
    if (const i64 delta = static_cast<i64>(next.VolumeHardQuota) - static_cast<i64>(prev.VolumeHardQuota); delta != 0) {
        counters->ChangeSmallBlobsVolumeHardQuotaBytes(delta);
    }
    if (const i64 delta = static_cast<i64>(next.VolumeSoftQuota) - static_cast<i64>(prev.VolumeSoftQuota); delta != 0) {
        counters->ChangeSmallBlobsVolumeSoftQuotaBytes(delta);
    }
    if (const i64 delta = static_cast<i64>(next.CountHardQuota) - static_cast<i64>(prev.CountHardQuota); delta != 0) {
        counters->ChangeSmallBlobsCountHardQuota(delta);
    }
    if (const i64 delta = static_cast<i64>(next.CountSoftQuota) - static_cast<i64>(prev.CountSoftQuota); delta != 0) {
        counters->ChangeSmallBlobsCountSoftQuota(delta);
    }
}

void TSubDomainInfo::CountDiskSpaceQuotas(IQuotaCounters* counters, const TDiskSpaceQuotas& quotas) {
    if (quotas.HardQuota != 0) {
        counters->ChangeDiskSpaceHardQuotaBytes(quotas.HardQuota);
    }
    if (quotas.SoftQuota != 0) {
        counters->ChangeDiskSpaceSoftQuotaBytes(quotas.SoftQuota);
    }
    for (const auto& [poolKind, poolQuotas] : quotas.StoragePoolsQuotas) {
        if (poolQuotas.SoftQuota != 0) {
            counters->AddDiskSpaceSoftQuotaBytes(GetUserFacingStorageType(poolKind), poolQuotas.SoftQuota);
        }
    }
}

void TSubDomainInfo::CountDiskSpaceQuotas(IQuotaCounters* counters, const TDiskSpaceQuotas& prev, const TDiskSpaceQuotas& next) {
    i64 hardDelta = next.HardQuota - prev.HardQuota;
    if (hardDelta != 0) {
        counters->ChangeDiskSpaceHardQuotaBytes(hardDelta);
    }
    i64 softDelta = next.SoftQuota - prev.SoftQuota;
    if (softDelta != 0) {
        counters->ChangeDiskSpaceSoftQuotaBytes(softDelta);
    }
    for (const auto& [poolKind, newPoolQuotas] : next.StoragePoolsQuotas) {
        const auto* oldPoolQuotas = prev.StoragePoolsQuotas.FindPtr(poolKind);
        ui64 addend = newPoolQuotas.SoftQuota - (oldPoolQuotas ? oldPoolQuotas->SoftQuota : 0u);
        if (addend != 0u) {
            counters->AddDiskSpaceSoftQuotaBytes(GetUserFacingStorageType(poolKind), addend);
        }
    }
    for (const auto& [poolKind, oldPoolQuotas] : prev.StoragePoolsQuotas) {
        if (const auto* newPoolQuotas = next.StoragePoolsQuotas.FindPtr(poolKind);
            !newPoolQuotas
        ) {
            ui64 addend = -oldPoolQuotas.SoftQuota;
            if (addend != 0u) {
                counters->AddDiskSpaceSoftQuotaBytes(GetUserFacingStorageType(poolKind), addend);
            }
        }
    }
}

void TSubDomainInfo::AggrSmallBlobsUsage(IQuotaCounters* counters, i64 bytesDelta, i64 countDelta) {
    if (bytesDelta != 0) {
        SmallBlobsUsage.VolumeBytes = std::max<i64>(0, static_cast<i64>(SmallBlobsUsage.VolumeBytes) + bytesDelta);
        counters->ChangeSmallBlobsVolumeBytes(bytesDelta);
    }
    if (countDelta != 0) {
        SmallBlobsUsage.Count = std::max<i64>(0, static_cast<i64>(SmallBlobsUsage.Count) + countDelta);
        counters->ChangeSmallBlobsCount(countDelta);
    }
}

void TSubDomainInfo::AggrDiskSpaceUsage(IQuotaCounters* counters, const TPartitionStats& newAggr, const TPartitionStats& oldAggr) {
    DiskSpaceUsage.Tables.DataSize += (newAggr.DataSize - oldAggr.DataSize);
    counters->ChangeDiskSpaceTablesDataBytes(newAggr.DataSize - oldAggr.DataSize);

    DiskSpaceUsage.Tables.IndexSize += (newAggr.IndexSize - oldAggr.IndexSize);
    counters->ChangeDiskSpaceTablesIndexBytes(newAggr.IndexSize - oldAggr.IndexSize);

    i64 oldTotalBytes = DiskSpaceUsage.Tables.TotalSize;
    DiskSpaceUsage.Tables.TotalSize = DiskSpaceUsage.Tables.DataSize + DiskSpaceUsage.Tables.IndexSize;
    i64 newTotalBytes = DiskSpaceUsage.Tables.TotalSize;
    counters->ChangeDiskSpaceTablesTotalBytes(newTotalBytes - oldTotalBytes);

    for (const auto& [poolKind, newStoragePoolStats] : newAggr.StoragePoolsStats) {
        const auto* oldStats = oldAggr.StoragePoolsStats.FindPtr(poolKind);
        const ui64 dataSizeIncrement = newStoragePoolStats.DataSize - (oldStats ? oldStats->DataSize : 0u);
        const ui64 indexSizeIncrement = newStoragePoolStats.IndexSize - (oldStats ? oldStats->IndexSize : 0u);
        auto& [dataSize, indexSize] = DiskSpaceUsage.StoragePoolsUsage[poolKind];
        dataSize += dataSizeIncrement;
        indexSize += indexSizeIncrement;
        counters->AddDiskSpaceTables(GetUserFacingStorageType(poolKind), dataSizeIncrement, indexSizeIncrement);
    }
    for (const auto& [poolKind, oldStoragePoolStats] : oldAggr.StoragePoolsStats) {
        if (const auto* newStats = newAggr.StoragePoolsStats.FindPtr(poolKind); !newStats) {
            const ui64 dataSizeDecrement = oldStoragePoolStats.DataSize;
            const ui64 indexSizeDecrement = oldStoragePoolStats.IndexSize;
            auto& [dataSize, indexSize] = DiskSpaceUsage.StoragePoolsUsage[poolKind];
            dataSize -= dataSizeDecrement;
            indexSize -= indexSizeDecrement;
            counters->AddDiskSpaceTables(GetUserFacingStorageType(poolKind), -dataSizeDecrement, -indexSizeDecrement);
        }
    }
}

void TSubDomainInfo::AggrDiskSpaceUsage(IQuotaCounters* counters, const TDiskSpaceUsageDelta& diskSpaceUsageDelta) {
    // just (in)sanity check, diskSpaceUsageDelta should have at least 1 element
    if (diskSpaceUsageDelta.empty()) {
        return;
    }
    // see filling of diskSpaceUsageDelta in UpdateShardStats()
    // total space usage, index 0
    {
        const auto& [poolKind, delta] = diskSpaceUsageDelta[0];

        DiskSpaceUsage.Tables.DataSize += delta.DataSize;
        counters->ChangeDiskSpaceTablesDataBytes(delta.DataSize);

        DiskSpaceUsage.Tables.IndexSize += delta.IndexSize;
        counters->ChangeDiskSpaceTablesIndexBytes(delta.IndexSize);

        i64 oldTotalBytes = DiskSpaceUsage.Tables.TotalSize;
        DiskSpaceUsage.Tables.TotalSize = DiskSpaceUsage.Tables.DataSize + DiskSpaceUsage.Tables.IndexSize;
        i64 newTotalBytes = DiskSpaceUsage.Tables.TotalSize;
        counters->ChangeDiskSpaceTablesTotalBytes(newTotalBytes - oldTotalBytes);
    }
    // space usage by storage pool kinds, from index 1 onwards
    for (size_t i = 1; i < diskSpaceUsageDelta.size(); ++i) {
        const auto& [poolKind, delta] = diskSpaceUsageDelta[i];
        auto& r = DiskSpaceUsage.StoragePoolsUsage[poolKind];
        r.DataSize += delta.DataSize;
        r.IndexSize += delta.IndexSize;
        counters->AddDiskSpaceTables(GetUserFacingStorageType(poolKind), delta.DataSize, delta.IndexSize);
    }
}

void TSubDomainInfo::AggrDiskSpaceUsage(const TTopicStats& newAggr, const TTopicStats& oldAggr) {
    auto& topics = DiskSpaceUsage.Topics;
    topics.DataSize += (newAggr.DataSize - oldAggr.DataSize);
    topics.UsedReserveSize += (newAggr.UsedReserveSize - oldAggr.UsedReserveSize);
}

// TODO(flown4qqqq):: rework this into a fast way.
ui32 TTableInfo::GetColumnIdByNameSlow(const TString& columnName) const {
    for (const auto& [id, col] : Columns) {
        if (!col.IsDropped() && col.Name == columnName) {
            return id;
        }
    }

    return InvalidColumnId;
}

namespace {

bool ValidateGeneratedColumnNullabilityChange(const TTableInfo& source, const TTableInfo::TColumn& sourceColumn, TString& errStr)
{
    const auto& colName = sourceColumn.Name;
    if (sourceColumn.IsGenerated()) {
        errStr = Sprintf("Can't change nullability of generated column '%s'", colName.c_str());
        return false;
    }

    for (const auto& [_, srcCol] : source.Columns) {
        NKikimrSchemeOp::TDefaultExpressionColumnDescription generatedDesc;
        if (srcCol.IsDropped() || !srcCol.TryGetDefaultExpression(generatedDesc) || generatedDesc.GetWritable()) {
            continue;
        }

        if (IsIn(generatedDesc.GetDependencyColumnNames(), colName)) {
            errStr = Sprintf("Can't change nullability of column '%s': it is used by generated column '%s'",
                colName.c_str(), srcCol.Name.data());
            return false;
        }
    }

    return true;
}

bool ValidateNewColumnExpression(const NKikimrSchemeOp::TColumnDescription& col,
    const TTableInfo::TCreateAlterDataFeatureFlags& featureFlags, bool isAlter, bool hasNonDefaultFamily, TString& errStr)
{
    const auto& colName = col.GetName();
    const auto& defaultExpression = col.GetDefaultFromExpression();
    const bool stored = defaultExpression.GetStored();
    if (defaultExpression.GetWritable()) {
        if (isAlter) {
            errStr = "Adding a column with a DEFAULT expression is not supported";
            return false;
        }
        if (!featureFlags.EnableDefaultFromExpression) {
            errStr = Sprintf("DEFAULT expressions are disabled. Column: %s", colName.c_str());
            return false;
        }
    } else if (stored && !featureFlags.EnableGeneratedStored) {
        errStr = Sprintf("STORED GENERATED columns are disabled. Column: %s", colName.c_str());
        return false;
    } else if (!stored && !featureFlags.EnableGeneratedVirtual) {
        errStr = Sprintf("VIRTUAL GENERATED columns are disabled. Column: %s", colName.c_str());
        return false;
    }

    if (isAlter && stored) {
        errStr = "Adding STORED GENERATED columns is not supported";
        return false;
    }

    if (isAlter && !stored && !featureFlags.EnableAddColumnGeneratedVirtual) {
        errStr = "Adding VIRTUAL GENERATED columns is disabled (EnableAddColumnGeneratedVirtual)";
        return false;
    }

    if (!defaultExpression.GetWritable() && !stored && colName == NTableIndex::NFulltext::RowIdColumn) {
        errStr = Sprintf("Column '%s' cannot be VIRTUAL GENERATED", colName.c_str());
        return false;
    }

    if (!stored && hasNonDefaultFamily) {
        errStr = Sprintf("Cannot set column family for virtual generated column '%s'", colName.c_str());
        return false;
    }
    return true;
}

bool ValidateColumnExpressionType(const TString& columnName, bool pgType, TString& error) {
    if (pgType) {
        error = Sprintf("PostgreSQL types are not supported for columns with DEFAULT or GENERATED expressions: %s", columnName.c_str());
        return false;
    }
    return true;
}

bool ValidateColumnTypeFeatures(const NKikimrSchemeOp::TColumnDescription& column, TStringBuf typeName,
    const NScheme::TTypeInfo& typeInfo, const TTableInfo::TCreateAlterDataFeatureFlags& featureFlags, TString& error)
{
    const auto& columnName = column.GetName();
    switch (typeInfo.GetTypeId()) {
    case NScheme::NTypeIds::Date32:
    case NScheme::NTypeIds::Datetime64:
    case NScheme::NTypeIds::Timestamp64:
    case NScheme::NTypeIds::Interval64:
        if (!featureFlags.EnableTableDatetime64) {
            error = Sprintf("Type '%s' specified for column '%s', but support for new date/time 64 types is disabled (EnableTableDatetime64 feature flag is off)", column.GetType().data(), columnName.data());
            return false;
        }
        break;
    case NScheme::NTypeIds::Decimal: {
        const auto decimalType = NScheme::TDecimalType::ParseTypeName(typeName);
        if (!featureFlags.EnableParameterizedDecimal && decimalType != NScheme::TDecimalType::Default()) {
            error = Sprintf("Type '%s' specified for column '%s', but support for parametrized decimal is disabled (EnableParameterizedDecimal feature flag is off)", column.GetType().data(), columnName.data());
            return false;
        }
        break;
    }
    case NScheme::NTypeIds::Pg:
        if (featureFlags.DisablePgCompatibility) {
            error = Sprintf("PostgreSQL compatibility is disabled for column '%s'", columnName.c_str());
            return false;
        }
        if (!featureFlags.EnableTablePgTypes) {
            error = Sprintf("Type '%s' specified for column '%s', but support for pg types is disabled (EnableTablePgTypes feature flag is off)", column.GetType().data(), columnName.data());
            return false;
        }
        break;
    default:
        break;
    }
    return true;
}

bool ValidateGeneratedPrimaryKeyColumn(const TString& columnName, bool generated, TString& error) {
    if (generated) {
        error = Sprintf("Generated column '%s' cannot be part of the primary key", columnName.c_str());
        return false;
    }
    return true;
}

bool ValidateGeneratedColumnDependencies(
    const TTableInfo* source,
    const NKikimrSchemeOp::TTableDescription& op,
    const TMap<ui32, TTableInfo::TColumn>& alteredColumns,
    const THashMap<TString, ui32>& colName2Id,
    TString& errStr)
{
    const auto& referenceColumns = source ? source->Columns : alteredColumns;

    // KQP infers dependencies from SQL. Other producers must supply names matching ExprText.
    for (const auto& column : op.GetColumns()) {
        if (!column.HasDefaultFromExpression() || column.GetDefaultFromExpression().GetWritable()) {
            continue;
        }

        const auto& columnName = column.GetName();
        for (const auto& dependency : column.GetDefaultFromExpression().GetDependencyColumnNames()) {
            if (dependency == columnName) {
                errStr = TStringBuilder() << "Generated column " << columnName << " can not reference itself";
                return false;
            }

            const auto* dependencyId = colName2Id.FindPtr(dependency);
            const auto* dependencyColumn = dependencyId ? referenceColumns.FindPtr(*dependencyId) : nullptr;
            if (!dependencyColumn || dependencyColumn->IsDropped()) {
                errStr = TStringBuilder() << "Generated column " << columnName << " references an unknown column: " << dependency
                    << (source ? ". Dependencies must already exist in the table" : "");
                return false;
            }
            if (dependencyColumn->IsGenerated()) {
                errStr = TStringBuilder() << "Generated column " << columnName << " references another generated column: " << dependency;
                return false;
            }
            if (source && (alteredColumns.contains(*dependencyId) || dependencyColumn->IsBuildInProgress || dependencyColumn->SetNotNullInProgress)) {
                errStr = TStringBuilder() << "Cannot add generated column '" << columnName
                    << "': dependency '" << dependency << "' has a pending change";
                return false;
            }
        }
    }
    return true;
}

} // namespace

bool CheckCreateTableColumnConstraints(const NKikimrSchemeOp::TTableDescription& table, TString& error) {
    const auto& flags = AppData()->FeatureFlags;
    const auto sequenceColumns = GetSequenceBackedColumns(table);
    const THashSet<TStringBuf> keyColumns(table.GetKeyColumnNames().begin(), table.GetKeyColumnNames().end());
    for (const auto& column : table.GetColumns()) {
        if (auto dependencyError = CheckStoredGeneratedSequenceDependency(column, sequenceColumns); dependencyError) {
            error = std::move(dependencyError);
            return false;
        }

        const auto& name = column.GetName();
        const bool isPrimaryKey = keyColumns.contains(name);
        if (column.GetType() == "Uuid" && isPrimaryKey && !flags.GetEnableUuidAsPrimaryKey()) {
            error = TStringBuilder() << "Uuid as primary key is forbiden by configuration: " << name;
            return false;
        }
        if (column.GetNotNull()) {
            if (isPrimaryKey && !flags.GetEnableNotNullColumns()) {
                error = TStringBuilder() << "It is not allowed to create not null pk: " << name;
                return false;
            }
            if (!isPrimaryKey && !flags.GetEnableNotNullDataColumns()) {
                error = TStringBuilder() << "It is not allowed to create not null data column: " << name;
                return false;
            }
        }
    }
    return true;
}

bool CheckReplicaImportColumnExpressions(const NKikimrSchemeOp::TTableDescription& table, TString& error) {
    if (!CheckCreateTableColumnConstraints(table, error)) {
        return false;
    }

    const auto* appData = AppData();
    const auto& flags = appData->FeatureFlags;
    const TTableInfo::TCreateAlterDataFeatureFlags expressionFlags = {
        .EnableTablePgTypes = flags.GetEnableTablePgTypes(),
        .DisablePgCompatibility = flags.GetDisablePgCompatibility(),
        .EnableTableDatetime64 = flags.GetEnableTableDatetime64(),
        .EnableParameterizedDecimal = flags.GetEnableParameterizedDecimal(),
        .EnableDetailedMetrics = false,
        .EnableGeneratedStored = flags.GetEnableGeneratedStored(),
        .EnableGeneratedVirtual = flags.GetEnableGeneratedVirtual(),
        .EnableDefaultFromExpression = flags.GetEnableDefaultFromExpression(),
    };
    const auto usesDefaultFamily = [&](const auto& column) {
        if (column.HasFamily()) {
            return column.GetFamily() == 0;
        }
        const auto& name = column.GetFamilyName();
        return !name || name == "default" || AnyOf(table.GetPartitionConfig().GetColumnFamilies(), [&](const auto& family) {
            return family.HasId() && family.GetId() == 0 && family.GetName() == name;
        });
    };

    for (const auto& column : table.GetColumns()) {
        const auto& name = column.GetName();
        const auto typeName = NMiniKQL::AdaptLegacyYqlType(column.GetType());
        NScheme::TTypeInfo typeInfo;
        if (!GetTypeInfo(appData->TypeRegistry->GetType(typeName), column.GetTypeInfo(), typeName, name, typeInfo, error)
            || !ValidateColumnTypeFeatures(column, typeName, typeInfo, expressionFlags, error))
        {
            return false;
        }
        if (!column.HasDefaultFromExpression()) {
            continue;
        }
        const auto& expression = column.GetDefaultFromExpression();
        if (!ValidateNewColumnExpression(column, expressionFlags, /*isAlter=*/false,
                !expression.GetStored() && !usesDefaultFamily(column), error)
            || !ValidateColumnExpressionType(name, typeInfo.GetTypeId() == NScheme::NTypeIds::Pg, error))
        {
            return false;
        }
        if (IsIn(table.GetKeyColumnNames(), name)
            && !ValidateGeneratedPrimaryKeyColumn(name, !expression.GetWritable(), error))
        {
            return false;
        }
        const auto& ttl = table.GetTTLSettings();
        if (ttl.HasEnabled() && ttl.GetEnabled().GetColumnName() == name
            && !ValidateTtlColumnExpression(name, !expression.GetStored(), error))
        {
            return false;
        }
    }
    return true;
}

TTableInfo::TAlterDataPtr TTableInfo::CreateAlterData(
    TPtr source,
    NKikimrSchemeOp::TTableDescription& op,
    const NScheme::TTypeRegistry& typeRegistry,
    const TSchemeLimits& limits,
    const TSubDomainInfo& subDomain,
    const TCreateAlterDataFeatureFlags& featureFlags,
    TString& errStr,
    const THashSet<TString>& localSequences,
    bool allowReplicationMode, bool tieringPolicySpecified)
{
    TAlterDataPtr alterData = new TTableInfo::TAlterTableInfo();
    alterData->TableDescriptionFull = NKikimrSchemeOp::TTableDescription();
    const TMap<ui32, TColumn> emptyColumns;
    const auto& sourceColumns = source ? source->Columns : emptyColumns;

    alterData->PartitionConfigFull().CopyFrom(op.GetPartitionConfig());

    const bool changesTieringPolicy = op.GetPartitionConfig().HasTieringPolicy()
        && (!source || !source->PartitionConfig().HasTieringPolicy()
            || !google::protobuf::util::MessageDifferencer::Equals(
                op.GetPartitionConfig().GetTieringPolicy(), source->PartitionConfig().GetTieringPolicy()));
    if ((tieringPolicySpecified || changesTieringPolicy) && !featureFlags.EnableDataTiering) {
        errStr = "Data tiering is not enabled";
        return nullptr;
    }

    TColumnFamiliesMerger columnFamilyMerger(alterData->PartitionConfigFull());

    if (source) {
        alterData->AlterVersion = source->AlterVersion + 1;
        alterData->NextColumnId = source->NextColumnId;
    }
    THashMap<TString, ui32> colName2Id;
    THashSet<ui32> keys;

    if (source) {
        for (const auto& col : source->Columns) {
            Y_ENSURE(col.first == col.second.Id);
            // There could be columns with same name. Only one of them can be active.
            if (col.second.IsDropped())
                continue;

            colName2Id[col.second.Name] = col.first;
            if (col.second.KeyOrder != Max<ui32>())
                keys.insert(col.first);
        }
    }

    bool allowSystemColumns = op.GetSystemColumnNamesAllowed();

    for (auto& col : *op.MutableColumns()) {
        TString colName = col.GetName();

        if (colName.size() > limits.MaxTableColumnNameLength) {
            errStr = TStringBuilder()
                << "Column name too long '" << colName << "'. "
                << "Limit: " << limits.MaxTableColumnNameLength;
            return nullptr;
        }

        if (!IsValidColumnName(colName, allowSystemColumns)) {
            errStr = Sprintf("Invalid name for %s column '%s'", allowSystemColumns ? "any" : "user", colName.data());
            return nullptr;
        }

        auto typeName = NMiniKQL::AdaptLegacyYqlType(col.GetType());

        NKikimrSchemeOp::TFamilyDescription* columnFamily = nullptr;
        if (col.HasFamily() && col.HasFamilyName()) {
            columnFamily = columnFamilyMerger.Get(col.GetFamily(), col.GetFamilyName(), errStr);
        } else if (col.HasFamily()) {
            columnFamily = columnFamilyMerger.Get(col.GetFamily(), errStr);
        } else if (col.HasFamilyName()) {
            columnFamily = columnFamilyMerger.Get(col.GetFamilyName(), errStr);
        }

        if ((col.HasFamily() || col.HasFamilyName()) && !columnFamily) {
            return nullptr;
        }
        if (columnFamily && columnFamily->GetIsNamedTier()) {
            errStr = TStringBuilder() << "Column '" << colName << "' cannot use a named tier family";
            return nullptr;
        }

        if (col.HasDefaultFromExpression() && col.GetDefaultFromExpression().GetExprTextVersion() != 1) {
            errStr = TStringBuilder() << "Unsupported expression text version "
                << col.GetDefaultFromExpression().GetExprTextVersion() << " for column '" << colName << "'";
            return nullptr;
        }

        if (col.HasDefaultFromExpression() && col.GetDefaultFromExpression().GetWritable()) {
            const auto& expression = col.GetDefaultFromExpression();
            if (!expression.GetStored()) {
                errStr = Sprintf("Writable expression column '%s' must be stored", colName.c_str());
                return nullptr;
            }
            if (!expression.GetDependencyColumnNames().empty()) {
                errStr = Sprintf("DEFAULT expression column '%s' cannot have dependencies", colName.c_str());
                return nullptr;
            }
            if (expression.GetExprText().find_first_not_of(" \t\r\n\f\v") == TString::npos) {
                errStr = Sprintf("DEFAULT expression column '%s' must have non-empty expression text", colName.c_str());
                return nullptr;
            }
        }

        bool isAlterColumn = (source && colName2Id.contains(colName));
        if (isAlterColumn) {
            if (keys.contains(colName2Id.at(colName)) && columnFamily) {
                errStr = TStringBuilder()
                    << "Cannot set family for key column ' " << colName << "' with id " << colName2Id.at(colName);
                return nullptr;
            }

            if (col.HasType()) {
                errStr = Sprintf("Cannot alter type for column '%s'", colName.data());
                return nullptr;
            }

            if (col.HasDefaultFromExpression()
                && !col.GetDefaultFromExpression().GetWritable())
            {
                errStr = Sprintf("Cannot add a generated (GENERATED ALWAYS AS) expression to the existing column '%s'", colName.data());
                return nullptr;
            }

            bool isChangeNotNullConstraint = col.HasNotNull();
            bool isChangeSetNotNullInProgress = col.HasSetNotNullInProgress();

            if (!isChangeNotNullConstraint
                && !isChangeSetNotNullInProgress
                && !columnFamily
                && !col.HasDefaultFromSequence()
                && !col.HasEmptyDefault()
                && !col.HasDefaultFromLiteral()
                && !col.HasDefaultFromExpression())
            {
                errStr = Sprintf("Nothing to alter for column '%s'", colName.data());
                return nullptr;
            }

            if (col.DefaultValue_case() != NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET) {
                switch (col.GetDefaultValueCase()) {
                    case NKikimrSchemeOp::TColumnDescription::kDefaultFromSequence: {
                        if (!localSequences.contains(col.GetDefaultFromSequence())) {
                            errStr = Sprintf("Column '%s' cannot use an unknown sequence '%s'", colName.c_str(), col.GetDefaultFromSequence().c_str());
                            return nullptr;
                        }
                        break;
                    }
                    case NKikimrSchemeOp::TColumnDescription::kEmptyDefault: {
                        break;
                    }
                    case NKikimrSchemeOp::TColumnDescription::kDefaultFromLiteral: {
                        break;
                    }
                    case NKikimrSchemeOp::TColumnDescription::kDefaultFromExpression: {
                        if (!featureFlags.EnableDefaultFromExpression) {
                            errStr = Sprintf("DEFAULT expressions are disabled. Column: %s", colName.c_str());
                            return nullptr;
                        }
                        break;
                    }
                    default: {
                        errStr = Sprintf("Cannot set default for column '%s'", colName.c_str());
                        return nullptr;
                    }
                }
            }

            ui32 colId = colName2Id[colName];
            const auto* originalColumn = source->Columns.FindPtr(colId);
            const TTableInfo::TColumn& sourceColumn = originalColumn ? *originalColumn : alterData->Columns.at(colId);

            if (featureFlags.DisablePgCompatibility && sourceColumn.PType.GetTypeId() == NScheme::NTypeIds::Pg
                    && (col.HasDefaultFromSequence() || col.HasDefaultFromLiteral() || col.HasDefaultFromExpression())) {
                errStr = Sprintf("PostgreSQL compatibility is disabled for column '%s'", colName.c_str());
                return nullptr;
            }

            if (sourceColumn.DefaultKind == ETableColumnDefaultKind::FromSequence) {
                if (isChangeSetNotNullInProgress || isChangeNotNullConstraint || columnFamily || col.HasDefaultFromExpression()) {
                    errStr = Sprintf("Cannot alter serial column '%s'", colName.c_str());
                    return nullptr;
                }
            }

            if (sourceColumn.IsGenerated()
                && col.DefaultValue_case() != NKikimrSchemeOp::TColumnDescription::DEFAULTVALUE_NOT_SET)
            {
                errStr = Sprintf("Cannot alter the DEFAULT of generated column '%s'", colName.c_str());
                return nullptr;
            }

            if (sourceColumn.DefaultKind == ETableColumnDefaultKind::FromExpression && columnFamily && columnFamily->GetId() != 0) {
                NKikimrSchemeOp::TDefaultExpressionColumnDescription generatedDesc;
                if (generatedDesc.ParseFromString(sourceColumn.DefaultValue) && !generatedDesc.GetStored()) {
                    errStr = Sprintf("Cannot set column family for virtual generated column '%s'", colName.c_str());
                    return nullptr;
                }
            }

            if ((isChangeNotNullConstraint || isChangeSetNotNullInProgress)
                && !ValidateGeneratedColumnNullabilityChange(*source, sourceColumn, errStr))
            {
                return nullptr;
            }

            if (col.HasDefaultFromSequence()) {
                switch (sourceColumn.PType.GetTypeId()) {
                    case NScheme::NTypeIds::Int8:
                    case NScheme::NTypeIds::Int16:
                    case NScheme::NTypeIds::Int32:
                    case NScheme::NTypeIds::Int64:
                    case NScheme::NTypeIds::Uint8:
                    case NScheme::NTypeIds::Uint16:
                    case NScheme::NTypeIds::Uint32:
                    case NScheme::NTypeIds::Uint64:
                    case NScheme::NTypeIds::Float:
                    case NScheme::NTypeIds::Double:
                    case NScheme::NTypeIds::String:
                    case NScheme::NTypeIds::Utf8:
                        break;
                    case NScheme::NTypeIds::Pg: {
                        switch (NPg::PgTypeIdFromTypeDesc(sourceColumn.PType.GetPgTypeDesc())) {
                            case INT2OID:
                            case INT4OID:
                            case INT8OID:
                            case FLOAT4OID:
                            case FLOAT8OID:
                                break;
                            default: {
                                TString columnType = NPg::PgTypeNameFromTypeDesc(sourceColumn.PType.GetPgTypeDesc());
                                TString sequenceType = NPg::PgTypeNameFromTypeDesc(NPg::TypeDescFromPgTypeId(INT8OID));
                                errStr = Sprintf(
                                    "Column '%s' is of type %s but default expression is of type %s", colName.c_str(), columnType.c_str(), sequenceType.c_str()
                                );
                                return nullptr;
                            }
                        }
                        break;
                    }
                    default: {
                        TString columnType = NScheme::TypeName(sourceColumn.PType.GetTypeId());
                        TString sequenceType = NScheme::TypeName(NScheme::NTypeIds::Int64);
                        errStr = Sprintf(
                            "Column '%s' is of type %s but default expression is of type %s", colName.c_str(), columnType.c_str(), sequenceType.c_str()
                        );
                        return nullptr;
                    }
                }
            }

            TTableInfo::TColumn& column = alterData->Columns.try_emplace(colId, sourceColumn).first->second;

            if (isChangeNotNullConstraint) {
                column.NotNull = col.GetNotNull();
            }

            if (isChangeSetNotNullInProgress) {
                column.SetNotNullInProgress = col.GetSetNotNullInProgress();
            }

            if (columnFamily) {
                column.Family = columnFamily->GetId();
            }
            switch (col.GetDefaultValueCase()) {
                case NKikimrSchemeOp::TColumnDescription::kDefaultFromSequence: {
                    column.DefaultKind = ETableColumnDefaultKind::FromSequence;
                    column.DefaultValue = col.GetDefaultFromSequence();
                    break;
                }
                case NKikimrSchemeOp::TColumnDescription::kEmptyDefault: {
                    column.DefaultKind = ETableColumnDefaultKind::None;
                    column.DefaultValue = "";
                    break;
                }
                case NKikimrSchemeOp::TColumnDescription::kDefaultFromLiteral: {
                    column.DefaultKind = ETableColumnDefaultKind::FromLiteral;
                    column.DefaultValue = col.GetDefaultFromLiteral().SerializeAsString();
                    break;
                }
                case NKikimrSchemeOp::TColumnDescription::kDefaultFromExpression: {
                    column.SetDefaultExpression(col.GetDefaultFromExpression());
                    break;
                }
                default: break;
            }
        } else {
            if (colName2Id.contains(colName)) {
                errStr = Sprintf("Column '%s' specified more than once", colName.data());
                return nullptr;
            }

            if (source && !col.HasType()) {
                errStr = Sprintf("Column '%s' cannot be altered (does not exist)", colName.c_str());
                return nullptr;
            }

            NScheme::TTypeInfo typeInfo;
            if (!GetTypeInfo(typeRegistry.GetType(typeName), col.GetTypeInfo(), typeName, colName, typeInfo, errStr)) {
                return nullptr;
            }

            if (!ValidateColumnTypeFeatures(col, typeName, typeInfo, featureFlags, errStr)) {
                return nullptr;
            }

            ui32 colId = col.HasId() ? col.GetId() : alterData->NextColumnId;
            if (alterData->Columns.contains(colId)) {
                errStr = Sprintf("Duplicate column id: %" PRIu32, colId);
                return nullptr;
            }

            if (col.HasDefaultFromSequence() && !localSequences.contains(col.GetDefaultFromSequence())) {
                errStr = Sprintf("Column '%s' cannot use an unknown sequence '%s'", colName.c_str(), col.GetDefaultFromSequence().c_str());
                return nullptr;
            }

            if (col.HasDefaultFromExpression()
                && !ValidateNewColumnExpression(col, featureFlags, bool(source), columnFamily && columnFamily->GetId() != 0, errStr))
            {
                return nullptr;
            }

            alterData->NextColumnId = Max(colId + 1, alterData->NextColumnId);

            colName2Id[colName] = colId;
            TTableInfo::TColumn& column = alterData->Columns[colId];
            column = TTableInfo::TColumn(colName, colId, typeInfo, typeInfo.GetPgTypeMod(typeName), col.GetNotNull());
            column.Family = columnFamily ? columnFamily->GetId() : 0;
            column.IsBuildInProgress = col.GetIsBuildInProgress();
            column.SetNotNullInProgress = col.GetSetNotNullInProgress();
            if (source)
                column.CreateVersion = alterData->AlterVersion;
            if (col.HasDefaultFromSequence()) {
                column.DefaultKind = ETableColumnDefaultKind::FromSequence;
                column.DefaultValue = col.GetDefaultFromSequence();
            } else if (col.HasDefaultFromLiteral()) {
                column.DefaultKind = ETableColumnDefaultKind::FromLiteral;
                column.DefaultValue = col.GetDefaultFromLiteral().SerializeAsString();
            } else if (col.HasDefaultFromExpression()) {
                column.SetDefaultExpression(col.GetDefaultFromExpression());
            }
        }

        if (col.HasDefaultFromExpression()) {
            const auto& column = alterData->Columns.at(colName2Id.at(colName));
            if (!ValidateColumnExpressionType(colName, column.PType.GetTypeId() == NScheme::NTypeIds::Pg, errStr)) {
                return nullptr;
            }
        }
    }

    for (const auto& c : alterData->Columns) {
        if (c.second.Family != 0 && keys.contains(c.second.Id)) {
            errStr = Sprintf("Key column '%s' must belong to the default family", c.second.Name.data());
            return nullptr;
        }
    }

    THashSet<TString> droppedColumns;
    if (source) {
        for (const auto& col : op.GetDropColumns()) {
            TString colName = col.GetName();
            auto it = colName2Id.find(colName);
            if (it == colName2Id.end()) {
                errStr = Sprintf("Can't drop unknown column: '%s'", colName.data());
                return nullptr;
            }

            ui32 colId = it->second;

            auto colIt = source->Columns.find(colId);
            if (colIt == source->Columns.end()) {
                errStr = Sprintf("Add + drop same column: '%s'", colName.data());
                return nullptr;
            }
            if (keys.find(colId) != keys.end()) {
                errStr = Sprintf("Can't drop key column: '%s'", colName.data());
                return nullptr;
            }
            if (alterData->Columns[colId].DeleteVersion == alterData->AlterVersion) {
                errStr = Sprintf("Duplicate drop column: %s", colName.data());
                return nullptr;
            }
            // Explicit TTL settings are validated against the resulting columns below.
            if (!op.HasTTLSettings() && source->IsTTLEnabled()
                && source->TTLSettings().GetEnabled().GetColumnName() == colName) {
                errStr = Sprintf("Can't drop TTL column: '%s', disable TTL first ", colName.data());
                return nullptr;
            }

            for (const auto& [srcColId, srcCol] : source->Columns) {
                NKikimrSchemeOp::TDefaultExpressionColumnDescription generatedDesc;
                if (srcCol.IsDropped() || !srcCol.TryGetDefaultExpression(generatedDesc) || generatedDesc.GetWritable()) {
                    continue;
                }

                const auto* altered = alterData->Columns.FindPtr(srcColId);
                if (altered && altered->DeleteVersion == alterData->AlterVersion) {
                    continue;
                }

                if (IsIn(generatedDesc.GetDependencyColumnNames(), colName)) {
                    errStr = Sprintf("Can't drop column '%s': it is used by generated column '%s'", colName.data(), srcCol.Name.data());
                    return nullptr;
                }
            }

            alterData->Columns[colId] = colIt->second;
            alterData->Columns[colId].DeleteVersion = alterData->AlterVersion;
            droppedColumns.insert(std::move(colName));
        }

        THashSet<TStringBuf> sequenceDefaultColumns;
        for (const auto& column : op.GetColumns()) {
            if (column.HasDefaultFromSequence()) {
                sequenceDefaultColumns.insert(column.GetName());
            }
        }

        if (!sequenceDefaultColumns.empty()) {
            for (const auto& [id, column] : source->Columns) {
                NKikimrSchemeOp::TDefaultExpressionColumnDescription expression;
                if (column.IsDropped() || !column.TryGetDefaultExpression(expression) || expression.GetWritable()) {
                    continue;
                }
                if (const auto it = alterData->Columns.find(id); it != alterData->Columns.end() && it->second.IsDropped()) {
                    continue;
                }
                for (const auto& dependency : expression.GetDependencyColumnNames()) {
                    if (sequenceDefaultColumns.contains(dependency)) {
                        errStr = TStringBuilder() << "Cannot set sequence default for column '" << dependency
                            << "': it is used by generated column '" << column.Name << "'";
                        return nullptr;
                    }
                }
            }
        }
    }

    if (!ValidateGeneratedColumnDependencies(source.Get(), op, alterData->Columns, colName2Id, errStr)) {
        return nullptr;
    }

    const ui64 tierCount = alterData->PartitionConfigFull().TiersSize();
    if (tierCount > limits.MaxTiers) {
        errStr = TStringBuilder() << "Too many tiers"
            << ": requested: " << tierCount
            << ". Limit: " << limits.MaxTiers;
        return nullptr;
    }

    if ((colName2Id.size() - op.DropColumnsSize()) > limits.MaxTableColumns) {
        errStr = TStringBuilder()
            << "Too many columns"
            << ": current: " << (source ? source->Columns.size() : 0)
            << ", new: " << (source ? colName2Id.size() - source->Columns.size() : op.ColumnsSize())
            << ", dropping: " << op.DropColumnsSize()
            << ". Limit: " << limits.MaxTableColumns;
        return nullptr;
    }

    if (op.HasTTLSettings()) {
        if (static_cast<ui64>(op.GetTTLSettings().GetEnabled().TiersSize()) > limits.GetMaxTieringRules()) {
            errStr = TStringBuilder() << "Too many TTL rules"
                << ": requested: " << op.GetTTLSettings().GetEnabled().TiersSize()
                << ". Limit: " << limits.GetMaxTieringRules();
            return nullptr;
        }
        if (IsDeleteTtlEnabled(op.GetTTLSettings())) {
            for (const auto& indexDescription : op.GetTableIndexes()) {
                if (!DoesIndexSupportTTL(indexDescription.GetType())) {
                    errStr = TStringBuilder() << "Table with " << indexDescription.GetType() << " index doesn't support TTL";
                    return nullptr;
                }
            }
        }

        const auto& ttl = op.GetTTLSettings();

        if (!ValidateTtlSettings(ttl, sourceColumns, alterData->Columns,
                colName2Id, subDomain, featureFlags.DisablePgCompatibility, featureFlags.EnableDataTiering, errStr)) {
            return nullptr;
        }

        if (source && source->PartitionConfig().HasTieringPolicy()) {
            const bool hadMoveActions = AnyOf(source->TTLSettings().GetEnabled().GetTiers(),
                [](const auto& tier) { return tier.HasMoveToTier(); });
            const bool hasMoveActions = AnyOf(ttl.GetEnabled().GetTiers(),
                [](const auto& tier) { return tier.HasMoveToTier(); });
            if (hadMoveActions && !hasMoveActions && !tieringPolicySpecified && !changesTieringPolicy) {
                errStr = "Cannot reset an active tiering policy";
                return nullptr;
            }
        }
        alterData->TableDescriptionFull->MutableTTLSettings()->CopyFrom(ttl);
    }

    if (!PrepareTieringPolicy(alterData->PartitionConfigFull(), op.HasTTLSettings() ? &op.GetTTLSettings() : nullptr,
            tieringPolicySpecified || changesTieringPolicy, limits, sourceColumns,
            alterData->Columns, colName2Id, errStr)) {
        return nullptr;
    }

    if (source && !op.HasTTLSettings() && (tieringPolicySpecified || changesTieringPolicy)
        && AnyOf(source->TTLSettings().GetEnabled().GetTiers(), [](const auto& tier) { return tier.HasMoveToTier(); })) {
        // A direct policy replacement supersedes inherited cooling actions.
        // Preserve DELETE settings independently from the new tiering column.
        auto* ttl = alterData->TableDescriptionFull->MutableTTLSettings();
        ttl->CopyFrom(source->TTLSettings());
        auto* settings = ttl->MutableEnabled();
        settings->ClearTiers();
        for (const auto& tier : source->TTLSettings().GetEnabled().GetTiers()) {
            if (!tier.HasMoveToTier()) {
                settings->AddTiers()->CopyFrom(tier);
            }
        }
        if (!settings->TiersSize()) {
            ttl->MutableDisabled();
        }
    }

    // Multi-column statistics.
    {
        const bool hasMultiColumnStatisticsChanges = (op.MultiColumnStatisticsSize() != 0 || op.DropMultiColumnStatisticsSize() != 0);
        if (hasMultiColumnStatisticsChanges && !featureFlags.EnableColumnStatistics) {
            errStr = "Multi-column statistics support is disabled";
            return nullptr;
        }

        THashSet<TString> dropNames(op.GetDropMultiColumnStatistics().begin(), op.GetDropMultiColumnStatistics().end());
        THashSet<TString> resultNames;
        auto* outMultiColumnStatistics = alterData->TableDescriptionFull->MutableMultiColumnStatistics();

        // Carry over statistics unless the request drops them or one of their columns.
        if (source) {
            for (const auto& stat : source->MultiColumnStatistics()) {
                if (dropNames.erase(stat.GetName())) {
                    continue;
                }
                if (!droppedColumns.empty() && AnyOf(stat.GetColumnNames(), [&](const auto& name) {
                    return droppedColumns.contains(name);
                })) {
                    continue;
                }
                outMultiColumnStatistics->Add()->CopyFrom(stat);
                resultNames.insert(stat.GetName());
            }
        }

        if (!dropNames.empty()) {
            errStr = TStringBuilder() << "MultiColumnStatistics not found: " << *dropNames.begin();
            return nullptr;
        }

        for (const auto& add : op.GetMultiColumnStatistics()) {
            if (add.GetName().empty()) {
                errStr = "MultiColumnStatistics name must be specified";
                return nullptr;
            }
            if (!resultNames.insert(add.GetName()).second) {
                errStr = TStringBuilder() << "MultiColumnStatistics " << add.GetName() << " must be defined once";
                return nullptr;
            }
            if (add.ColumnNamesSize() == 0) {
                errStr = TStringBuilder() << "MultiColumnStatistics " << add.GetName() << " must have at least one column";
                return nullptr;
            }
            auto* desc = outMultiColumnStatistics->Add();
            desc->SetName(add.GetName());
            for (const auto& colName : add.GetColumnNames()) {
                auto it = colName2Id.find(colName);
                if (it == colName2Id.end() || droppedColumns.contains(colName)) {
                    errStr = TStringBuilder() << "Undefined column: " << colName;
                    return nullptr;
                }
                desc->AddColumnNames(colName);
                desc->AddColumnIds(it->second);
            }
            bool hasEqHeightHistogram = false;
            for (const auto rawType : add.GetTypes()) {
                const auto type = static_cast<NKikimrSchemeOp::EMultiColumnStatisticsType>(rawType);
                switch (type) {
                    case NKikimrSchemeOp::EMultiColumnStatisticsType::MULTI_COLUMN_STATISTICS_UNSPECIFIED:
                        errStr = TStringBuilder() << "MultiColumnStatistics " << add.GetName() << " type must be specified";
                        return nullptr;
                    case NKikimrSchemeOp::EMultiColumnStatisticsType::COUNT_MIN_SKETCH:
                        break;
                    case NKikimrSchemeOp::EMultiColumnStatisticsType::EQ_HEIGHT_HISTOGRAM:
                        hasEqHeightHistogram = true;
                        break;
                    default:
                        errStr = TStringBuilder() << "Unknown statistic type: " << rawType;
                        return nullptr;
                }
                desc->AddTypes(type);
            }
            if (hasEqHeightHistogram) {
                for (const auto& colName : add.GetColumnNames()) {
                    const ui32 colId = colName2Id.at(colName);
                    const TColumn* column = nullptr;
                    if (auto it = alterData->Columns.find(colId); it != alterData->Columns.end()) {
                        column = &it->second;
                    } else if (source) {
                        if (auto it = source->Columns.find(colId); it != source->Columns.end()) {
                            column = &it->second;
                        }
                    }
                    if (!column || column->IsDropped()) {
                        errStr = TStringBuilder() << "Undefined column: " << colName;
                        return nullptr;
                    }
                    if (!NScheme::NTypeIds::IsPresortEncodable(column->PType.GetTypeId())) {
                        errStr = TStringBuilder()
                            << "EQ_HEIGHT_HISTOGRAM is not supported for column '" << colName
                            << "' of type " << NScheme::TypeName(column->PType, column->PTypeMod);
                        return nullptr;
                    }
                }
            }
        }
    }

    if (featureFlags.EnableDetailedMetrics && op.HasDetailedMetricsSettings()) {
        switch (op.GetDetailedMetricsSettings().GetStatusCase()) {
        case NKikimrSchemeOp::TTableDetailedMetricsSettings::kConfigured:
            if (op.GetDetailedMetricsSettings().HasConfigured()) {
                // The new detailed metrics settings are explicitly specified,
                // use them, but only if the new metrics level is valid
                switch (op.GetDetailedMetricsSettings().GetConfigured().GetMetricsLevel()) {
                case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled:
                case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable:
                case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition:
                    alterData->TableDescriptionFull
                        ->MutableDetailedMetricsSettings()
                        ->MutableConfigured()
                        ->CopyFrom(op.GetDetailedMetricsSettings().GetConfigured());

                    break;

                default:
                    // NOTE: The code, which parses CREATE TABLE and ALTER TABLE requests,
                    //       should have already verified this and returned an error,
                    //       if these conditions were not met. The check here is a precaution.
                    errStr = "Only DISABLED, TABLE and PARTITION detailed metrics levels are supported";
                    return nullptr;
                }
            }

            break;

        case NKikimrSchemeOp::TTableDetailedMetricsSettings::kNotConfigured:
            // The request asks for the current detailed metrics settings to be dropped,
            // keep this as NotConfigured in the table description. It will be processed
            // and removed in FinishAlter().
            if (op.GetDetailedMetricsSettings().HasNotConfigured()) {
                alterData->TableDescriptionFull
                    ->MutableDetailedMetricsSettings()
                    ->MutableNotConfigured();
            }

            break;

        default:
            // Neither Configured nor NotConfigured is set, just ignore this configuration
            break;
        }
    }

    if (op.HasReplicationConfig()) {
        const auto& cfg = op.GetReplicationConfig();

        switch (cfg.GetMode()) {
        case NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_NONE:
            if (cfg.HasConsistencyLevel() && cfg.GetConsistencyLevel() != NKikimrSchemeOp::TTableReplicationConfig::CONSISTENCY_LEVEL_UNKNOWN) {
                errStr = "Cannot set replication consistency level";
                return nullptr;
            }
            break;
        case NKikimrSchemeOp::TTableReplicationConfig::REPLICATION_MODE_READ_ONLY:
            if (source && !allowReplicationMode) {
                errStr = "Cannot set replication mode";
                return nullptr;
            }
            break;
        default:
            errStr = "Unknown replication mode";
            return nullptr;
        }

        alterData->TableDescriptionFull->MutableReplicationConfig()->CopyFrom(cfg);
    }

    if (op.HasIncrementalBackupConfig()) {
        const auto& cfg = op.GetIncrementalBackupConfig();

        switch (cfg.GetMode()) {
        case NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_NONE:
            if (cfg.HasConsistency() && cfg.GetConsistency() != NKikimrSchemeOp::TTableIncrementalBackupConfig::CONSISTENCY_UNKNOWN) {
                errStr = "Cannot set incremental backup consistency";
                return nullptr;
            }
            break;
        case NKikimrSchemeOp::TTableIncrementalBackupConfig::RESTORE_MODE_INCREMENTAL_BACKUP:
            break;
        default:
            errStr = "Unknown incrementalBackup mode";
            return nullptr;
        }

        alterData->TableDescriptionFull->MutableIncrementalBackupConfig()->CopyFrom(cfg);
    }

    alterData->IsBackup = op.GetIsBackup();
    alterData->IsRestore = op.GetIsRestore();

    if (source && op.KeyColumnNamesSize() == 0)
        return alterData;

    TVector<ui32>& keyColIds = alterData->KeyColumnIds;
    ui32 keyOrder = 0;
    for (auto& keyName : op.GetKeyColumnNames()) {
        if (!colName2Id.contains(keyName)) {
            errStr = Sprintf("Unknown column '%s' specified in key column list", keyName.data());
            return nullptr;
        }

        ui32 colId = colName2Id[keyName];
        TTableInfo::TColumn& column = alterData->Columns[colId];
        if (column.KeyOrder != (ui32)-1) {
            errStr = Sprintf("Column '%s' specified more than once in key column list", keyName.data());
            return nullptr;
        }
        if (source && colId < source->NextColumnId && !keys.contains(colId)) {
            errStr = Sprintf("Cannot add existing column '%s' to key", keyName.data());
            return nullptr;
        }
        if (column.Family != 0) {
            errStr = Sprintf("Key column '%s' must belong to the default family", keyName.data());
            return nullptr;
        }
        if (!ValidateGeneratedPrimaryKeyColumn(keyName, column.IsGenerated(), errStr)) {
            return nullptr;
        }
        column.KeyOrder = keyOrder;
        keyColIds.push_back(colId);
        ++keyOrder;
    }

    if (keyColIds.size() > limits.MaxTableKeyColumns) {
        errStr = TStringBuilder()
            << "Too many key columns"
            << ": current: " << (source ? source->KeyColumnIds.size() : 0)
            << ", new: " << keyColIds.size()
            << ". Limit: " << limits.MaxTableKeyColumns;
        return nullptr;
    }

    if (op.GetPartitionConfig().GetUniqueIndexKeySize() >= keyColIds.size()) {
        errStr = TStringBuilder()
            << "Too many unique key prefix columns"
            << ": " << op.GetPartitionConfig().GetUniqueIndexKeySize()
            << ", max: " << (keyColIds.size()-1);
        return nullptr;
    }

    if (source) {
        // key columns reorder or deletion is not supported
        const TVector<ui32>& oldColIds = source->KeyColumnIds;
        if (keyColIds.size() < oldColIds.size()) {
            errStr = Sprintf("Can't remove key column");
            return nullptr;
        }
        for (ui32 i = 0; i < oldColIds.size(); ++i) {
            if (oldColIds[i] != keyColIds[i]) {
                errStr = Sprintf("Can't remove/reorder key columns");
                return nullptr;
            }
        }
    }

    return alterData;
}

void TTableInfo::ResetDescriptionCache() {
    TableDescription.ClearId_Deprecated();
    TableDescription.ClearPathId();
    TableDescription.ClearPath();
    TableDescription.ClearName();
    TableDescription.ClearColumns();
    TableDescription.ClearKeyColumnIds();
}

TVector<ui32> TTableInfo::FillDescriptionCache(TPathElement::TPtr pathInfo) {
    Y_ENSURE(pathInfo && pathInfo->IsTable());
    return FillDescriptionCache(pathInfo->Name, pathInfo->PathId);
}

TVector<ui32> TTableInfo::FillDescriptionCache(const TString& name, TPathId pathId) {
    // KeyColumnIds is maintained at every Columns mutation point, so reuse it
    // instead of rescanning Columns on every call.
    const TVector<ui32>& keyColumnIds = KeyColumnIds;

    if (!TableDescription.HasPathId()) {
        TableDescription.SetName(name);
        TableDescription.SetId_Deprecated(pathId.LocalPathId);
        pathId.ToProto(TableDescription.MutablePathId());

        for (auto& c : Columns) {
            const TColumn& column = c.second;
            if (column.IsDropped()) {
                continue;
            }
            // A VIRTUAL generated column is computed at read time by KQP: the datashards
            // must never learn about it
            if (IsVirtualGeneratedColumn(column)) {
                continue;
            }
            auto colDescr = TableDescription.AddColumns();
            colDescr->SetName(column.Name);
            colDescr->SetId(column.Id);
            auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(column.PType, column.PTypeMod);
            colDescr->SetTypeId(columnType.TypeId);
            if (columnType.TypeInfo) {
                *colDescr->MutableTypeInfo() = *columnType.TypeInfo;
            }
            colDescr->SetNotNull(column.NotNull);
            colDescr->SetSetNotNullInProgress(column.SetNotNullInProgress);
            colDescr->SetIsBuildInProgress(column.IsBuildInProgress);
            colDescr->SetFamily(column.Family);
            if (column.DefaultKind == ETableColumnDefaultKind::FromSequence) {
                colDescr->SetDefaultFromSequence(column.DefaultValue);
            }
        }
        for (auto ci : keyColumnIds) {
            TableDescription.AddKeyColumnIds(ci);
        }
    }

    return keyColumnIds;
}

namespace {
template<class TProto, class TGetId, class TPreferred>
inline THashMap<ui32, size_t> DeduplicateRepeatedById(
    google::protobuf::RepeatedPtrField<TProto>* items,
    const TGetId& getId,
    const TPreferred& preferred)
{
    Y_ENSURE(items, "Unexpected nullptr items");

    int size = items->size();
    THashMap<ui32, size_t> posById;

    if (size > 0) {
        posById[getId(items->Get(0))] = 0;
    }

    if (size > 1) {
        // For each item find the correct position
        // We want items sorted in their first-seen order
        // But each position must be filled with a preferred item
        int dst = 1;
        for (int src = 1; src < size; ++src) {
            ui32 id = getId(items->Get(src));
            auto it = posById.find(id);
            if (it != posById.end()) {
                int existing = it->second;
                if (preferred(items->Get(existing), items->Get(src))) {
                    items->SwapElements(existing, src);
                }
            } else {
                if (dst != src) {
                    items->SwapElements(dst, src);
                }
                posById[id] = dst++;
            }
        }

        if (dst < size) {
            items->Truncate(dst);
        }
    }

    return posById;
}

void AddMissingTierGenerations(NKikimrSchemeOp::TPartitionConfig& config, size_t firstTier) {
    if (firstTier == config.TiersSize()) {
        return;
    }

    // DataShard uses the standard user policy for tables without a saved policy.
    if (!config.HasCompactionPolicy()) {
        NLocalDb::CreateDefaultUserTablePolicy()->Serialize(*config.MutableCompactionPolicy());
    }
    auto& policy = *config.MutableCompactionPolicy();
    THashSet<ui32> boundTiers;
    for (const auto& generation : policy.GetGeneration()) {
        boundTiers.insert(generation.GetTierId());
    }
    for (size_t index = firstTier; index < config.TiersSize(); ++index) {
        const ui32 tierId = config.GetTiers(index).GetFamily().GetId();
        if (!boundTiers.insert(tierId).second) {
            continue;
        }
        const ui32 generationId = policy.GenerationSize();
        auto* generation = policy.AddGeneration();
        if (generationId) {
            generation->CopyFrom(policy.GetGeneration(generationId - 1));
        } else {
            NLocalDb::CreateDefaultUserTablePolicy()->Generations.back().Serialize(*generation);
        }
        generation->SetGenerationId(generationId);
        generation->SetTierId(tierId);
    }
}

}

NKikimrSchemeOp::TPartitionConfig TPartitionConfigMerger::DefaultConfig(const TAppData* appData, const std::optional<TString>& defaultPoolKind) {
    NKikimrSchemeOp::TPartitionConfig cfg;

    TIntrusiveConstPtr<NLocalDb::TCompactionPolicy> compactionPolicy = appData->DomainsInfo->GetDefaultUserTablePolicy();
    compactionPolicy->Serialize(*cfg.MutableCompactionPolicy());

    if (defaultPoolKind) {
        auto& dafaultColumnFamily = *cfg.AddColumnFamilies();
        dafaultColumnFamily.SetId(0);
        auto& storageConfig = *dafaultColumnFamily.MutableStorageConfig();
        storageConfig.MutableSysLog()->SetPreferredPoolKind(*defaultPoolKind);
        storageConfig.MutableLog()->SetPreferredPoolKind(*defaultPoolKind);
        storageConfig.MutableData()->SetPreferredPoolKind(*defaultPoolKind);
    }

    return cfg;
}

bool TPartitionConfigMerger::ApplyChanges(
    NKikimrSchemeOp::TPartitionConfig &result,
    const NKikimrSchemeOp::TPartitionConfig &src, const NKikimrSchemeOp::TPartitionConfig &changes,
    const ::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription>& columns,
    const TAppData *appData, const bool isServerlessDomain, TString &errDescr, bool allowDisabledKeyWithPrefixes)
{
    for (const auto& family : changes.GetColumnFamilies()) {
        if ((family.GetColumnCodec() == NKikimrSchemeOp::ColumnCodecZSTD
                || family.HasColumnCodecLevel())
            && !appData->FeatureFlags.GetEnableRowTableZstdCompression())
        {
            errDescr = "ZSTD compression for row tables is disabled";
            return false;
        }
    }

    result.CopyFrom(src); // inherit all data from src

    if (changes.HasTieringPolicy()) {
        if (!appData || !appData->FeatureFlags.GetEnableDataTiering()) {
            errDescr = "Data tiering is not enabled";
            return false;
        }
        result.MutableTieringPolicy()->CopyFrom(changes.GetTieringPolicy());
    }

    if (!ApplyChangesInColumnFamilies(result, src, changes, columns, isServerlessDomain, errDescr)) {
        return false;
    }

    if (!ApplyChangesInTiers(result, changes, appData, isServerlessDomain, errDescr)) {
        return false;
    }

    if (changes.StorageRoomsSize()) {
        errDescr = TStringBuilder()
            << "StorageRooms should not be present in request.";
        return false;
    }

    if (changes.HasFreezeState()) {
        if (changes.GetFreezeState() == NKikimrSchemeOp::EFreezeState::Unspecified) {
            errDescr = TStringBuilder() << "Unexpected freeze state";
            return false;
        }
        TVector<const NProtoBuf::FieldDescriptor*> fields;
        auto reflection = changes.GetReflection();
        reflection->ListFields(changes, &fields);
        if (fields.size() > 1) {
            errDescr = TStringBuilder()
                << "Mix freeze cmd with other options is forbidden";
            return false;
        }
    }

    if (changes.HasCompactionPolicy()) {
        result.MutableCompactionPolicy()->Clear();
        result.MutableCompactionPolicy()->CopyFrom(changes.GetCompactionPolicy());
    }

    if (changes.HasNamedCompactionPolicy()) {
        auto policyName = changes.GetNamedCompactionPolicy();
        if (policyName.empty()) {
            errDescr = "Empty compaction policy name, either set name or don't fill the section NamedCompactionPolicy";
            return false;
        }

        if (!appData->DomainsInfo->NamedCompactionPolicies.contains(policyName)) {
            errDescr = TStringBuilder() << "Invalid compaction policy name: " <<  policyName;
            return false;
        }

        auto policyPtr = appData->DomainsInfo->NamedCompactionPolicies.at(policyName);
        result.MutableCompactionPolicy()->Clear();
        policyPtr->Serialize(*result.MutableCompactionPolicy());
    }

    // A replacement policy must account for existing named tiers. A newly added tier
    // without an explicit generation inherits the last generation's tuning.
    const bool replacesPolicy = changes.HasCompactionPolicy() || changes.HasNamedCompactionPolicy();
    AddMissingTierGenerations(result, replacesPolicy ? src.TiersSize() : 0);

    if (changes.FollowerGroupsSize()) {
        // use FollowerGroups
        if (result.HasFollowerCount()) {
            // migration into FollowerCount -> HasFollowerGroup
            // just abandon FollowerCount
            result.ClearFollowerCount();
        }

        if (result.HasCrossDataCenterFollowerCount()) {
            // migration into CrossDataCenterFollowerCount -> HasFollowerGroup
            // just abandon CrossDataCenterFollowerCount
            result.ClearCrossDataCenterFollowerCount();
        }

        if (changes.HasAllowFollowerPromotion()) {
            // migration into AllowFollowerPromotion -> HasFollowerGroup
            // just abandon AllowFollowerPromotion
            result.ClearAllowFollowerPromotion();
        }

        // here is the right place to compare and check src->FollowerGroups and changes->FollowerGroup for wise update
        result.MutableFollowerGroups()->CopyFrom(changes.GetFollowerGroups());
    }

    if (changes.HasCrossDataCenterFollowerCount()) {
        if (result.FollowerGroupsSize()) {
            errDescr = TStringBuilder() << "Downgrade from FollowerGroup option to the HasCrossDataCenterFollowerCount option is forbidden";
            return false;
        }

        if (result.HasFollowerCount()) {
            // migration into FollowerCount -> CrossDataCenterFollowerCount
            // just abandon FollowerCount
            result.ClearFollowerCount();
        }

        result.SetCrossDataCenterFollowerCount(changes.GetCrossDataCenterFollowerCount());
    }

    if (changes.HasFollowerCount()) {
        if (result.HasCrossDataCenterFollowerCount()) {
            errDescr = TStringBuilder() << "Downgrade from CrossDataCenterFollowerCount option to the FollowerGroup option is forbidden";
            return false;
        }

        if (result.FollowerGroupsSize()) {
            errDescr = TStringBuilder() << "Downgrade from FollowerGroup option to the FollowerGroup option is forbidden";
            return false;
        }

        result.SetFollowerCount(changes.GetFollowerCount());
    }

    if (changes.HasAllowFollowerPromotion()) {
        if (result.FollowerGroupsSize()) {
            errDescr = TStringBuilder() << "Downgrade from FollowerGroup option to the AllowFollowerPromotion option is forbidden";
            return false;
        }

        result.SetAllowFollowerPromotion(changes.GetAllowFollowerPromotion());
    }

    if (changes.HasExecutorCacheSize()) {
        result.SetExecutorCacheSize(changes.GetExecutorCacheSize());
    }

    if (changes.HasResourceProfile()) {
        result.SetResourceProfile(changes.GetResourceProfile());
    }

    if (changes.HasChannelProfileId()) {
        result.SetChannelProfileId(changes.GetChannelProfileId());
    }

    if (changes.HasTxReadSizeLimit()) {
        result.SetTxReadSizeLimit(changes.GetTxReadSizeLimit());
    }

    if (changes.HasDisableStatisticsCalculation()) {
        result.SetDisableStatisticsCalculation(changes.GetDisableStatisticsCalculation());
    }

    if (changes.HasPartitioningPolicy()) {
        auto& cfgPolicy = *result.MutablePartitioningPolicy();
        auto& changesPolicy = changes.GetPartitioningPolicy();

        if (changesPolicy.HasSizeToSplit()) {
            cfgPolicy.SetSizeToSplit(changesPolicy.GetSizeToSplit());
        }

        if (changesPolicy.HasMinPartitionsCount()) {
            cfgPolicy.SetMinPartitionsCount(changesPolicy.GetMinPartitionsCount());
        }

        if (changesPolicy.HasMaxPartitionsCount()) {
            cfgPolicy.SetMaxPartitionsCount(changesPolicy.GetMaxPartitionsCount());
        }

        if (changesPolicy.HasFastSplitSettings()) {
            cfgPolicy.MutableFastSplitSettings()->CopyFrom(changesPolicy.GetFastSplitSettings());
        }

        if (changesPolicy.HasSplitByLoadSettings()) {
            cfgPolicy.MutableSplitByLoadSettings()->CopyFrom(changesPolicy.GetSplitByLoadSettings());
        }
    }

    if (changes.HasPipelineConfig()) {
        result.MutablePipelineConfig()->CopyFrom(changes.GetPipelineConfig());
    }

    // A fresh table can declare physical prefixes independently of the full-key filter.
    if (!allowDisabledKeyWithPrefixes && changes.HasEnableFilterByKey() && !changes.GetEnableFilterByKey() &&
        changes.ByKeyFilterPrefixesSize() > 0) {
        errDescr = "Cannot disable KEY_BLOOM_FILTER and add bloom filter prefixes in the same operation";
        return false;
    }

    if (changes.HasEnableFilterByKey()) {
        result.SetEnableFilterByKey(changes.GetEnableFilterByKey());
        if (!changes.GetEnableFilterByKey()) {
            // Disabling KEY_BLOOM_FILTER clears all bloom filter state including prefixed filters
            result.ClearByKeyFilterPrefixes();
        }
    }

    if (changes.ByKeyFilterPrefixesSize() > 0) {
        // Merge existing + new prefixes, keyed by PrefixLength (new FPP wins on conflict)
        TMap<ui32, double> prefixMap;
        for (const auto& p : result.GetByKeyFilterPrefixes()) {
            if (p.GetPrefixLength() > 0) {
                const double fpp = NTable::GetBloomFilterFpp(p);
                if (fpp <= 0.0 || fpp >= 1.0) {
                    errDescr = TStringBuilder() << "Bloom filter FalsePositiveProbability " << fpp << " out of range (0, 1)";
                    return false;
                }
                prefixMap[p.GetPrefixLength()] = fpp;
            }
        }
        for (const auto& p : changes.GetByKeyFilterPrefixes()) {
            if (p.GetPrefixLength() > 0) {
                const double fpp = NTable::GetBloomFilterFpp(p);
                if (!NTable::IsValidBloomFilterFpp(fpp)) {
                    errDescr = TStringBuilder() << "Bloom filter FalsePositiveProbability " << fpp << " out of range (0, 1)";
                    return false;
                }
                prefixMap[p.GetPrefixLength()] = fpp;
            }
        }
        result.ClearByKeyFilterPrefixes();
        for (const auto& [len, fpp] : prefixMap) {
            auto* entry = result.AddByKeyFilterPrefixes();
            entry->SetPrefixLength(len);
            entry->SetFalsePositiveProbability(fpp);
        }
    }

    if (changes.DropByKeyFilterPrefixLengthsSize() > 0) {
        // Remove specific bloom filter prefixes (used when dropping a row-table prefix bloom index).
        TSet<ui32> toRemove(changes.GetDropByKeyFilterPrefixLengths().begin(),
                            changes.GetDropByKeyFilterPrefixLengths().end());
        google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TByKeyFilterPrefix> kept;
        for (auto& p : *result.MutableByKeyFilterPrefixes()) {
            if (!toRemove.contains(p.GetPrefixLength())) {
                kept.Add()->Swap(&p);
            }
        }
        result.MutableByKeyFilterPrefixes()->Swap(&kept);
    }

    if (changes.HasExecutorFastLogPolicy()) {
        result.SetExecutorFastLogPolicy(changes.GetExecutorFastLogPolicy());
    }

    if (changes.HasEnableEraseCache()) {
        result.SetEnableEraseCache(changes.GetEnableEraseCache());
    }

    if (changes.HasEraseCacheMinRows()) {
        result.SetEraseCacheMinRows(changes.GetEraseCacheMinRows());
    }

    if (changes.HasEraseCacheMaxBytes()) {
        result.SetEraseCacheMaxBytes(changes.GetEraseCacheMaxBytes());
    }

    if (changes.HasFreezeState()) {
        result.SetFreezeState(changes.GetFreezeState());
    } else {
        //Do not send freeze state to DS
        result.ClearFreezeState();
    }

    if (changes.HasShadowData()) {
        result.SetShadowData(changes.GetShadowData());
    }

    if (changes.HasKeepSnapshotTimeout()) {
        result.SetKeepSnapshotTimeout(changes.GetKeepSnapshotTimeout());
    }

    if (changes.HasUniqueIndexKeySize()) {
        result.SetUniqueIndexKeySize(changes.GetUniqueIndexKeySize());
    }

    if (changes.HasSpecialTableType()) {
        result.SetSpecialTableType(changes.GetSpecialTableType());
    }

    return true;
}

bool TPartitionConfigMerger::ApplyChangesInColumnFamilies(
    NKikimrSchemeOp::TPartitionConfig &result,
    const NKikimrSchemeOp::TPartitionConfig &src, const NKikimrSchemeOp::TPartitionConfig &changes,
    const ::google::protobuf::RepeatedPtrField<NKikimrSchemeOp::TColumnDescription>& columns,
    const bool isServerlessDomain,
    TString &errDescr)
{
    result.MutableColumnFamilies()->CopyFrom(src.GetColumnFamilies());
    ui32 lastReservedId = 0;
    if (src.TiersSize() || changes.TiersSize()) {
        // Allocate implicit family IDs after all IDs reserved by this table and request.
        for (const auto& tier : src.GetTiers()) {
            lastReservedId = Max(lastReservedId, tier.GetFamily().GetId());
        }
        for (const auto& tier : changes.GetTiers()) {
            lastReservedId = Max(lastReservedId, tier.GetFamily().GetId());
        }
        for (const auto& family : changes.GetColumnFamilies()) {
            lastReservedId = Max(lastReservedId, family.GetId());
        }
    }
    TColumnFamiliesMerger merger(result, lastReservedId);

    const bool updatesDefaultTier = AnyOf(changes.GetTiers(), [](const auto& tier) {
        const auto& family = tier.GetFamily();
        return family.GetName() == "default" || (!family.HasName() && family.HasId() && family.GetId() == 0);
    });
    THashSet<ui32> changedCFamilies;

    for (const auto& changesFamily : changes.GetColumnFamilies()) {
        if (changesFamily.GetIsNamedTier()) {
            errDescr = "Named tier families must be configured through Tiers";
            return false;
        }
        NKikimrSchemeOp::TFamilyDescription* cFamilyPtr = nullptr;
        if (changesFamily.HasId() && changesFamily.HasName()) {
            cFamilyPtr = merger.AddOrGet(changesFamily.GetId(), changesFamily.GetName(), errDescr);
        } else if (changesFamily.HasId()) {
            cFamilyPtr = merger.AddOrGet(changesFamily.GetId(), errDescr);
        } else if (changesFamily.HasName()) {
            cFamilyPtr = merger.AddOrGet(changesFamily.GetName(), errDescr);
        } else {
            cFamilyPtr = merger.AddOrGet(0, errDescr);
        }

        if (!cFamilyPtr) {
            return false;
        }

        auto& dstFamily = *cFamilyPtr;
        const auto& familyId = dstFamily.GetId();
        const auto& familyName = dstFamily.GetName();

        if (!ValidateDefaultTierIndexPlacement(changesFamily, errDescr)) {
            return false;
        }

        if (!changedCFamilies.insert(familyId).second) {
            errDescr = TStringBuilder()
                << "Multiple changes for the same column family are not allowed. ColumnFamily id: " << familyId << " name: " << familyName;
            return false;
        }

        if (changesFamily.HasRoom() || changesFamily.HasCodec() || changesFamily.HasInMemory()) {
            errDescr = TStringBuilder()
                << "Deprecated parameters in column family. ColumnFamily id: " << familyId << " name: " << familyName;
            return false;
        }

        if (familyId != 0) {
            if (changesFamily.HasStorageConfig()) {
                if (changesFamily.GetStorageConfig().HasDataThreshold() ||
                    changesFamily.GetStorageConfig().HasExternalThreshold() ||
                    changesFamily.GetStorageConfig().HasSysLog() ||
                    changesFamily.GetStorageConfig().HasLog() ||
                    changesFamily.GetStorageConfig().HasExternal())
                {
                    errDescr = TStringBuilder()
                        << "Unsupported StorageConfig settings found. Column Family id: " << familyId << " name: " << familyName;
                    return false;
                }
            }
            if (changesFamily.HasStorage()) {
                errDescr = TStringBuilder()
                    << "Deprecated Storage parameter in column family. ColumnFamily id: " << familyId << " name: " << familyName;
                return false;
            }
        }

        if (changesFamily.HasColumnCodec()) {
            dstFamily.SetColumnCodec(changesFamily.GetColumnCodec());
            if (changesFamily.GetColumnCodec() != NKikimrSchemeOp::ColumnCodecZSTD) {
                dstFamily.ClearColumnCodecLevel();
            }
        }

        if (changesFamily.HasColumnCodecLevel()) {
            dstFamily.SetColumnCodecLevel(changesFamily.GetColumnCodecLevel());
        }

        // If the default tier is also updated, validate family 0 after merging both sets of settings.
        if (dstFamily.HasColumnCodecLevel() && (familyId != 0 || !updatesDefaultTier) &&
            !ValidateColumnCodecLevel(dstFamily.GetColumnCodec(), dstFamily.GetColumnCodecLevel(), errDescr)) {
            return false;
        }

        if (changesFamily.HasColumnCache()) {
            dstFamily.SetColumnCache(changesFamily.GetColumnCache());
        }

        if (changesFamily.HasColumnCacheMode()) {
            if (isServerlessDomain && changesFamily.GetColumnCacheMode() == NKikimrSchemeOp::ColumnCacheModeTryKeepInMemory) {
                errDescr = TStringBuilder()
                    << "CacheMode InMemory is not supported in serverless databases. ColumnFamily id: " << familyId << " name: " << familyName;
                return false;
            }
            dstFamily.SetColumnCacheMode(changesFamily.GetColumnCacheMode());
        }

        if (changesFamily.HasStorage()) {
            dstFamily.SetStorage(changesFamily.GetStorage());
        }

        if (changesFamily.HasStorageConfig()) {
            const auto& srcStorage = changesFamily.GetStorageConfig();
            auto& dstStorage = *dstFamily.MutableStorageConfig();

            if (srcStorage.HasSysLog()) {
                dstStorage.MutableSysLog()->CopyFrom(srcStorage.GetSysLog());
            }

            if (srcStorage.HasLog()) {
                dstStorage.MutableLog()->CopyFrom(srcStorage.GetLog());
            }

            if (srcStorage.HasData()) {
                dstStorage.MutableData()->CopyFrom(srcStorage.GetData());
            }

            if (srcStorage.HasExternal()) {
                dstStorage.MutableExternal()->CopyFrom(srcStorage.GetExternal());
            }

            if (srcStorage.HasDataThreshold()) {
                dstStorage.SetDataThreshold(srcStorage.GetDataThreshold());
            }

            if (srcStorage.HasExternalThreshold()) {
                dstStorage.SetExternalThreshold(srcStorage.GetExternalThreshold());
            }

            if (srcStorage.HasExternalChannelsCount()) {
                dstStorage.SetExternalChannelsCount(srcStorage.GetExternalChannelsCount());
            }
        }
    }

    // generate families from family names in column descriptions if needed
    for (const auto& col : columns) {
        if (!col.HasFamily() && col.HasFamilyName()) {
            if (!merger.AddOrGet(col.GetFamilyName(), errDescr)) {
                return false;
            }
        }
    }

    return true;
}

THashMap<ui32, size_t> TPartitionConfigMerger::DeduplicateColumnFamiliesById(NKikimrSchemeOp::TPartitionConfig &config)
{
    return DeduplicateRepeatedById(
                config.MutableColumnFamilies(),
                [](const auto& item) { return item.GetId(); },
    [](const auto& left, const auto& right) -> bool {
        if (left.HasStorageConfig() && !right.HasStorageConfig()) {
            // Dropping storage config is not allowed
            return false;
        }
        if (left.HasId() && !right.HasId()) {
            // New item without id is suspicious
            return false;
        }
        // Prefer the right element
        return true;
    });
}

THashMap<ui32, size_t> TPartitionConfigMerger::DeduplicateStorageRoomsById(NKikimrSchemeOp::TPartitionConfig &config)
{
    return DeduplicateRepeatedById(
                config.MutableStorageRooms(),
                [](const auto& item) { return item.GetRoomId(); },
    [](const auto& left, const auto& right) -> bool {
        Y_UNUSED(left);
        Y_UNUSED(right);
        // Always prefer the right element
        return true;
    });
}

NKikimrSchemeOp::TFamilyDescription &TPartitionConfigMerger::MutableColumnFamilyById(
    NKikimrSchemeOp::TPartitionConfig &partitionConfig,
    THashMap<ui32, size_t> &posById, ui32 familyId)
{
    auto it = posById.find(familyId);
    if (it != posById.end()) {
        return *partitionConfig.MutableColumnFamilies(it->second);
    }

    auto& family = *partitionConfig.AddColumnFamilies();
    posById[familyId] = partitionConfig.ColumnFamiliesSize() - 1;
    family.SetId(familyId);
    return family;
}

bool TPartitionConfigMerger::VerifyCreateParams(
    const NKikimrSchemeOp::TPartitionConfig &config,
    const TAppData *appData, const bool shadowDataAllowed, TString &errDescr)
{
    if (config.HasShadowData()) {
        if (!shadowDataAllowed) {
            errDescr = TStringBuilder() << "Setting ShadowData is prohibited";
            return false;
        }
    }

    if (!config.HasCompactionPolicy()) {
        errDescr = TStringBuilder() << "CompactionPolicy should be set";
        return false;
    }

    if (config.HasChannelProfileId()) {
        ui32 channelProfile = config.GetChannelProfileId();
        if (channelProfile >= appData->ChannelProfiles->Profiles.size()) {
            errDescr = TStringBuilder()
                    << "Unknown profileId " << channelProfile
                    << ", should be in [0 .. " << appData->ChannelProfiles->Profiles.size() - 1 << "]";
            return false;
        }
    }

    if (config.HasFollowerCount()) {
        ui32 count = config.GetFollowerCount();
        if (count > MaxFollowersCount) {
            errDescr = TStringBuilder()
                    << "Too much followers: " << count;
            return false;
        }
    }

    if (config.HasCrossDataCenterFollowerCount()) {
        ui32 count = config.GetCrossDataCenterFollowerCount();
        if (count > MaxFollowersCount) {
            errDescr = TStringBuilder()
                    << "Too much followers: " << count;
            return false;
        }
    }

    for (const auto& followerGroup: config.GetFollowerGroups()) {
        if (followerGroup.HasFollowerCount()) {
            if (followerGroup.GetFollowerCount() > MaxFollowersCount) {
                errDescr = TStringBuilder()
                        << "FollowerGroup: Too much followers: " << followerGroup.GetFollowerCount();
                return false;
            }
        }

        if (followerGroup.HasAllowClientRead()) {
            errDescr = TStringBuilder()
                    << "FollowerGroup: AllowClientRead is enabled, but hasn't been tested";
            return false;
        }

        if (followerGroup.AllowedNodeIDsSize()) {
            errDescr = TStringBuilder()
                    << "FollowerGroup: AllowedNodeIDs is enabled, but hasn't been tested";
            return false;
        }

        if (followerGroup.AllowedDataCenterNumIDsSize() || followerGroup.AllowedDataCentersSize()) {
            errDescr = TStringBuilder()
                    << "FollowerGroup: AllowedDataCenterIDs is enabled, hasn't been tested";
            return false;
        }

        if (followerGroup.HasLocalNodeOnly()) {
            errDescr = TStringBuilder()
                    << "FollowerGroup: LocalNodeOnly is enabled, but hasn't been tested";
            return false;
        }

        if (followerGroup.HasRequireDifferentNodes()) {
            errDescr = TStringBuilder()
                    << "FollowerGroup: LocalNodeOnly is enabled, but hasn't been tested";
            return false;
        }
    }

    if (config.HasFollowerCount() + config.HasCrossDataCenterFollowerCount() + (config.FollowerGroupsSize() > 0) > 1) {
        errDescr = TStringBuilder()
                << "PartitionConfig: FollowerCount, CrossDataCenterFollowerCount and FollowerGroup are mutually exclusive.";
        return false;
    }

    if (config.FollowerGroupsSize() > 1) {
        errDescr = TStringBuilder()
                << "FollowerGroup: only one follower group is allowed for now";
        return false;
    }

    bool hasStorageConfig = false;
    bool hasAuxilaryFamilies = false;
    THashSet<ui32> familyIds{0}; // The default family may be implicit.

    for (const auto& family : config.GetColumnFamilies()) {
        if (family.GetIsNamedTier()) {
            errDescr = "Named tier families must be stored in Tiers";
            return false;
        }
        if (!ValidateDefaultTierIndexPlacement(family, errDescr)) {
            return false;
        }
        ui32 fId = family.GetId();
        familyIds.insert(fId);
        if (fId == 0) {
            hasStorageConfig = family.HasStorageConfig();
        } else {
            hasAuxilaryFamilies = true;
        }
    }

    if (hasAuxilaryFamilies && !hasStorageConfig) {
        errDescr = TStringBuilder()
                << "Column families require StorageConfig specification";
        return false;
    }

    if (config.TiersSize()) {
        THashSet<TString> tierNames;
        for (const auto& tier : config.GetTiers()) {
            const auto& family = tier.GetFamily();
            if (!tier.HasFamily() || !family.HasId() || family.GetId() == Max<ui32>()
                    || family.GetName().empty() || !family.GetIsNamedTier()) {
                errDescr = "A named tier must contain a named family with an allocated id and IsNamedTier";
                return false;
            }
            if (!tierNames.insert(family.GetName()).second) {
                errDescr = TStringBuilder() << "Duplicate tier name '" << family.GetName() << "'";
                return false;
            }
            if (!familyIds.insert(family.GetId()).second) {
                errDescr = TStringBuilder() << "Tier '" << family.GetName()
                    << "' shares id " << family.GetId() << " with another tier or column family";
                return false;
            }
            if (family.HasStorageConfig() && !hasStorageConfig) {
                errDescr = TStringBuilder() << "A storage pool for tier '" << family.GetName()
                    << "' requires StorageConfig on the default column family";
                return false;
            }
        }
        const auto& policy = config.GetCompactionPolicy();
        THashSet<ui32> boundTiers{0}; // The default tier always has a final level.
        for (const auto& generation : policy.GetGeneration()) {
            const ui32 tierId = generation.GetTierId();
            if (!familyIds.contains(tierId)) {
                errDescr = TStringBuilder() << "Compaction generation " << generation.GetGenerationId()
                    << " refers to unknown tier " << tierId;
                return false;
            }
            boundTiers.insert(tierId);
        }
        for (const auto& tier : config.GetTiers()) {
            const auto& family = tier.GetFamily();
            if (!boundTiers.contains(family.GetId())) {
                errDescr = TStringBuilder() << "Tier '" << family.GetName() << "' has no compaction generation";
                return false;
            }
        }
        if (policy.GenerationSize() + boundTiers.size() > Max<ui8>()) {
            errDescr = "Compaction generations and tier final levels must fit into levels 1..255";
            return false;
        }
    }

    for (const auto& family : config.GetColumnFamilies()) {
        ui32 fId = family.GetId();
        auto fName = family.GetName();
        if (fId == 0) {
            if (fName != "" && fName != "default") {
                errDescr = TStringBuilder()
                    << "Column family with id " << fId << " has to be named as default or be empty";
            }
        } else {
            if (fName == "default") {
                errDescr = TStringBuilder()
                    << "Column family with id " << fId << " has name default"
                    << ", name default is reserved for family with id 0";
            }
        }
    }

    if (!VerifyCompactionPolicy(config.GetCompactionPolicy(), errDescr)) {
        return false;
    }

    const auto& policy = config.GetCompactionPolicy();
    for (size_t index = 0; index < policy.GenerationSize(); ++index) {
        const ui32 tierId = policy.GetGeneration(index).GetTierId();
        if (!familyIds.contains(tierId)) {
            errDescr = TStringBuilder()
                << "Compaction generation " << index << " refers to tier " << tierId
                << " that is not a column family of the table";
            return false;
        }
    }

    return true;
}

bool IsEquivalent(
    const NKikimrSchemeOp::TStorageSettings& left,
    const NKikimrSchemeOp::TStorageSettings& right)
{
    return left.HasPreferredPoolKind() == right.HasPreferredPoolKind()
        && left.GetPreferredPoolKind() == right.GetPreferredPoolKind()
        && left.HasAllowOtherKinds() == right.HasAllowOtherKinds()
        && left.GetAllowOtherKinds() == right.GetAllowOtherKinds();
}

bool TPartitionConfigMerger::VerifyAlterParams(
    const NKikimrSchemeOp::TPartitionConfig &srcConfig,
    const NKikimrSchemeOp::TPartitionConfig &dstConfig,
    const TAppData *appData, const bool shadowDataAllowed, TString &errDescr)
{
    if (!VerifyCreateParams(dstConfig, appData, shadowDataAllowed, errDescr)) {
        return false;
    }


    if (dstConfig.GetShadowData() && !srcConfig.GetShadowData()) {
        errDescr = TStringBuilder() << "Cannot enable ShadowData after table is created";
        return false;
    }

    const NKikimrSchemeOp::TStorageConfig* wasStorageConfig = nullptr;
    for (const auto& family : srcConfig.GetColumnFamilies()) {
        if (family.GetId() == 0 && family.HasStorageConfig()) {
            wasStorageConfig = &family.GetStorageConfig();
            break;
        }
    }

    const NKikimrSchemeOp::TStorageConfig* isStorageConfig = nullptr;
    for (const auto& family : dstConfig.GetColumnFamilies()) {
        if (family.GetId() == 0 && family.HasStorageConfig()) {
            isStorageConfig = &family.GetStorageConfig();
            break;
        }
    }

    if (wasStorageConfig) {
        Y_ENSURE(isStorageConfig); // by inherit logic

        auto& srcStorage = *wasStorageConfig;
        auto& cfgStorage = *isStorageConfig;

        // SysLog and Log cannot be reassigned
        if (srcStorage.HasSysLog() != cfgStorage.HasSysLog() ||
                srcStorage.HasLog() != cfgStorage.HasLog() ||
                !IsEquivalent(srcStorage.GetSysLog(), cfgStorage.GetSysLog()) ||
                !IsEquivalent(srcStorage.GetLog(), cfgStorage.GetLog()))
        {
            errDescr = TStringBuilder()
                    << "Incompatible alter of storage config in default column family denied."
                    << " Data either missing or different in request."
                    << " Was '" << srcStorage.ShortDebugString()
                    << "', in request '" << cfgStorage.ShortDebugString() << "'";
            return false;
        }
    }

    if (isStorageConfig) {
        if (!wasStorageConfig) {
            errDescr = TStringBuilder()
                    << "Cannot add storage config if it hasn't been set before";
            return false;
        }
    }

    if (dstConfig.HasChannelProfileId()) {
        // Note: ChannelProfileId == 0 may have been implicit
        if (dstConfig.GetChannelProfileId() != srcConfig.GetChannelProfileId()) {
            errDescr = TStringBuilder()
                    << "Profile modification is not allowed, was "
                    << srcConfig.GetChannelProfileId()
                    << ", asks "
                    <<  dstConfig.GetChannelProfileId();
            return false;
        }

        if (isStorageConfig && !srcConfig.HasChannelProfileId()) {
            errDescr = TStringBuilder()
                    << "Setting ChannelProfileId to " << dstConfig.GetChannelProfileId()
                    << " for tables with storage config is not allowed";
            return false;
        }
    }

    // Verify auxilary families
    bool srcFamiliesBuilt = false;
    THashMap<ui32, const NKikimrSchemeOp::TFamilyDescription*> srcFamilies;
    for (const auto& family : dstConfig.GetColumnFamilies()) {
        if (family.GetId() == 0) {
            // Primary family has already been checked above
            continue;
        }

        if (!srcFamiliesBuilt) {
            for (const auto& srcFamily : srcConfig.GetColumnFamilies()) {
                if (srcFamily.GetId() != 0) {
                    srcFamilies[srcFamily.GetId()] = &srcFamily;
                }
            }
            srcFamiliesBuilt = true;
        }

        const auto* srcFamily = srcFamilies.Value(family.GetId(), nullptr);

        if (srcFamily && srcFamily->HasStorageConfig()) {
            Y_ENSURE(family.HasStorageConfig()); // by inherit logic

            const auto& srcStorage = srcFamily->GetStorageConfig();
            const auto& dstStorage = family.GetStorageConfig();

            // Data may be freely changed, however unsupported settings cannot be handled
            if (srcStorage.HasSysLog() != dstStorage.HasSysLog() ||
                    srcStorage.HasLog() != dstStorage.HasLog() ||
                    srcStorage.HasExternal() != dstStorage.HasExternal())
            {
                errDescr = TStringBuilder()
                        << "Incompatible alter of storage config in column family " << family.GetId() << " denied."
                        << " Was '" << srcStorage.ShortDebugString()
                        << "', requested '" << dstStorage.ShortDebugString() << "'";
                return false;
            }

            continue;
        }
    }

    if (dstConfig.HasCompactionPolicy()) {
        if (!VerifyCompactionPolicy(dstConfig.GetCompactionPolicy(), errDescr)) {
            return false;
        }
        const auto oldPolicy = !srcConfig.HasCompactionPolicy() && dstConfig.TiersSize()
            ? NLocalDb::CreateDefaultUserTablePolicy()
            : MakeIntrusive<NLocalDb::TCompactionPolicy>(srcConfig.GetCompactionPolicy());
        NLocalDb::TCompactionPolicy newPolicy(dstConfig.GetCompactionPolicy());
        if (!NLocalDb::ValidateCompactionPolicyChange(*oldPolicy, newPolicy, errDescr)) {
            return false;
        }
        if (dstConfig.TiersSize()) {
            for (size_t i = 0; i < oldPolicy->Generations.size(); ++i) {
                if (oldPolicy->Generations[i].TierId.value_or(0) != newPolicy.Generations[i].TierId.value_or(0)) {
                    errDescr = TStringBuilder() << "Cannot change TierId of existing compaction generation " << i;
                    return false;
                }
            }
        }
    }

    if (!VerifyCommandOnFrozenTable(srcConfig, dstConfig)) {
        errDescr = TStringBuilder() <<
                                       "Table is frozen. Only unfreeze alter is allowed";
        return false;
    }

    return true;
}

bool TPartitionConfigMerger::VerifyCompactionPolicy(const NKikimrCompaction::TCompactionPolicy &policy, TString &err)
{
    if (policy.HasCompactionStrategy()) {
        switch (policy.GetCompactionStrategy()) {
        case NKikimrCompaction::CompactionStrategyUnset:
        case NKikimrCompaction::CompactionStrategyGenerational:
            break;
        case NKikimrCompaction::CompactionStrategySharded:
        default:
            err = TStringBuilder()
                    << "Unsupported compaction strategy.";
            return false;
        }
    }

    auto parsed = NLocalDb::TryParseCompactionPolicy(policy, err);
    return parsed && NLocalDb::ValidateCompactionPolicy(*parsed, err);
}

bool TPartitionConfigMerger::VerifyCommandOnFrozenTable(const NKikimrSchemeOp::TPartitionConfig &srcConfig, const NKikimrSchemeOp::TPartitionConfig &dstConfig)
{
    if (srcConfig.HasFreezeState() &&
            srcConfig.GetFreezeState() == NKikimrSchemeOp::EFreezeState::Freeze) {
        if (dstConfig.HasFreezeState() &&
                dstConfig.GetFreezeState() == NKikimrSchemeOp::EFreezeState::Unfreeze) {
            // Only unfreeze cmd is allowed
            return true;
        }
        return false;
    }
    return true;
}

void TTableInfo::FinishAlter() {
    Y_ENSURE(AlterData, "No alter data at Alter complete");
    AlterVersion = AlterData->AlterVersion;
    NextColumnId = AlterData->NextColumnId;
    for (const auto& col : AlterData->Columns) {
        const auto& cinfo = col.second;
        TColumn * oldCol = Columns.FindPtr(col.first);
        if (oldCol) {
            //oldCol->CreateVersion = cinfo.CreateVersion;
            oldCol->DeleteVersion = cinfo.DeleteVersion;
            oldCol->Family = cinfo.Family;
            oldCol->DefaultKind = cinfo.DefaultKind;
            oldCol->DefaultValue = cinfo.DefaultValue;
            oldCol->NotNull = cinfo.NotNull;
            oldCol->SetNotNullInProgress = cinfo.SetNotNullInProgress;
        } else {
            Columns[col.first] = cinfo;
            if (cinfo.KeyOrder != (ui32)-1) {
                KeyColumnIds.resize(Max<ui32>(KeyColumnIds.size(), cinfo.KeyOrder + 1));
                KeyColumnIds[cinfo.KeyOrder] = col.first;
            }
        }
    }

    // Apply partition config changes
    auto& partitionConfig = MutablePartitionConfig();
    if (AlterData->IsFullPartitionConfig()) {
        auto& newConfig = AlterData->PartitionConfigFull();
        partitionConfig.Swap(&newConfig);
    } else {
        // Copy pase from 18-6
        // Apply partition config changes
        const auto& newConfig = AlterData->PartitionConfigDiff();
        if (newConfig.HasExecutorCacheSize()) {
            partitionConfig.SetExecutorCacheSize(newConfig.GetExecutorCacheSize());
        }
        if (newConfig.HasTxReadSizeLimit()) {
            partitionConfig.SetTxReadSizeLimit(newConfig.GetTxReadSizeLimit());
        }
        if (newConfig.HasDisableStatisticsCalculation()) {
            partitionConfig.SetDisableStatisticsCalculation(newConfig.GetDisableStatisticsCalculation());
        }
        if (newConfig.HasCompactionPolicy()) {
            partitionConfig.MutableCompactionPolicy()->CopyFrom(newConfig.GetCompactionPolicy());
        }
        if (newConfig.HasPartitioningPolicy()) {
            partitionConfig.MutablePartitioningPolicy()->CopyFrom(newConfig.GetPartitioningPolicy());
        }
        if (newConfig.HasPipelineConfig()) {
            partitionConfig.MutablePipelineConfig()->CopyFrom(newConfig.GetPipelineConfig());
        }
        if (newConfig.HasFollowerCount()) {
            partitionConfig.SetFollowerCount(newConfig.GetFollowerCount());
        }
        if (newConfig.HasAllowFollowerPromotion()) {
            partitionConfig.SetAllowFollowerPromotion(newConfig.GetAllowFollowerPromotion());
        }
        if (newConfig.HasCrossDataCenterFollowerCount()) {
            partitionConfig.SetCrossDataCenterFollowerCount(newConfig.GetCrossDataCenterFollowerCount());
        }
        if (newConfig.HasEnableFilterByKey()) {
            partitionConfig.SetEnableFilterByKey(newConfig.GetEnableFilterByKey());
        }
        if (newConfig.HasExecutorFastLogPolicy()) {
            partitionConfig.SetExecutorFastLogPolicy(newConfig.GetExecutorFastLogPolicy());
        }
        if (newConfig.HasEnableEraseCache()) {
            partitionConfig.SetEnableEraseCache(newConfig.GetEnableEraseCache());
        }
        if (newConfig.HasEraseCacheMinRows()) {
            partitionConfig.SetEraseCacheMinRows(newConfig.GetEraseCacheMinRows());
        }
        if (newConfig.HasEraseCacheMaxBytes()) {
            partitionConfig.SetEraseCacheMaxBytes(newConfig.GetEraseCacheMaxBytes());
        }
        if (newConfig.ColumnFamiliesSize()) {
            // N.B. there is no deduplication, assumes legacy data
            partitionConfig.ClearColumnFamilies();
            partitionConfig.AddColumnFamilies()->CopyFrom(*newConfig.GetColumnFamilies().rbegin());
        }
        if (newConfig.HasKeepSnapshotTimeout()) {
            partitionConfig.SetKeepSnapshotTimeout(newConfig.GetKeepSnapshotTimeout());
        }
    }

    // Avoid ShadowData==false in the resulting config
    if (partitionConfig.HasShadowData() && !partitionConfig.GetShadowData()) {
        partitionConfig.ClearShadowData();
    }

    IsExternalBlobsEnabled = PartitionConfigHasExternalBlobsEnabled(PartitionConfig());

    // Apply TTL params
    if (AlterData->TableDescriptionFull.Defined() && AlterData->TableDescriptionFull->HasTTLSettings()) {
        MutableTTLSettings().Swap(AlterData->TableDescriptionFull->MutableTTLSettings());
    }

    // Apply the new metrics settings (if specified) or drop the existing ones (if requested)
    if (AlterData->TableDescriptionFull.Defined()
            && AlterData->TableDescriptionFull->HasDetailedMetricsSettings()) {
        const auto& newMetricsSettings = AlterData->TableDescriptionFull->GetDetailedMetricsSettings();

        switch (newMetricsSettings.GetStatusCase()) {
        case NKikimrSchemeOp::TTableDetailedMetricsSettings::kConfigured:
            if (newMetricsSettings.HasConfigured()) {
                TableDescription.MutableDetailedMetricsSettings()
                    ->MutableConfigured()
                    ->CopyFrom(newMetricsSettings.GetConfigured());
            }

            break;

        case NKikimrSchemeOp::TTableDetailedMetricsSettings::kNotConfigured:
            if (newMetricsSettings.HasNotConfigured()) {
                TableDescription.ClearDetailedMetricsSettings();
            }

            break;

        default:
            // Neither Configured nor NotConfigured is set, just ignore this configuration
            break;
        }
    }

    // Apply replication config
    if (AlterData->TableDescriptionFull.Defined() && AlterData->TableDescriptionFull->HasReplicationConfig()) {
        MutableReplicationConfig().Swap(AlterData->TableDescriptionFull->MutableReplicationConfig());
    }

    if (AlterData->TableDescriptionFull.Defined() && AlterData->TableDescriptionFull->HasIncrementalBackupConfig()) {
        MutableIncrementalBackupConfig().Swap(AlterData->TableDescriptionFull->MutableIncrementalBackupConfig());
    }

    if (AlterData->TableDescriptionFull.Defined()) {
        MutableMultiColumnStatistics()->Swap(AlterData->TableDescriptionFull->MutableMultiColumnStatistics());
    }

    // Force FillDescription to regenerate TableDescription
    ResetDescriptionCache();

    AlterData.Reset();
}

#if 1 // legacy
TString TTableInfo::SerializeAlterExtraData() const {
    Y_ENSURE(AlterData);
    NKikimrSchemeOp::TAlterExtraData alterExtraData;
    alterExtraData.MutablePartitionConfig()->CopyFrom(AlterData->PartitionConfigDiff());
    TString str;
    bool serializeRes = alterExtraData.SerializeToString(&str);
    Y_ENSURE(serializeRes);
    return str;
}

void TTableInfo::DeserializeAlterExtraData(const TString& str) {
    Y_ENSURE(AlterData);
    NKikimrSchemeOp::TAlterExtraData alterExtraData;
    bool deserializeRes = ParseFromStringNoSizeLimit(alterExtraData, str);
    Y_ENSURE(deserializeRes);
    AlterData->PartitionConfigDiff().Swap(alterExtraData.MutablePartitionConfig());
}
#endif

void TTableInfo::SetPartitioning(TVector<TTableShardInfo>&& newPartitioning) {
    Y_ENSURE(PartitionStore.empty());
    Y_ENSURE(Partitions.empty());
    Y_ENSURE(SplitOpsInFlight.empty());

    for (const auto& p : newPartitioning) {
        Stats.PartitionStats.emplace(p.ShardIdx, TPartitionStats{});
    }
    Stats.Aggregated.PartCount = newPartitioning.size();
    ExpectedPartitionCount = newPartitioning.size();

    PartitionStore.reserve(newPartitioning.size());
    Partitions.reserve(newPartitioning.size());
    for (auto& p : newPartitioning) {
        const TShardIdx idx = p.ShardIdx;
        auto [it, _] = PartitionStore.emplace(idx, std::move(p));
        Partitions.push_back(&it->second);
    }
    newPartitioning.clear();

    PreserializedTablePartitionsChunks.clear();
    PreserializedTablePartitionsNoKeysChunks.clear();
    PreserializedTableSplitBoundariesChunks.clear();
    PreserializedTablePartitionStatsElems.clear();

    // Only schedule TTL sweeps when TTL is actually enabled — non-TTL tables
    // don't need entries in CondEraseSchedule at all.
    if (IsTTLEnabled()) {
        for (auto* p : Partitions) {
            CondEraseSchedule.PushRaw(p->NextCondErase, p->ShardIdx);
        }
        CondEraseSchedule.BuildHeap();
    }

    for (ui64 i = 0; i < Partitions.size(); ++i) {
        Partitions[i]->Position = i;
    }

    VerifyConsistency();
}

void TTableInfo::MovePartitioning(TVector<TTableShardInfo>&& newPartitioning) {
    // Same shard set as before — Stats are already correct (caller is a DeepCopy).
    Y_ABORT_UNLESS(newPartitioning.size() == PartitionStore.size());

    THashMap<TShardIdx, TTableShardInfo> newStore;
    newStore.reserve(newPartitioning.size());
    TPartitionsVec newOrder;
    newOrder.reserve(newPartitioning.size());
    for (auto& p : newPartitioning) {
        const TShardIdx idx = p.ShardIdx;
        auto [it, _] = newStore.emplace(idx, std::move(p));
        newOrder.push_back(&it->second);
    }
    newPartitioning.clear();
    PartitionStore = std::move(newStore);
    Partitions = std::move(newOrder);

    // Discard any in-flight TTL state and reschedule all shards.
    if (IsTTLEnabled()) {
        ClearCondEraseSchedule();
        ScheduleAllCondErase();
    }

    for (ui64 i = 0; i < Partitions.size(); ++i) {
        Partitions[i]->Position = i;
    }

    PreserializedTablePartitionsChunks.clear();
    PreserializedTablePartitionsNoKeysChunks.clear();
    PreserializedTableSplitBoundariesChunks.clear();
    // positions may reshuffle at an unchanged count — the size token would not catch it
    PreserializedTablePartitionStatsElems.clear();

    VerifyConsistency();
}

void TTableInfo::CopyPartitioning(TVector<TTableShardInfo>&& newPartitioning) {
    // Precondition: per-shard sums in Aggregated (RowCount, DataSize, ...) are still zero.
    // They only change when a datashard reports stats, and UpdatePartitioningForCopyTable
    // (our only caller) asserts every dst shard has TabletID == InvalidTabletId.
    Y_ABORT_UNLESS(Stats.Aggregated.RowCount == 0 && Stats.Aggregated.DataSize == 0);
    Stats.PartitionStats.clear();
    Stats.UpdatedStats.clear();
    // New physical shard IDs: any history copied from the source table is keyed by stale
    // shard idxs and must be dropped to keep PartitionSplitMergeStates keys subset of PartitionStats keys.
    // NOTE: the corresponding pathId may still sit in TSchemeShard::TablesWithDeferredSplitMerge
    // and in SplitMergeRevisitQueue with QueuedForRevisit=true. That cross-object cleanup is
    // intentionally deferred and self-healing: UpdateSplitMergeCounters prunes stale membership
    // entries, and the revisit wave clears QueuedForRevisit when DeferredShards is empty.
    PartitionSplitMergeStates.clear();
    TableSplitMergeState = TTableSplitMergeState{};
    Stats.Aggregated.PartCount = newPartitioning.size();
    Y_ABORT_UNLESS(SplitOpsInFlight.empty());
    ExpectedPartitionCount = newPartitioning.size();

    THashMap<TShardIdx, TTableShardInfo> newStore;
    newStore.reserve(newPartitioning.size());
    TPartitionsVec newOrder;
    newOrder.reserve(newPartitioning.size());
    for (auto& p : newPartitioning) {
        const TShardIdx idx = p.ShardIdx;
        auto [it, _] = newStore.emplace(idx, std::move(p));
        newOrder.push_back(&it->second);
        Stats.PartitionStats.emplace(idx, TPartitionStats{});
    }
    newPartitioning.clear();
    PartitionStore = std::move(newStore);
    Partitions = std::move(newOrder);

    if (IsTTLEnabled()) {
        ClearCondEraseSchedule();
        ScheduleAllCondErase();
    }

    for (ui64 i = 0; i < Partitions.size(); ++i) {
        Partitions[i]->Position = i;
    }

    PreserializedTablePartitionsChunks.clear();
    PreserializedTablePartitionsNoKeysChunks.clear();
    PreserializedTableSplitBoundariesChunks.clear();
    // PartitionStats were re-keyed above; entries are stale even at an unchanged count
    PreserializedTablePartitionStatsElems.clear();

    VerifyConsistency();
}


void SpliceChunks(
    TVector<TDescribeChunk>& chunks,
    ui64 sectionEntryCount,
    ui64 splitFirstIdx,
    ui64 kRemoved,
    ui64 kAdded
) {
    // Stale shape: the entry counts no longer tile the section - drop
    // everything and let the next describe rebuild from scratch
    ui64 total = 0;
    for (const auto& chunk : chunks) {
        total += chunk.Count;
    }
    if (total != sectionEntryCount) {
        chunks.clear();
        return;
    }
    const ui64 windowBegin = splitFirstIdx;
    const ui64 windowEnd = splitFirstIdx + kRemoved;
    TVector<size_t> dirty;
    ui64 pos = 0;
    for (size_t c = 0; c < chunks.size(); ++c) {
        const ui64 start = pos;
        pos += chunks[c].Count;
        // Overlap with the removed window; one position to the right is
        // marked conservatively: required for boundaries, whose last window
        // entry can survive at the position the mutation shifts it into,
        // harmless for partitions (one extra rebuilt chunk)
        if (start < windowEnd + 1 && pos > windowBegin) {
            chunks[c].Bytes.clear();
            dirty.push_back(c);
        }
    }
    i64 delta = i64(kAdded) - i64(kRemoved);
    for (size_t j = dirty.size(); j-- > 0 && delta != 0;) {
        TDescribeChunk& chunk = chunks[dirty[j]];
        const i64 count = i64(chunk.Count);
        const i64 take = (delta >= 0) ? delta : Max<i64>(delta, -count);
        chunk.Count = ui32(count + take);
        delta -= take;
    }
    // delta > 0 after the loop means the window overlapped no chunk (dirty
    // empty - the last-partition boundaries split): grow the trailing
    // chunk to cover the added entries, marking it dirty - its rebuild
    // produces the new boundary entries, and an over-K chunk decomposes
    // back to balanced pieces. Growing - instead of appending a fresh
    // chunk per split - keeps repeated tail splits from accumulating
    // one-entry chunks
    if (delta > 0) {
        if (chunks.empty()) {
            TDescribeChunk extra;
            extra.Count = ui32(delta);
            chunks.push_back(std::move(extra));
        } else {
            TDescribeChunk& last = chunks.back();
            last.Bytes.clear();
            last.Count += ui32(delta);
        }
    }
    // A leftover negative delta means an infeasible shape (unreachable: the
    // dirty chunks tile the removed window, so their total count is at least
    // kRemoved) - drop the section and let the next describe rebuild from
    // scratch
    if (delta < 0) {
        chunks.clear();
        return;
    }
    // Drop zero-count chunks left by the clamp: they tile nothing, and
    // keeping them would leak one vector element plus a no-op rebuild per
    // merge
    for (auto it = chunks.begin(); it != chunks.end();) {
        if (it->Count == 0) {
            it = chunks.erase(it);
        } else {
            ++it;
        }
    }
}

void TTableInfo::ApplySplitMerge(
    TVector<TTableShardInfo>&& dstPartitions,
    const TVector<TShardIdx>& removedShards,
    ui64 splitFirstIdx,
    TInstant now,
    bool trackSplitMergeDemand,
    bool loadSplitLineage
) {
    const ui64 kRemoved = removedShards.size();
    const ui64 kAdded = dstPartitions.size();

    // Src shards are contiguous at [splitFirstIdx, splitFirstIdx + kRemoved).
    Y_ABORT_UNLESS(splitFirstIdx < Partitions.size());
    const ui64 splitEndIdx = splitFirstIdx + kRemoved;
    Y_ABORT_UNLESS(splitEndIdx <= Partitions.size());
    for (const TShardIdx& s : removedShards) {
        const auto* p = PartitionStore.FindPtr(s);
        Y_ABORT_UNLESS(p && p->Position >= splitFirstIdx && p->Position < splitEndIdx);
    }

    // Stats: subtract src shards, initialise dst shards
    Stats.RemoveShardStats(removedShards, now);
    for (const auto& dst : dstPartitions) {
        Stats.PartitionStats.emplace(dst.ShardIdx, TPartitionStats{});
    }
    const ui64 newPartitionCount = Partitions.size() - kRemoved + kAdded;
    Stats.Aggregated.PartCount = newPartitionCount;
    if (SplitOpsInFlight.empty()) {
        ExpectedPartitionCount = newPartitionCount;
    }

    // PartitionStore: erase src, insert dst
    for (const TShardIdx& s : removedShards) {
        PartitionStore.erase(s);
    }
    TVector<TTableShardInfo*> dstPtrs;
    dstPtrs.reserve(kAdded);
    for (auto& dst : dstPartitions) {
        const TShardIdx idx = dst.ShardIdx;
        auto [it, _] = PartitionStore.emplace(idx, std::move(dst));
        dstPtrs.push_back(&it->second);
    }
    dstPartitions.clear();

    // CondEraseSchedule: erase src, schedule dst
    for (const TShardIdx& s : removedShards) {
        InFlightCondErase.erase(s);
        CondEraseSchedule.Erase(s);
    }
    if (IsTTLEnabled()) {
        for (auto* dst : dstPtrs) {
            CondEraseSchedule.Push(dst->NextCondErase, dst->ShardIdx);
        }
    }

    // Partitions (pointer vector): erase src ptrs, insert dst ptrs
    // Moving raw pointers is cheap and does not affect the pointed-to objects.
    // Update Position for newly-inserted dst shards and all right-shifted survivors.
    Partitions.erase(Partitions.begin() + splitFirstIdx, Partitions.begin() + splitEndIdx);
    Partitions.insert(Partitions.begin() + splitFirstIdx, dstPtrs.begin(), dstPtrs.end());
    for (ui64 i = splitFirstIdx; i < Partitions.size(); ++i) {
        Partitions[i]->Position = i;
    }

    // Split/merge history: subdivide/merge along the partition lineage. The history is kept
    // in a SEPARATE map (not folded into TPartitionStats) precisely so it survives this
    // transition -- Stats.PartitionStats was just zeroed for the dst shards above, which would
    // otherwise wipe the lineage / hysteresis / fairness signal here. Children inherit the
    // parent range's history. The empty() guard skips the O(removed+added) lookups entirely
    // when no state was ever recorded -- except for a by-load split, where the persisted
    // op signal (loadSplitLineage) must seed child state even with an empty map (restart
    // case). Cleanup of removed shards' entries is deliberately NOT
    // gated by trackSplitMergeDemand: after a flag toggle-off the map stays populated, and
    // skipping cleanup would break the keys-subset-of-PartitionStats invariant. Only the
    // parent-scan propagation is flag-gated.
    if (!PartitionSplitMergeStates.empty() || loadSplitLineage) {
        if (trackSplitMergeDemand) {
            TInstant parentLastSplitTime;
            TInstant parentLastMergeTime;
            ui32 parentMaxLoadSplitLineageDepth = 0;
            bool anyParentHistory = false;
            for (const TShardIdx& s : removedShards) {
                if (const auto* h = PartitionSplitMergeStates.FindPtr(s)) {
                    anyParentHistory = true;
                    parentLastSplitTime = Max(parentLastSplitTime, h->LastSplitTime);
                    parentLastMergeTime = Max(parentLastMergeTime, h->LastMergeTime);
                    parentMaxLoadSplitLineageDepth = Max(parentMaxLoadSplitLineageDepth, h->LoadSplitLineageDepth);
                }
            }

            const bool isSplit = kAdded > kRemoved;
            const bool isMerge = kAdded < kRemoved;
            // After a SchemeShard restart PartitionSplitMergeStates is empty (in-memory
            // only), so anyParentHistory is false even when the persisted op carries
            // LoadSplitLineage == true (TxInFlightV2). Fire the propagation in that case
            // too, treating the missing parent history as depth 0 -- otherwise the
            // persisted by-load signal is dead on its intended restart path.
            if (anyParentHistory || (isSplit && loadSplitLineage)) {
                for (auto* dst : dstPtrs) {
                    // Intentional insert: dst shards are brand-new IDs with no entries yet;
                    // creating their state here IS the lineage propagation. Invariant-safe:
                    // dst shards were just added to Stats.PartitionStats above.
                    auto& h = PartitionSplitMergeStates[dst->ShardIdx];
                    h.LastSplitTime = parentLastSplitTime;
                    h.LastMergeTime = parentLastMergeTime;
                    if (isSplit) {
                        h.LastSplitTime = now;
                        // Consecutive by-load splits deepen the lineage; size-splits do not.
                        h.LoadSplitLineageDepth = parentMaxLoadSplitLineageDepth + (loadSplitLineage ? 1 : 0);
                    } else if (isMerge) {
                        h.LastMergeTime = now;
                        h.LoadSplitLineageDepth = 0;  // merge relieves the hot region
                    } else {
                        h.LoadSplitLineageDepth = parentMaxLoadSplitLineageDepth;
                    }
                }
            }
        }

        // Erase parent (now-gone) shard keys from the history map and the tableState deferred set.
        for (const TShardIdx& s : removedShards) {
            DropFromSplitMergeState(s);
            PartitionSplitMergeStates.erase(s);
        }
    }

    // Splice the caches with the partition vector: survivors keep their
    // entries, touched positions rebuild lazily; a wrong size means a full
    // lazy rebuild below.
    const ui64 oldPartitionCount = Partitions.size() + kRemoved - kAdded;
    auto spliceElems = [oldPartitionCount, splitFirstIdx, kRemoved, kAdded](auto& elems) {
        using TElem = std::decay_t<decltype(elems[0])>;
        if (elems.size() != oldPartitionCount) {
            elems.clear(); // stale/mismatched cache: full lazy rebuild on the next describe
            return;
        }
        elems.erase(elems.begin() + splitFirstIdx, elems.begin() + splitFirstIdx + kRemoved);
        elems.insert(elems.begin() + splitFirstIdx, kAdded, TElem{});
    };
    spliceElems(PreserializedTablePartitionStatsElems);

    // The chunked sections: survivor bytes are immutable wire entries, so
    // chunks entirely after the mutation window keep their bytes (their
    // positional range drifts by kAdded - kRemoved, which the prefix sums of
    // Counts absorb). Only chunks overlapping the removed window are marked
    // dirty (Bytes cleared) and re-serialize from the current partitioning on
    // the next describe; the entry-count delta is absorbed into the last
    // dirty chunk of each section.
    SpliceChunks(PreserializedTablePartitionsChunks, oldPartitionCount, splitFirstIdx, kRemoved, kAdded);
    SpliceChunks(PreserializedTablePartitionsNoKeysChunks, oldPartitionCount, splitFirstIdx, kRemoved, kAdded);
    SpliceChunks(
        PreserializedTableSplitBoundariesChunks,
        oldPartitionCount - Min<ui64>(oldPartitionCount, 1),
        splitFirstIdx, kRemoved, kAdded
    );


    VerifyConsistency();
}

void TTableInfo::UpdateSplitMergePickCache(const TShardIdx& shardIdx) {
    // Called after a deferral was recorded for shardIdx (which is in DeferredShards). While a
    // shard stays deferred its weight only grows and candidates only move forward, so the
    // only way another shard can overtake the cached winner is through this method.
    const auto* h = PartitionSplitMergeStates.FindPtr(shardIdx);
    if (!h) {
        return;
    }
    const ui32 weight = h->DeferredWeight();
    const TInstant candidate = h->OldestCandidate();
    auto& s = TableSplitMergeState;
    // Most-deferred first; tie-broken by the oldest (smallest) candidate timestamp.
    if (s.CachedPickShardIdx == InvalidShardIdx || weight > s.CachedPickWeight
        || (weight == s.CachedPickWeight && candidate < s.CachedPickCandidate)) {
        s.CachedPickShardIdx = shardIdx;
        s.CachedPickWeight = weight;
        s.CachedPickCandidate = candidate;
    }
}

void TTableInfo::InvalidateSplitMergePickCache(const TShardIdx& shardIdx) {
    if (TableSplitMergeState.CachedPickShardIdx == shardIdx) {
        TableSplitMergeState.CachedPickShardIdx = InvalidShardIdx;
    }
}

TShardIdx TTableInfo::PickMostDeferredPartition() {
    auto& tableState = TableSplitMergeState;

    // O(1) fast path: the cache is maintained incrementally by UpdateSplitMergePickCache /
    // InvalidateSplitMergePickCache and is exact as long as it validates against the current
    // per-shard state (weight and candidate unchanged, shard still deferred).
    if (tableState.CachedPickShardIdx != InvalidShardIdx) {
        const auto* h = PartitionSplitMergeStates.FindPtr(tableState.CachedPickShardIdx);
        if (h && tableState.DeferredShards.contains(tableState.CachedPickShardIdx)
            && h->DeferredWeight() == tableState.CachedPickWeight
            && h->OldestCandidate() == tableState.CachedPickCandidate) {
            return tableState.CachedPickShardIdx;
        }
        tableState.CachedPickShardIdx = InvalidShardIdx;
    }

    TShardIdx best = InvalidShardIdx;
    ui32 bestWeight = 0;
    TInstant bestCandidate;
    TVector<TShardIdx> stale;
    for (const auto& [shardIdx, wantsSplit] : tableState.DeferredShards) {
        const auto* h = PartitionSplitMergeStates.FindPtr(shardIdx);
        if (!h) {
            // No per-shard state: the entry is stale by definition; prune it so the table
            // cannot churn in the revisit queue forever (and the counts stay exact).
            stale.push_back(shardIdx);
            continue;
        }
        const ui32 weight = h->DeferredWeight();
        const TInstant candidate = h->OldestCandidate();
        // Most-deferred first; tie-broken by the oldest (smallest) candidate timestamp.
        if (best == InvalidShardIdx || weight > bestWeight
            || (weight == bestWeight && candidate < bestCandidate)) {
            best = shardIdx;
            bestWeight = weight;
            bestCandidate = candidate;
        }
    }
    if (!stale.empty()) {
        for (const TShardIdx& shardIdx : stale) {
            const auto it = tableState.DeferredShards.find(shardIdx);
            if (it == tableState.DeferredShards.end()) {
                continue;
            }
            if (it->second) {
                if (tableState.SplitDemandCount) {
                    --tableState.SplitDemandCount;
                }
            } else if (tableState.MergeDemandCount) {
                --tableState.MergeDemandCount;
            }
            tableState.DeferredShards.erase(it);
        }
        RecomputeOldestPendingCandidateAt();
    }
    if (best != InvalidShardIdx) {
        tableState.CachedPickShardIdx = best;
        tableState.CachedPickWeight = bestWeight;
        tableState.CachedPickCandidate = bestCandidate;
    }
    return best;
}

void TTableInfo::DropFromSplitMergeState(const TShardIdx& shardIdx) {
    auto& tableState = TableSplitMergeState;
    const auto it = tableState.DeferredShards.find(shardIdx);
    if (it == tableState.DeferredShards.end()) {
        return;
    }
    // Decrement exactly the count that was incremented on insert (stored direction).
    if (it->second) {
        if (tableState.SplitDemandCount) {
            --tableState.SplitDemandCount;
        }
    } else if (tableState.MergeDemandCount) {
        --tableState.MergeDemandCount;
    }
    tableState.DeferredShards.erase(it);
    InvalidateSplitMergePickCache(shardIdx);
    RecomputeOldestPendingCandidateAt();
}

void TTableInfo::RecomputeOldestPendingCandidateAt() {
    auto& tableState = TableSplitMergeState;
    if (tableState.DeferredShards.empty()) {
        tableState.OldestPendingCandidateAt = TInstant();
        return;
    }
    TInstant oldest;
    for (const auto& [shardIdx, wantsSplit] : tableState.DeferredShards) {
        const auto* h = PartitionSplitMergeStates.FindPtr(shardIdx);
        if (!h) {
            continue;
        }
        const TInstant& candidate = h->LastCandidate(wantsSplit);
        if (candidate && (!oldest || candidate < oldest)) {
            oldest = candidate;
        }
    }
    tableState.OldestPendingCandidateAt = oldest;
}

void TTableInfo::VerifyConsistency() const {
    // Describe caches are either empty or tile the partitioning exactly (the
    // chunk entry counts are the validity token of the lazy build). Always
    // enforced - O(chunks) with ~1000 entries per chunk, unlike the checks
    // below, and the describe correctness depends on it.
    auto chunkCountSum = [](const TVector<TDescribeChunk>& chunks) {
        ui64 total = 0;
        for (const auto& chunk : chunks) {
            total += chunk.Count;
        }
        return total;
    };
    Y_ABORT_UNLESS(
        PreserializedTablePartitionsChunks.empty()
        || chunkCountSum(PreserializedTablePartitionsChunks) == Partitions.size());
    Y_ABORT_UNLESS(
        PreserializedTablePartitionsNoKeysChunks.empty()
        || chunkCountSum(PreserializedTablePartitionsNoKeysChunks) == Partitions.size());
    Y_ABORT_UNLESS(
        PreserializedTableSplitBoundariesChunks.empty()
        || chunkCountSum(PreserializedTableSplitBoundariesChunks) + 1 == Partitions.size());
    Y_ABORT_UNLESS(
        PreserializedTablePartitionStatsElems.empty()
        || PreserializedTablePartitionStatsElems.size() == Partitions.size());

    // AppData is absent in lowlevel unit tests
    if (HasAppData() && !AppData()->FeatureFlags.GetEnableTablePartitionsConsistencyCheck()) {
        LastVerifyConsistencyTime = 0;
        return;
    }

    THPTimer cpuTimer;

    Y_ABORT_UNLESS(PartitionStore.size() == Partitions.size());
    Y_ABORT_UNLESS(Stats.PartitionStats.size() == Partitions.size());
    Y_ABORT_UNLESS(Stats.Aggregated.PartCount == Partitions.size());

    for (size_t i = 0; i < Partitions.size(); ++i) {
        const TTableShardInfo* p = Partitions[i];
        Y_ABORT_UNLESS(p);
        // Pointer must come from PartitionStore (same address).
        Y_ABORT_UNLESS(PartitionStore.FindPtr(p->ShardIdx) == p);
        Y_ABORT_UNLESS(Stats.PartitionStats.contains(p->ShardIdx));
        if (i + 1 < Partitions.size()) {
            Y_ABORT_UNLESS(!p->EndOfRange.empty());
        }
        // Position must reflect actual index in Partitions.
        Y_ABORT_UNLESS(p->Position == i);
    }

    // Split/merge history invariant: keys subset of live partitions (dies with the partition).
    for (const auto& [shardIdx, _] : PartitionSplitMergeStates) {
        Y_ABORT_UNLESS(Stats.PartitionStats.contains(shardIdx));
    }
    for (const auto& [shardIdx, _] : TableSplitMergeState.DeferredShards) {
        Y_ABORT_UNLESS(Stats.PartitionStats.contains(shardIdx));
    }

    Y_ABORT_UNLESS(CondEraseSchedule.IsValidHeap());

    if (IsTTLEnabled()) {
        // Each live shard is either waiting in CondEraseSchedule or currently
        // being erased (popped into InFlightCondErase by AddInFlightCondErase).
        Y_ABORT_UNLESS(CondEraseSchedule.Container().size() + InFlightCondErase.size() == Partitions.size());
        for (const auto* p : Partitions) {
            Y_ABORT_UNLESS(CondEraseSchedule.Contains(p->ShardIdx) || InFlightCondErase.contains(p->ShardIdx));
        }
    } else {
        Y_ABORT_UNLESS(CondEraseSchedule.Empty());
        Y_ABORT_UNLESS(InFlightCondErase.empty());
    }

    LastVerifyConsistencyTime = ui64(1e9 * cpuTimer.PassedReset());
}

void TTableAggregatedStats::RemoveShardStats(const TVector<TShardIdx>& keys, TInstant now) {
    auto saturating_sub = [](ui64& value, const ui64 delta) {
        value = ((value > delta) ? value - delta : 0);
    };
    ui64 removedCpu = 0;
    for (const TShardIdx& key : keys) {
        auto it = PartitionStats.find(key);
        if (it == PartitionStats.end()) {
            continue;
        }
        const TPartitionStats& s = it->second;
        saturating_sub(Aggregated.RowCount, s.RowCount);
        saturating_sub(Aggregated.DataSize, s.DataSize);
        saturating_sub(Aggregated.IndexSize, s.IndexSize);
        saturating_sub(Aggregated.ByKeyFilterSize, s.ByKeyFilterSize);
        for (const auto& [poolKind, poolStats] : s.StoragePoolsStats) {
            if (auto* agg = Aggregated.StoragePoolsStats.FindPtr(poolKind)) {
                saturating_sub(agg->DataSize, poolStats.DataSize);
                saturating_sub(agg->IndexSize, poolStats.IndexSize);
            }
        }
        saturating_sub(Aggregated.InFlightTxCount, s.InFlightTxCount);
        removedCpu += s.GetCurrentRawCpuUsage();
        saturating_sub(Aggregated.Memory, s.Memory);
        saturating_sub(Aggregated.Network, s.Network);
        saturating_sub(Aggregated.Storage, s.Storage);
        saturating_sub(Aggregated.ReadThroughput, s.ReadThroughput);
        saturating_sub(Aggregated.WriteThroughput, s.WriteThroughput);
        saturating_sub(Aggregated.ReadIops, s.ReadIops);
        saturating_sub(Aggregated.WriteIops, s.WriteIops);
        UpdatedStats.erase(key);
        PartitionStats.erase(key);
    }
    const ui64 newCpu = static_cast<ui64>(
        std::max<i64>(0, static_cast<i64>(Aggregated.GetCurrentRawCpuUsage()) - static_cast<i64>(removedCpu))
    );
    Aggregated.SetCurrentRawCpuUsage(newCpu, now);
}

void TTableInfo::UpdateShardStats(TDiskSpaceUsageDelta* diskSpaceUsageDelta, TShardIdx datashardIdx, const TPartitionStats& newStats, TInstant now) {
    if (Stats.UpdateShardStats(diskSpaceUsageDelta, datashardIdx, newStats, now)) {
        RenewShardStatsElems(datashardIdx);
    }
}

bool TTableAggregatedStats::UpdateShardStats(TDiskSpaceUsageDelta* diskSpaceUsageDelta, TShardIdx datashardIdx, const TPartitionStats& newStats, TInstant now) {
    auto found = PartitionStats.find(datashardIdx);
    // Ignore stats from unknown datashard (it could have been split)
    if (found == PartitionStats.end()) {
        return false;
    }

    TPartitionStats& oldStats = found->second;

    if (newStats.SeqNo <= oldStats.SeqNo) {
        // Ignore outdated message
        return false;
    }

    if (newStats.SeqNo.Generation > oldStats.SeqNo.Generation) {
        // Reset incremental counter baselines if tablet has restarted
        oldStats.ImmediateTxCompleted = 0;
        oldStats.PlannedTxCompleted = 0;
        oldStats.TxRejectedByOverload = 0;
        oldStats.TxRejectedBySpace = 0;
        oldStats.RowUpdates = 0;
        oldStats.RowDeletes = 0;
        oldStats.RowReads = 0;
        oldStats.RangeReads = 0;
        oldStats.RangeReadRows = 0;
    }

    // disk space related stuff
    // first, total space aggregation
    {
        TStoragePoolStatsDelta delta{
            .DataSize = (static_cast<i64>(newStats.DataSize) - static_cast<i64>(oldStats.DataSize)),
            .IndexSize = (static_cast<i64>(newStats.IndexSize) - static_cast<i64>(oldStats.IndexSize)),
        };
        diskSpaceUsageDelta->emplace_back(TString(), delta);
        Aggregated.DataSize += delta.DataSize;
        Aggregated.IndexSize += delta.IndexSize;
    }

    Aggregated.SmallBlobsVolumeBytes = std::max<i64>(
        0, static_cast<i64>(Aggregated.SmallBlobsVolumeBytes) + (static_cast<i64>(newStats.SmallBlobsVolumeBytes) - static_cast<i64>(oldStats.SmallBlobsVolumeBytes)));
    Aggregated.SmallBlobsCount = std::max<i64>(
        0, static_cast<i64>(Aggregated.SmallBlobsCount) + (static_cast<i64>(newStats.SmallBlobsCount) - static_cast<i64>(oldStats.SmallBlobsCount)));

    // second, aggregation of space separated by storage pool kinds
    for (const auto& [poolKind, newStoragePoolStats] : newStats.StoragePoolsStats) {
        const auto* oldStoragePoolStats = oldStats.StoragePoolsStats.FindPtr(poolKind);
        // Missing old stats for a particular storage pool are interpreted as if this data
        // has just been written to the datashard and we need to increment the aggregate by the entire new stats' sizes.
        TStoragePoolStatsDelta delta{
            .DataSize = (static_cast<i64>(newStoragePoolStats.DataSize) - (oldStoragePoolStats ? static_cast<i64>(oldStoragePoolStats->DataSize) : 0)),
            .IndexSize = (static_cast<i64>(newStoragePoolStats.IndexSize) - (oldStoragePoolStats ? static_cast<i64>(oldStoragePoolStats->IndexSize) : 0)),
        };
        diskSpaceUsageDelta->emplace_back(poolKind, delta);
    }
    for (const auto& [poolKind, oldStoragePoolStats] : oldStats.StoragePoolsStats) {
        if (const auto* newStoragePoolStats = newStats.StoragePoolsStats.FindPtr(poolKind);
            !newStoragePoolStats
        ) {
            // Missing new stats for a particular storage pool are interpreted as if this data
            // has been removed from the datashard and we need to subtract the old stats' sizes from the aggregate.
            TStoragePoolStatsDelta delta{
                .DataSize = -static_cast<i64>(oldStoragePoolStats.DataSize),
                .IndexSize = -static_cast<i64>(oldStoragePoolStats.IndexSize),
            };
            diskSpaceUsageDelta->emplace_back(poolKind, delta);
        }
    }
    // from index 1 onwards (as index 0 holds total space delta)
    for (size_t i = 1; i < diskSpaceUsageDelta->size(); ++i) {
        const auto& [poolKind, delta] = (*diskSpaceUsageDelta)[i];
        auto& r = Aggregated.StoragePoolsStats[poolKind];
        r.DataSize += delta.DataSize;
        r.IndexSize += delta.IndexSize;
    }

    Aggregated.RowCount += (newStats.RowCount - oldStats.RowCount);
    Aggregated.ByKeyFilterSize += (newStats.ByKeyFilterSize - oldStats.ByKeyFilterSize);
    Aggregated.LastAccessTime = Max(Aggregated.LastAccessTime, newStats.LastAccessTime);
    Aggregated.LastUpdateTime = Max(Aggregated.LastUpdateTime, newStats.LastUpdateTime);
    Aggregated.ImmediateTxCompleted += (newStats.ImmediateTxCompleted - oldStats.ImmediateTxCompleted);
    Aggregated.PlannedTxCompleted += (newStats.PlannedTxCompleted - oldStats.PlannedTxCompleted);
    Aggregated.TxRejectedByOverload += (newStats.TxRejectedByOverload - oldStats.TxRejectedByOverload);
    Aggregated.TxRejectedBySpace += (newStats.TxRejectedBySpace - oldStats.TxRejectedBySpace);
    Aggregated.InFlightTxCount += (newStats.InFlightTxCount - oldStats.InFlightTxCount);

    Aggregated.RowUpdates += (newStats.RowUpdates - oldStats.RowUpdates);
    Aggregated.RowDeletes += (newStats.RowDeletes - oldStats.RowDeletes);
    Aggregated.RowReads += (newStats.RowReads - oldStats.RowReads);
    Aggregated.RangeReads += (newStats.RangeReads - oldStats.RangeReads);
    Aggregated.RangeReadRows += (newStats.RangeReadRows - oldStats.RangeReadRows);

    i64 cpuUsageDelta = newStats.GetCurrentRawCpuUsage() - oldStats.GetCurrentRawCpuUsage();
    i64 prevCpuUsage = Aggregated.GetCurrentRawCpuUsage();
    ui64 newAggregatedCpuUsage = std::max<i64>(0, prevCpuUsage + cpuUsageDelta);
    Aggregated.SetCurrentRawCpuUsage(newAggregatedCpuUsage, now);
    Aggregated.Memory += (newStats.Memory - oldStats.Memory);
    Aggregated.Network += (newStats.Network - oldStats.Network);
    Aggregated.Storage += (newStats.Storage - oldStats.Storage);
    Aggregated.ReadThroughput += (newStats.ReadThroughput - oldStats.ReadThroughput);
    Aggregated.WriteThroughput += (newStats.WriteThroughput - oldStats.WriteThroughput);
    Aggregated.ReadIops += (newStats.ReadIops - oldStats.ReadIops);
    Aggregated.WriteIops += (newStats.WriteIops - oldStats.WriteIops);

    Aggregated.LocksAcquired += (newStats.LocksAcquired - oldStats.LocksAcquired);
    Aggregated.LocksWholeShard += (newStats.LocksWholeShard - oldStats.LocksWholeShard);
    Aggregated.LocksBroken += (newStats.LocksBroken - oldStats.LocksBroken);

    // NOTE: Updating the CPU usage buckets is essentially taking the maximum
    //       of the latest update time for each bucket. Thus, updating new -> old
    //       and old -> new are equivalent: the result is the same.
    const auto oldTopCpuUsage = oldStats.TopCpuUsage;
    oldStats = newStats;
    oldStats.TopCpuUsage.Update(oldTopCpuUsage); // The left is new stats now!

    PartitionStatsUpdated++;

    // Rescan stats for aggregations only once in a while
    if (PartitionStatsUpdated >= PartitionStats.size()) {
        PartitionStatsUpdated = 0;
        Aggregated.TxCompleteLag = TDuration();
        for (const auto& ps : PartitionStats) {
            Aggregated.TxCompleteLag = Max(Aggregated.TxCompleteLag, ps.second.TxCompleteLag);
        }
    }

    UpdatedStats.insert(datashardIdx);

    return true;
}

void TTableInfo::UpdateShardStatsForFollower(
    ui64 followerId,
    const TShardIdx& shardIdx,
    const TPartitionStats& newStats
) {
    // No renewal: followers update only TopCpuUsage, which is not serialized
    // into the elements. Leader reports (UpdateShardStats) renew eagerly.
    Stats.UpdateShardStatsForFollower(followerId, shardIdx, newStats);
}

void TTableAggregatedStats::UpdateShardStatsForFollower(
    ui64 /* followerId */,
    const TShardIdx& shardIdx,
    const TPartitionStats& newStats
) {
    // Find the statistics record for the given partition
    const auto statsIt = PartitionStats.find(shardIdx);

    if (statsIt == PartitionStats.end()) {
        return;
    }

    TPartitionStats& oldStats = statsIt->second;

    // Ignore messages coming from older generations of the given partition
    //
    // NOTE: Each EvPeriodicTableStats message contains two fields, which help
    //       identify and filter old/stale messages: the generation and the round.
    //       The generation is updated every time the partition is relocated
    //       (comes from the state storage) and the round is incremented for
    //       every message sent (comes from the DataShard actor memory).
    //       Comparing the round requires keeping track of the round field
    //       received from every follower. This is both too hard and too expensive.
    //       For the purposes of tracking statistics from followers, it is sufficient
    //       to compare only the generation (and ignore the round) - it is compared
    //       to the generation that came from the most recent EvPeriodicTableStats
    //       message from the leader for the given partition.
    if (newStats.SeqNo.Generation < oldStats.SeqNo.Generation) {
        return;
    }

    // Update only the top CPU usage and ignore the rest of the statistics
    //
    // NOTE: See the comment for the TPartitionStats.TopCpuUsage field
    //       for the reasons why this is sufficient
    oldStats.TopCpuUsage.Update(newStats.TopCpuUsage); // The left is new stats now!
}

void TTableInfo::RenewShardStatsElems(const TShardIdx& shardIdx) {
    // Wrong size = stale cache; the next describe rebuilds lazily.
    if (PreserializedTablePartitionStatsElems.size() != Partitions.size()) {
        return;
    }
    const auto* shard = PartitionStore.FindPtr(shardIdx);
    if (!shard) {
        return;
    }
    const auto* stats = Stats.PartitionStats.FindPtr(shardIdx);
    // lvalue fallback: a ternary with a prvalue arm would copy *stats
    static const TPartitionStats emptyStats;
    const TPartitionStats& s = stats ? *stats : emptyStats;
    TShardStatsElems& elems = PreserializedTablePartitionStatsElems[shard->Position];
    // Entries are [tag + len + payload] wire forms of one repeated-field
    // element, built via a one-element wrapper serialization (see BuildTableDescribe).
    // Built into locals and assigned together: a failed serialization must
    // never leave a half-built slot (BuildTableDescribe rebuilds those).
    NKikimrSchemeOp::TPathDescription wrap;
    TString statsEntry, metricsEntry;
    FillTableStats(wrap.AddTablePartitionStats(), s);
    Y_PROTOBUF_SUPPRESS_NODISCARD wrap.SerializeToString(&statsEntry);
    wrap.Clear();
    FillTableMetrics(wrap.AddTablePartitionMetrics(), s);
    Y_PROTOBUF_SUPPRESS_NODISCARD wrap.SerializeToString(&metricsEntry);
    elems.Stats = std::move(statsEntry);
    elems.Metrics = std::move(metricsEntry);
}

void TAggregatedStats::UpdateTableStats(TShardIdx shardIdx, const TPathId& pathId, const TPartitionStats& newStats, TInstant now) {
    auto& tableStats = TableStats[pathId];
    tableStats.PartitionStats[shardIdx]; // insert if none
    TDiskSpaceUsageDelta unused;
    tableStats.UpdateShardStats(&unused, shardIdx, newStats, now);
}

void TTableInfo::RegisterSplitMergeOp(TOperationId opId, const TTxState& txState) {
    Y_ENSURE(txState.TxType == TTxState::TxSplitTablePartition || txState.TxType == TTxState::TxMergeTablePartition);
    Y_ENSURE(txState.SplitDescription);

    if (SplitOpsInFlight.empty()) {
        Y_ENSURE(Partitions.size() == ExpectedPartitionCount,
                   "info "
                       << "ExpectedPartitionCount: " << ExpectedPartitionCount
                       << " Partitions.size(): " << Partitions.size());
    }

    if (txState.State < TTxState::NotifyPartitioningChanged) {
        ui64 srcCount = txState.SplitDescription->SourceRangesSize();
        ui64 dstCount = txState.SplitDescription->DestinationRangesSize();
        ExpectedPartitionCount += dstCount;
        ExpectedPartitionCount -= srcCount;
    }

    Y_ENSURE(!SplitOpsInFlight.contains(opId));
    SplitOpsInFlight.emplace(opId);
    ShardsInSplitMergeByOpId.emplace(opId, TVector<TShardIdx>());

    for (const auto& shardInfo: txState.Shards) {
        ShardsInSplitMergeByShards.emplace(shardInfo.Idx, opId);
        ShardsInSplitMergeByOpId.at(opId).push_back(shardInfo.Idx);
    }
}

bool TTableInfo::IsShardInSplitMergeOp(TShardIdx idx) const {
    if (ShardsInSplitMergeByShards.contains(idx)) {
        TOperationId opId = ShardsInSplitMergeByShards.at(idx);
        Y_ENSURE(ShardsInSplitMergeByOpId.contains(opId));
        Y_ENSURE(SplitOpsInFlight.contains(opId));
    }

    return ShardsInSplitMergeByShards.contains(idx);
}


void TTableInfo::AbortSplitMergeOp(TOperationId opId) {
    Y_ENSURE(SplitOpsInFlight.contains(opId));
    for (const auto& shardIdx: ShardsInSplitMergeByOpId.at(opId)) {
        ShardsInSplitMergeByShards.erase(shardIdx);
    }
    ShardsInSplitMergeByOpId.erase(opId);
    SplitOpsInFlight.erase(opId);
}

void TTableInfo::FinishSplitMergeOp(TOperationId opId) {
    AbortSplitMergeOp(opId);

    if (SplitOpsInFlight.empty()) {
        Y_ENSURE(Partitions.size() == ExpectedPartitionCount,
                   "info "
                       << "ExpectedPartitionCount: " << ExpectedPartitionCount
                       << " Partitions.size(): " << Partitions.size());
    }
}



bool TTableInfo::TryAddShardToMerge(const TSplitSettings& splitSettings,
                                    const TForceShardSplitSettings& forceShardSplitSettings,
                                    TShardIdx shardIdx, TVector<TShardIdx>& shardsToMerge,
                                    THashSet<TTabletId>& partOwners, ui64& totalSize, float& totalLoad,
                                    float cpuUsageThreshold, const TTableInfo* mainTableForIndex,
                                    TInstant now,
                                    TString& reason, bool& mergeByLoad) const
{
    if (ExpectedPartitionCount + 1 - shardsToMerge.size() <= GetMinPartitionsCount()) {
        return false;
    }

    if (IsShardInSplitMergeOp(shardIdx)) {
        return false;
    }

    const TPartitionStats* stats = Stats.PartitionStats.FindPtr(shardIdx);

    if (!stats) {
        return false;
    }

    if (stats->ShardState != NKikimrTxDataShard::Ready) {
        return false;
    }

    if (stats->PartOwners.empty()) {
        return false;
    }

    // We don't want to merge shards that have borrowed non-compacted data
    if (stats->HasBorrowedData)
        return false;

    bool canMerge = false;

    // Check if we can try merging by size
    const auto sizeToMerge = GetSizeToMerge(forceShardSplitSettings);
    if (IsMergeBySizeEnabled(forceShardSplitSettings) && stats->DataSize + totalSize <= sizeToMerge) {
        reason = TStringBuilder() << "merge by size ("
            << "shardSize: " << stats->DataSize << ")";
        mergeByLoad = false;
        canMerge = true;
    }

    // Check if we can try merging by load
    TDuration minUptime = TDuration::Seconds(splitSettings.MergeByLoadMinUptimeSec);
    bool canMergeByLoad = IsMergeByLoadEnabled(mainTableForIndex);
    if (!canMerge && canMergeByLoad && stats->StartTime && stats->StartTime + minUptime < now) {
        reason = "merge by load";
        mergeByLoad = true;
        canMerge = true;
    }

    if (!canMerge)
        return false;

    // Check that total size doesn't exceed the limits
    if (IsSplitBySizeEnabled(forceShardSplitSettings) && stats->DataSize + totalSize >= GetShardSizeToSplit(forceShardSplitSettings)*0.9) {
        return false;
    }

    // Calculate shard load based on historical data
    const TDuration loadDuration = TDuration::Seconds(splitSettings.MergeByLoadMinLowLoadDurationSec);
    const float shardLoad = 0.01 * stats->GetLatestMaxCpuUsagePercent(now - loadDuration);

    // Check that total load doesn't exceed the limits
    if (canMergeByLoad) {
        if (shardLoad + totalLoad > cpuUsageThreshold) {
            return false;
        }

        reason = TStringBuilder() << "merge by load ("
            << "shardLoad: " << shardLoad << ")";
    }

    // Merged shards must not have borrowed parts from the same original tablet
    // because this will break part ref-counting
    for (auto tabletId : stats->PartOwners) {
        if (partOwners.contains(tabletId))
            return false;
    }

    shardsToMerge.push_back(shardIdx);
    totalSize += stats->DataSize;
    totalLoad += shardLoad;
    partOwners.insert(stats->PartOwners.begin(), stats->PartOwners.end());

    return true;
}

bool TTableInfo::CheckCanMergePartitions(const TSplitSettings& splitSettings,
                                         const TForceShardSplitSettings& forceShardSplitSettings,
                                         TShardIdx shardIdx, const TTabletId& tabletId,
                                         TVector<TShardIdx>& shardsToMerge, const TTableInfo* mainTableForIndex,
                                         TInstant now,
                                         TString& reason, bool& mergeByLoad) const
{
    // Don't split/merge backup tables
    if (IsBackup) {
        return false;
    }

    // Don't split/merge restore tables
    if (IsRestore) {
        return false;
    }

    // Ignore stats from unknown datashard (it could have been split)
    if (!Stats.PartitionStats.contains(shardIdx)) {
        return false;
    }

    if (Partitions.size() <= GetMinPartitionsCount()) {
        return false;
    }

    const TTableShardInfo* partitionInfo = PartitionStore.FindPtr(shardIdx);
    if (!partitionInfo) {
        return false;
    }
    const i64 partitionIdx = static_cast<i64>(partitionInfo->Position);

    shardsToMerge.clear();
    ui64 totalSize = 0;
    float totalLoad = 0;
    const auto settings = GetEffectiveSplitByLoadSettings(mainTableForIndex);
    const i64 cpuPercentageThreshold = settings.GetCpuPercentageThreshold();
    const float cpuUsageThreshold = 0.01 * (cpuPercentageThreshold ? cpuPercentageThreshold : (i64)splitSettings.FastSplitCpuPercentageThreshold);
    const float cpuMergeThreshold = 0.7 * cpuUsageThreshold;

    THashSet<TTabletId> partOwners;
    TString shardMergeReason;
    bool shardMergeByLoad = false;

    // Make sure we can actually merge current shard first
    if (!TryAddShardToMerge(splitSettings, forceShardSplitSettings, shardIdx, shardsToMerge, partOwners, totalSize, totalLoad, cpuMergeThreshold, mainTableForIndex, now, shardMergeReason, shardMergeByLoad)) {
        return false;
    }
    // The threshold-cross reason of the whole merge wave follows its first shard.
    mergeByLoad = shardMergeByLoad;

    reason = TStringBuilder() << "shard with tabletId: " << tabletId
        << " " << shardMergeReason;

    // The merge-group width is ICB-configurable (`MaxShardsToMerge`): the
    // byte caps sum shard sizes, not shard counts, and cannot bound a stretch
    // of empty or near-empty shards.
    const ui64 maxShardsToMerge = splitSettings.MaxShardsToMerge;
    bool widthCapped = false;

    for (i64 pi = partitionIdx - 1; pi >= 0; --pi) {
        if (shardsToMerge.size() >= maxShardsToMerge) {
            widthCapped = true;
            break;
        }
        if (!TryAddShardToMerge(splitSettings, forceShardSplitSettings, GetPartitions()[pi]->ShardIdx, shardsToMerge, partOwners, totalSize, totalLoad, cpuMergeThreshold, mainTableForIndex, now, shardMergeReason, shardMergeByLoad)) {
            break;
        }
    }
    // make shardsToMerge ordered by partition index
    Reverse(shardsToMerge.begin(), shardsToMerge.end());

    for (ui64 pi = partitionIdx + 1; pi < GetPartitions().size(); ++pi) {
        if (shardsToMerge.size() >= maxShardsToMerge) {
            widthCapped = true;
            break;
        }
        if (!TryAddShardToMerge(splitSettings, forceShardSplitSettings, GetPartitions()[pi]->ShardIdx, shardsToMerge, partOwners, totalSize, totalLoad, cpuMergeThreshold, mainTableForIndex, now, shardMergeReason, shardMergeByLoad)) {
            break;
        }
    }

    reason += TStringBuilder()
        << ", shardToMergeCount: " << shardsToMerge.size()
        << ", totalSize: " << totalSize
        << ", sizeToMerge: " << GetSizeToMerge(forceShardSplitSettings)
        << ", totalLoad: " << totalLoad
        << ", loadThreshold: " << cpuMergeThreshold;
    if (widthCapped) {
        reason += ", width-capped";
    }

    return shardsToMerge.size() > 1;
}

bool TTableInfo::CheckSplitByLoad(
    const TSplitSettings& splitSettings,
    const TShardIdx& shardIdx,
    ui64 currentCpuUsage,
    const TTableInfo* mainTableForIndex,
    TString& reason
) const {
    // Don't split/merge backup tables
    if (IsBackup) {
        reason = "IsBackup";
        return false;
    }

    // Don't split/merge restore tables
    if (IsRestore) {
        reason = "IsRestore";
        return false;
    }

    if (!splitSettings.SplitByLoadEnabled) {
        reason = "SplitByLoadDisabled";
        return false;
    }

    // Ignore stats from unknown datashard (it could have been split)
    const auto* stats = Stats.PartitionStats.FindPtr(shardIdx);
    if (!stats) {
        reason = "UnknownDataShard";
        return false;
    }

    if (!IsSplitByLoadEnabled(mainTableForIndex)) {
        reason = "SplitByLoadNotEnabledForTable";
        return false;
    }

    // A shard can be overloaded by heavy reads of non-existing keys.
    // So we want to be able to split it even if it has no data.
    const ui64 MIN_ROWS_FOR_SPLIT_BY_LOAD = 0;
    const ui64 MIN_SIZE_FOR_SPLIT_BY_LOAD = 0;

    const auto& policy = PartitionConfig().GetPartitioningPolicy();

    const auto settings = GetEffectiveSplitByLoadSettings(mainTableForIndex);
    const i64 cpuPercentage = settings.GetCpuPercentageThreshold();
    const float cpuUsageThreshold = 0.01 * (cpuPercentage ? cpuPercentage : (i64)splitSettings.FastSplitCpuPercentageThreshold);

    ui64 maxShards = policy.GetMaxPartitionsCount();
    if (maxShards == 0) {
        if (mainTableForIndex) {
            // For index table maxShards defaults to a number of partitions of its main table
            maxShards = mainTableForIndex->GetPartitions().size();
        } else {
            // Don't want to trigger "too many shards" or "too many readsets" errors
            maxShards = splitSettings.SplitByLoadMaxShardsDefault;
        }
    }

    // NOTE: Do not suggest splitting-by-load, if the expected number of partitions
    //       (taking into account all in-flight split operations) already exceeds
    //       the overall limit on the number of partitions. Using the maximum
    //       between the current partition count and the expected partition count
    //       prevents splitting-by-load when there are some in-flight merge
    //       operations (which reduce the expected partition count).
    const ui64 effectiveShardCount = Max(ExpectedPartitionCount, Stats.PartitionStats.size());

    if (stats->RowCount < MIN_ROWS_FOR_SPLIT_BY_LOAD ||
        stats->DataSize < MIN_SIZE_FOR_SPLIT_BY_LOAD ||
        effectiveShardCount >= maxShards ||
        currentCpuUsage < cpuUsageThreshold * 1000000)
    {
        reason = TStringBuilder() << "ConditionsNotMet"
            << " rowCount: " << stats->RowCount << " minRowCount: " << MIN_ROWS_FOR_SPLIT_BY_LOAD
            << " shardSize: " << stats->DataSize << " minShardSize: " << MIN_SIZE_FOR_SPLIT_BY_LOAD
            << " shardCount: " << Stats.PartitionStats.size()
            << " expectedShardCount: " << ExpectedPartitionCount << " maxShardCount: " << maxShards
            << " cpuUsage: " << currentCpuUsage
            << " cpuUsageThreshold: " << static_cast<ui64>(cpuUsageThreshold * 1000000);
        return false;
    }

    reason = TStringBuilder() << "split by load ("
        << "rowCount: " << stats->RowCount << ", "
        << "minRowCount: " << MIN_ROWS_FOR_SPLIT_BY_LOAD << ", "
        << "shardSize: " << stats->DataSize << ", "
        << "minShardSize: " << MIN_SIZE_FOR_SPLIT_BY_LOAD << ", "
        << "shardCount: " << Stats.PartitionStats.size() << ", "
        << "expectedShardCount: " << ExpectedPartitionCount << ", "
        << "maxShardCount: " << maxShards << ", "
        << "cpuUsage: " << currentCpuUsage << ", "
        << "cpuUsageThreshold: " << static_cast<ui64>(cpuUsageThreshold * 1000000) << ")";

    return true;
}

TChannelsMapping GetPoolsMapping(const TChannelsBindings& bindings) {
    TChannelsMapping mapping;
    for (const auto& bind : bindings) {
        mapping.emplace_back(bind.GetStoragePoolName());
    }
    return mapping;
}

TString TExportInfo::ToString() const {
    return TStringBuilder() << "{"
        << " Id: " << Id
        << " Uid: '" << Uid << "'"
        << " Kind: " << Kind
        << " DomainPathId: " << DomainPathId
        << " ExportPathId: " << ExportPathId
        << " UserSID: '" << UserSID << "'"
        << " PeerName: '" << PeerName << "'"
        << " State: " << State
        << " WaitTxId: " << WaitTxId
        << " Issue: '" << Issue << "'"
        << " Items: " << Items.size()
        << " PendingItems: " << PendingItems.size()
        << " PendingDropItems: " << PendingDropItems.size()
    << " }";
}

TString TExportInfo::TItem::ToString(ui32 idx) const {
    return TStringBuilder() << "{"
        << " Idx: " << idx
        << " SourcePathName: '" << SourcePathName << "'"
        << " SourcePathId: " << SourcePathId
        << " SourcePathType: " << SourcePathType
        << " State: " << State
        << " SubState: " << SubState
        << " WaitTxId: " << WaitTxId
        << " Issue: '" << Issue << "'"
    << " }";
}

bool TExportInfo::TItem::IsDone(const TExportInfo::TItem& item) {
    return item.State == EState::Done;
}

bool TExportInfo::TItem::IsDropped(const TExportInfo::TItem& item) {
    return item.State == EState::Dropped;
}

bool TExportInfo::AllItemsAreDropped() const {
    return AllOf(Items, &TExportInfo::TItem::IsDropped);
}

void TExportInfo::AddNotifySubscriber(const TActorId &actorId) {
    Y_ENSURE(!IsFinished());
    Subscribers.insert(actorId);
}

TString TImportInfo::ToString() const {
    return TStringBuilder() << "{"
        << " Id: " << Id
        << " Uid: '" << Uid << "'"
        << " Kind: " << Kind
        << " DomainPathId: " << DomainPathId
        << " UserSID: '" << UserSID << "'"
        << " State: " << State
        << " Issue: '" << Issue << "'"
        << " Items: " << Items.size()
    << " }";
}

TString TImportInfo::TItem::ToString(ui32 idx) const {
    return TStringBuilder() << "{"
        << " Idx: " << idx
        << " DstPathName: '" << DstPathName << "'"
        << " DstPathId: " << DstPathId
        << " State: " << State
        << " SubState: " << SubState
        << " WaitTxId: " << WaitTxId
        << " SrcPath: " << SrcPath
        << " SrcPrefix: " << SrcPrefix
        << " Issue: '" << Issue << "'"
    << " }";
}

bool TImportInfo::TItem::IsDone(const TImportInfo::TItem& item) {
    return item.State == EState::Done;
}

bool TImportInfo::IsFinished() const {
    return State == EState::Done || State == EState::Cancelled;
}

void TImportInfo::AddNotifySubscriber(const TActorId &actorId) {
    Y_ENSURE(!IsFinished());
    Subscribers.insert(actorId);
}

bool TImportInfo::CompileExcludeRegexps(TString& errorDescription) {
    if (!ExcludeRegexps) {
        try {
            Visit([this](const auto& settings) {
                ExcludeRegexps = NBackup::CombineRegexps(settings.exclude_regexps());
            });
        } catch (const std::exception& ex) {
            errorDescription = TStringBuilder() << "Invalid regexp: " << ex.what();
            return false;
        }
    }
    return true;
}

bool TImportInfo::IsExcludedFromImport(const TString& path) const {
    Y_ENSURE(ExcludeRegexps.Defined());
    for (const TRegExMatch& regexp : *ExcludeRegexps) {
        if (regexp.Match(path.c_str())) {
            return true;
        }
    }
    return false;
}

TColumnFamiliesMerger::TColumnFamiliesMerger(NKikimrSchemeOp::TPartitionConfig &container, ui32 lastReservedId)
    : Container(container)
    , DeduplicationById(TPartitionConfigMerger::DeduplicateColumnFamiliesById(Container))
    , NextAutogenId(lastReservedId)
{
    IdByName["default"] = 0;

    // we trust in Container data
    for (const auto& family : Container.GetColumnFamilies()) {
        if (family.GetName()) { // ignore name "", some families don't have a name
            NameByIds.emplace(family.GetId(), family.GetName());
            IdByName.emplace(family.GetName(), family.GetId());
        }
        NextAutogenId = Max(NextAutogenId, family.GetId());
    }
}

bool TColumnFamiliesMerger::Has(ui32 familyId) const {
    return DeduplicationById.contains(familyId);
}

NKikimrSchemeOp::TFamilyDescription *TColumnFamiliesMerger::Get(ui32 familyId, TString &errDescr) {
    if (!Has(familyId)) {
        errDescr = TStringBuilder()
            << "Column family with id " << familyId << " is not present"
            << ", auto generation new column family is allowed only by name in column description";
        return nullptr;
    }

    auto& dstFamily = TPartitionConfigMerger::MutableColumnFamilyById(Container, DeduplicationById, familyId);

    return &dstFamily;
}

NKikimrSchemeOp::TFamilyDescription *TColumnFamiliesMerger::AddOrGet(ui32 familyId, TString &errDescr) {
    if (NameByIds.contains(familyId)) {
        return AddOrGet(familyId, NameByIds.at(familyId), errDescr);
    }

    auto& dstFamily = TPartitionConfigMerger::MutableColumnFamilyById(Container, DeduplicationById, familyId);
    return &dstFamily;
}

NKikimrSchemeOp::TFamilyDescription *TColumnFamiliesMerger::Get(const TString &familyName, TString &errDescr) {
    const auto& canonicFamilyName = CanonizeName(familyName);

    if (IdByName.contains(canonicFamilyName)) {
        return Get(IdByName.at(canonicFamilyName), canonicFamilyName, errDescr);
    }

    errDescr = TStringBuilder() << "Column family with name " << familyName << " is not present";

    return nullptr;
}

NKikimrSchemeOp::TFamilyDescription *TColumnFamiliesMerger::AddOrGet(const TString &familyName, TString &errDescr) {
    const auto& canonicFamilyName = CanonizeName(familyName);

    if (IdByName.contains(canonicFamilyName)) {
        return AddOrGet(IdByName.at(canonicFamilyName), canonicFamilyName, errDescr);
    }

    // generate id
    if (NextAutogenId >= MAX_AUTOGENERATED_FAMILY_ID) {
        errDescr = TStringBuilder()
                << "Column family id overflow at adding column family with name " << familyName;
        return nullptr;
    }

    return AddOrGet(++NextAutogenId, canonicFamilyName, errDescr);
}

NKikimrSchemeOp::TFamilyDescription *TColumnFamiliesMerger::Get(ui32 familyId, const TString &familyName, TString &errDescr) {
    const auto& canonicFamilyName = CanonizeName(familyName);

    if (IdByName.contains(canonicFamilyName) && IdByName.at(canonicFamilyName) != familyId) {
        errDescr = TStringBuilder()
            << "at the request column family has Id " << familyId << " and name " << familyName
            << ", but table already has the column family with name " << canonicFamilyName << " and different Id " << IdByName.at(canonicFamilyName);
        return nullptr;
    }

    if (NameByIds.contains(familyId) && NameByIds.at(familyId) != canonicFamilyName) {
        errDescr = TStringBuilder()
            << "at the request column family has Id " << familyId << " and name " << familyName
            << ", but table already has the column family with Id " << familyId << " and different name " << NameByIds.at(familyId);
        return nullptr;
    }

    return Get(familyId, errDescr);
}

NKikimrSchemeOp::TFamilyDescription *TColumnFamiliesMerger::AddOrGet(ui32 familyId, const TString &familyName, TString &errDescr) {
    const auto& canonicFamilyName = CanonizeName(familyName);

    if (IdByName.contains(canonicFamilyName) && IdByName.at(canonicFamilyName) != familyId) {
        errDescr = TStringBuilder()
            << "at the request column family has Id " << familyId << " and name " << familyName
            << ", but table already has the column family with name " << canonicFamilyName << " and different Id " << IdByName.at(canonicFamilyName);
        return nullptr;
    }

    if (NameByIds.contains(familyId) && NameByIds.at(familyId) != canonicFamilyName) {
        errDescr = TStringBuilder()
            << "at the request column family has Id " << familyId << " and name " << familyName
            << ", but table already has the column family with Id " << familyId << " and different name " << NameByIds.at(familyId);
        return nullptr;
    }

    auto& dstFamily = TPartitionConfigMerger::MutableColumnFamilyById(Container, DeduplicationById, familyId);

    if (!dstFamily.HasName()) {
        dstFamily.SetName(canonicFamilyName);
    }

    NameByIds[familyId] = canonicFamilyName;
    IdByName[canonicFamilyName] = familyId;

    return &dstFamily;
}

const TString &TColumnFamiliesMerger::CanonizeName(const TString &familyName) {
    static const TString defName = "default";

    if (!familyName) {
        return defName;
    }

    return familyName;
}

void TTopicTabletInfo::TKeyRange::SerializeToProto(NKikimrPQ::TPartitionKeyRange& proto) const {
    if (FromBound) {
        proto.SetFromBound(*FromBound);
    }

    if (ToBound) {
        proto.SetToBound(*ToBound);
    }
}

void TTopicTabletInfo::TKeyRange::DeserializeFromProto(const NKikimrPQ::TPartitionKeyRange& proto) {
    if (proto.HasFromBound()) {
        FromBound = proto.GetFromBound();
    }

    if (proto.HasToBound()) {
        ToBound = proto.GetToBound();
    }
}

bool TTopicInfo::FillKeySchema(const NKikimrPQ::TPQTabletConfig& tabletConfig, TString& error) {
    KeySchema.clear();
    KeySchema.reserve(tabletConfig.PartitionKeySchemaSize());

    for (const auto& component : tabletConfig.GetPartitionKeySchema()) {
        auto typeId = component.GetTypeId();
        if (!NScheme::NTypeIds::IsYqlType(typeId) && typeId != NScheme::NTypeIds::Pg) {
            error = TStringBuilder() << "TypeId is not supported"
                << ": typeId# " << typeId
                << ", component# " << component.GetName();
            return false;
        }
        auto typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(typeId,
                component.HasTypeInfo() ? &component.GetTypeInfo() : nullptr);
        KeySchema.push_back(typeInfoMod.TypeInfo);
    }

    return true;
}

bool TTopicInfo::FillKeySchema(const TString& tabletConfig) {
    NKikimrPQ::TPQTabletConfig proto;
    if (!proto.ParseFromString(tabletConfig)) {
        return false;
    }

    TString unused;
    return FillKeySchema(proto, unused);
}

TSequenceInfo::TSequenceInfo(
        ui64 alterVersion,
        NKikimrSchemeOp::TSequenceDescription&& description,
        NKikimrSchemeOp::TSequenceSharding&& sharding)
    : AlterVersion(alterVersion)
    , Description(std::move(description))
    , Sharding(std::move(sharding))
{
    // TODO: extract necessary info
}

bool TSequenceInfo::ValidateCreate(const NKikimrSchemeOp::TSequenceDescription& p, TString& err) {
    if (p.HasPathId() || p.HasVersion() || p.HasSequenceShard()) {
        err = "CreateSequence does not allow internal fields to be specified";
        return false;
    }

    i64 increment = p.HasIncrement() ? p.GetIncrement() : 1;
    if (increment == 0) {
        err = "CreateSequence requires Increment != 0";
        return false;
    }

    i64 minValue, maxValue, startValue;
    if (increment > 0) {
        minValue = p.HasMinValue() ? p.GetMinValue() : 1;
        maxValue = p.HasMaxValue() ? p.GetMaxValue() : Max<i64>();
        startValue = p.HasStartValue() ? p.GetStartValue() : minValue;
    } else {
        minValue = p.HasMinValue() ? p.GetMinValue() : Min<i64>();
        maxValue = p.HasMaxValue() ? p.GetMaxValue() : -1;
        startValue = p.HasStartValue() ? p.GetStartValue() : maxValue;
    }

    if (!(minValue <= maxValue)) {
        err = TStringBuilder()
            << "CreateSequence requires MinValue (" << minValue << ") <= MaxValue (" << maxValue << ")";
        return false;
    }

    if (!(minValue <= startValue && startValue <= maxValue)) {
        err = TStringBuilder()
            << "CreateSequence requires StartValue (" << startValue << ") between"
            << " MinValue (" << minValue << ") and MaxValue (" << maxValue << ")";
        return false;
    }

    return true;
}

// validate type of the sequence
std::optional<std::pair<i64, i64>> ValidateSequenceType(const TString& sequenceName, const TString& dataType,
        const NScheme::TTypeRegistry& typeRegistry, bool pgTypesEnabled, TString& errStr) {

    i64 dataTypeMaxValue, dataTypeMinValue;
    auto typeName = NMiniKQL::AdaptLegacyYqlType(dataType);
    const NScheme::IType* type = typeRegistry.GetType(typeName);
    if (type) {
        if (!NScheme::NTypeIds::IsYqlType(type->GetTypeId())) {
            errStr = Sprintf("Type '%s' specified for sequence '%s' is no longer supported", dataType.data(), sequenceName.c_str());
            return std::nullopt;
        }

        switch (type->GetTypeId()) {
            case NScheme::NTypeIds::Int16: {
                dataTypeMaxValue = Max<i16>();
                dataTypeMinValue = Min<i16>();
                break;
            }
            case NScheme::NTypeIds::Int32: {
                dataTypeMaxValue = Max<i32>();
                dataTypeMinValue = Min<i32>();
                break;
            }
            case NScheme::NTypeIds::Int64: {
                dataTypeMaxValue = Max<i64>();
                dataTypeMinValue = Min<i64>();
                break;
            }
            default: {
                errStr = Sprintf("Type '%s' specified for sequence '%s' is not supported", dataType.data(), sequenceName.c_str());
                return std::nullopt;
            }
        }
    } else {
        auto typeDesc = NPg::TypeDescFromPgTypeName(typeName);
        if (!typeDesc) {
            errStr = Sprintf("Type '%s' specified for sequence '%s' is not supported", dataType.data(), sequenceName.c_str());
            return std::nullopt;
        }
        if (AppData()->FeatureFlags.GetDisablePgCompatibility()) {
            errStr = Sprintf("PostgreSQL compatibility is disabled for sequence '%s'", sequenceName.c_str());
            return std::nullopt;
        }
        if (!pgTypesEnabled) {
            errStr = Sprintf("Type '%s' specified for sequence '%s', but support for pg types is disabled (EnableTablePgTypes feature flag is off)", dataType.data(), sequenceName.c_str());
            return std::nullopt;
        }
        switch (NPg::PgTypeIdFromTypeDesc(typeDesc)) {
            case INT2OID: {
                dataTypeMaxValue = Max<i16>();
                dataTypeMinValue = Min<i16>();
                break;
            }
            case INT4OID: {
                dataTypeMaxValue = Max<i32>();
                dataTypeMinValue = Min<i32>();
                break;
            }
            case INT8OID: {
                dataTypeMaxValue = Max<i64>();
                dataTypeMinValue = Min<i64>();
                break;
            }
            default: {
                errStr = Sprintf("Type '%s' specified for sequence '%s' is not supported", dataType.data(), sequenceName.c_str());
                return std::nullopt;
            }
        }
    }

    return {{dataTypeMinValue, dataTypeMaxValue}};
}

NProtoBuf::Timestamp SecondsToProtoTimeStamp(ui64 sec) {
    NProtoBuf::Timestamp timestamp;
    timestamp.set_seconds((i64)(sec));
    timestamp.set_nanos(0);
    return timestamp;
}

TImportInfo::TResolveItemsFromSchemaMappingResult TImportInfo::ResolveItemsFromSchemaMapping(TSchemeShard* ss) {
    TResolveItemsFromSchemaMappingResult result;

    if (TString err; !CompileExcludeRegexps(err)) {
        result.AddError(err);
        return result;
    }

    TString dstRoot;
    if (GetDestinationPath().empty()) {
        dstRoot = CanonizePath(ss->RootPathElements);
    } else {
        dstRoot = CanonizePath(GetDestinationPath());
    }

    TString sourcePrefix = NBackup::NormalizeExportPrefix(GetSource());
    if (sourcePrefix) {
        sourcePrefix.push_back('/');
    }

    auto combineDstPath = [&](const TString& path, const TString& rootPath) -> TString {
        TStringBuilder result;
        result << rootPath;
        if (TString objectPath = CanonizePath(path)) {
            result << objectPath;
        }
        return result;
    };

    auto init = [&](const NBackup::TSchemaMapping::TItem& schemaMappingItem, NSchemeShard::TImportInfo::TItem& item) {
        item.SrcPrefix = TStringBuilder() << sourcePrefix << NBackup::NormalizeItemPrefix(schemaMappingItem.ExportPrefix);
        item.SrcPath = schemaMappingItem.ObjectPath;
        item.ExportItemIV = schemaMappingItem.IV;
        item.ExportIndexIVs.Clear();
        for (const auto& [path, indexIV] : schemaMappingItem.IndexIVs) {
            (*item.ExportIndexIVs.MutableIVs())[path] = indexIV.GetBinaryString();
        }
        for (const auto& [path, prefix] : schemaMappingItem.IndexExportPrefixes) {
            (*item.ExportIndexIVs.MutableExportPrefixes())[path] = prefix;
        }
    };

    if (Items.empty()) { // Fill the whole list from schema mapping
        for (const auto& schemaMappingItem : SchemaMapping->Items) {
            if (IsExcludedFromImport(schemaMappingItem.ObjectPath)) {
                continue;
            }

            TString dstPath = combineDstPath(schemaMappingItem.ObjectPath, dstRoot);
            TString explain;
            if (!ValidateImportDstPath(dstPath, ss, explain)) {
                result.AddError(explain);
                continue;
            }

            auto& item = result.Items.emplace_back(dstPath);
            init(schemaMappingItem, item);
        }
    } else { // Take existing items from items list
        using TMapping = THashMap<TString, std::vector<std::pair<size_t /* index in schema mapping */, TString /* path suffix */>>>;
        TMapping schemaMappingPrefixIndex;
        TMapping schemaMappingObjectPathIndex;
        for (size_t i = 0; i < SchemaMapping->Items.size(); ++i) {
            const auto& schemaMappingItem = SchemaMapping->Items[i];
            schemaMappingPrefixIndex[NBackup::NormalizeItemPrefix(schemaMappingItem.ExportPrefix)].emplace_back(i, TString());
            // Add path and parent paths to index
            // It allows to specify filters by directories
            TVector<TString> pathComponents = SplitPath(schemaMappingItem.ObjectPath);
            const TString fullObjectPath = JoinPath(pathComponents);
            TString currentPath = fullObjectPath;
            while (!pathComponents.empty()) {
                schemaMappingObjectPathIndex[currentPath].emplace_back(i, fullObjectPath.size() > currentPath.size() ? fullObjectPath.substr(currentPath.size() + 1) : TString());
                pathComponents.pop_back();
                currentPath = JoinPath(pathComponents);
            }
        }

        bool notAllItemsFound = false;
        for (auto& item : Items) {
            const TMapping::value_type::second_type* found = nullptr;
            if (item.SrcPrefix) {
                found = schemaMappingPrefixIndex.FindPtr(NBackup::NormalizeItemPrefix(item.SrcPrefix));
                if (!found) {
                    result.AddError(TStringBuilder() << "cannot find prefix \"" << item.SrcPrefix << "\" in schema mapping");
                }
            } else if (item.SrcPath) {
                found = schemaMappingObjectPathIndex.FindPtr(NBackup::NormalizeItemPath(item.SrcPath));
                if (!found) {
                    result.AddError(TStringBuilder() << "cannot find source path \"" << item.SrcPath << "\" in schema mapping");
                }
            }

            if (found) {
                const bool isDstPathAbsolute = item.DstPathName && item.DstPathName.front() == '/';
                for (const auto& [index, suffix] : *found) {
                    const auto& schemaMappingItem = SchemaMapping->Items[index];
                    if (IsExcludedFromImport(schemaMappingItem.ObjectPath)) {
                        continue;
                    }

                    TStringBuilder dstPath;
                    if (item.DstPathName) {
                        if (isDstPathAbsolute) {
                            dstPath << item.DstPathName;
                        } else {
                            dstPath << combineDstPath(item.DstPathName, dstRoot);
                        }
                        if (suffix) { // Exact filter matching
                            if (dstPath.back() != '/') {
                                dstPath << '/';
                            }
                            dstPath << suffix;
                        }
                    } else {
                        dstPath << combineDstPath(schemaMappingItem.ObjectPath, dstRoot);
                    }

                    TString explain;
                    if (!ValidateImportDstPath(dstPath, ss, explain)) {
                        result.AddError(explain);
                        continue;
                    }

                    auto& item = result.Items.emplace_back(dstPath);
                    init(schemaMappingItem, item);
                }
            } else {
                notAllItemsFound = true;
            }
        }

        if (notAllItemsFound) {
            // Just in case: we already validate it, but double check
            result.AddError("error: not all import items were found in schema mapping");
        }
    }

    if (result.Items.empty()) {
        // Schema mapping should not be empty
        result.AddError("no items to import");
    }

    return result;
}

void TImportInfo::TResolveItemsFromSchemaMappingResult::AddError(const TString& err) {
    Success = false;
    if (++ErrorsCount > 30) {
        return;
    }
    if (ErrorMessage) {
        ErrorMessage += '\n';
    }
    ErrorMessage += err;
}

bool TForcedCompactionInfo::IsFinished() const {
    return State == EState::Done || State == EState::Cancelled;
}

void TForcedCompactionInfo::AddNotifySubscriber(const TActorId& actorId) {
    Y_ENSURE(!IsFinished());
    Subscribers.insert(actorId);
}

float TForcedCompactionInfo::CalcProgress() const {
    return TotalShardCount > 0 ? (100.f * DoneShardCount / TotalShardCount) : 0;
}

bool IsPathTypeTable(const NKikimr::NSchemeShard::TExportInfo::TItem& item) {
    return item.SourcePathType == NKikimrSchemeOp::EPathTypeTable || item.SourcePathType == NKikimrSchemeOp::EPathTypeColumnTable;
}

bool ValidateTableDetailedMetricsSettings(
    bool forCreate,
    const NKikimrSchemeOp::TTableDetailedMetricsSettings& metricsSettings,
    TString& errorString
) {
    switch (metricsSettings.GetStatusCase()) {
    case NKikimrSchemeOp::TTableDetailedMetricsSettings::kConfigured:
        // Allow only DISABLED, TABLE and PARTITION levels
        if (metricsSettings.HasConfigured()) {
            switch (metricsSettings.GetConfigured().GetMetricsLevel()) {
            case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelDisabled:
            case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelTable:
            case NKikimrSchemeOp::TTableDetailedMetricsSettings::MetricsLevelPartition:
                break;

            default:
                errorString = "Only DISABLED, TABLE and PARTITION detailed metrics levels are supported";
                return false;
            }
        }

        break;

    case NKikimrSchemeOp::TTableDetailedMetricsSettings::kNotConfigured:
        // Do not allow dropping the metrics settings in CREATE TABLE
        if (forCreate && metricsSettings.HasNotConfigured()) {
            errorString = "Unable to remove the detailed metrics settings in CREATE TABLE";
            return false;
        }

        break;

    default:
        // Neither Configured nor NotConfigured is set, just ignore this configuration
        break;
    }

    return true;
}

} // namespace NSchemeShard
} // namespace NKikimr
