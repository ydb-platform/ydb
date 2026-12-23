#include "columnshard_ut_common.h"
#include "shard_reader.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/tx_processing.h>
#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/protos/data_events.pb.h>
#include <ydb/core/protos/long_tx_service_config.pb.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/sys_view/common/path.h>
#include <ydb/core/sys_view/common/registry.h>
#include <ydb/core/tx/columnshard/engines/reader/simple_reader/iterator/sys_view/portions/schema.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/min_max/meta.h>
#include <ydb/core/tx/columnshard/engines/storage/indexes/portions/extractor/default.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/transactions/operators/backup.h>
#include <ydb/core/tx/columnshard/transactions/operators/restore.h>
#include <ydb/core/tx/data_events/common/modification_type.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <ydb/core/tx/long_tx_service/public/snapshot_registry.h>
#include <ydb/core/tx/tiering/manager.h>
#include <ydb/core/tx/tiering/tier/object.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/tx/tx_processing.h>

#include <ydb/public/lib/value/value.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NTxUT {

using namespace NColumnShard;
using namespace Tests;

namespace {

// The basic tablet test runtime has no LongTxService to keep a registry fresh, but cleanup that goes
// through TRegistryScanSnapshotGuard needs a freshness marker (OldestCollectionTime) that advances
// with the clock. This stand-in is an always-empty registry (border = Max, no snapshots) whose
// OldestCollectionTime is the live "now", mirroring a single-node cluster where the local node's
// collection time is always current. A frozen value (e.g. the default TInstant::Zero()) would
// collapse the cleanup floor to 0 and nothing would ever be collected.
class TLiveEmptySnapshotRegistry: public IImmutableSnapshotRegistry {
public:
    bool HasSnapshot(const NKikimr::TTableId&, const TRowVersion&) const override {
        return false;
    }

    TSet<TRowVersion> GetActiveSnapshots(const NKikimr::TTableId&) const override {
        return {};
    }

    TRowVersion GetBorder() const override {
        return TRowVersion::Max();
    }

    TInstant GetOldestCollectionTime() const override {
        return AppData()->TimeProvider->Now();
    }
};

}   // namespace

void TTester::Setup(TTestActorRuntime& runtime, TVector<TIntrusivePtr<NFake::TProxyDS>> dsProxies) {
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, NActors::NLog::PRI_DEBUG);
    //    runtime.SetLogPriority(NKikimrServices::BLOB_CACHE, NActors::NLog::PRI_INFO);
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD_SCAN, NActors::NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD_WRITE, NActors::NLog::PRI_DEBUG);
    //    runtime.SetLogPriority(NKikimrServices::S3_WRAPPER, NLog::PRI_DEBUG);
    runtime.SetLogPriority(NKikimrServices::DATASHARD_BACKUP, NLog::PRI_DEBUG);

    NOlap::TSchemaCachesManager::DropCaches();

    ui32 domainId = 0;
    ui32 planResolution = 500;

    TAppPrepare app(std::make_shared<TDataShardExportFactory>());

    auto domain = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds("dc-1", domainId, FAKE_SCHEMESHARD_TABLET_ID, planResolution,
        std::vector<ui64>{ TDomainsInfo::MakeTxCoordinatorIDFixed(1) }, std::vector<ui64>{},
        std::vector<ui64>{ TDomainsInfo::MakeTxAllocatorIDFixed(1) });

    TVector<ui64> ids = runtime.GetTxAllocatorTabletIds();
    ids.insert(ids.end(), domain->TxAllocators.begin(), domain->TxAllocators.end());
    runtime.SetTxAllocatorTabletIds(ids);

    app.AddDomain(domain.Release());
    const bool mockDisk = !dsProxies.empty();
    SetupTabletServices(runtime, &app, mockDisk, {}, nullptr, false, std::move(dsProxies));
    if (!runtime.IsRealThreads()) {
        SetFakeMediatorAutoAdvance(runtime, true);
    }

    // No LongTxService actor is created in this basic test runtime, so install a stand-in registry with a
    // live OldestCollectionTime; otherwise TRegistryScanSnapshotGuard sees a frozen Zero freshness and
    // never advances the cleanup floor. Tests that specifically test the registry path
    // (ut_scan_snapshot_guard_integration.cpp) override these settings after calling Setup().
    InstallTimingBasedSnapshotRegistry(runtime);

    runtime.UpdateCurrentTime(TInstant::Now());
}

void InstallTimingBasedSnapshotRegistry(TTestActorRuntime& runtime) {
    // margin = LocalSnapshotPromotionTimeSeconds + MaxClockSkewMs = 1s + 12s = the old ~13s cleanup window,
    // so TRegistryScanSnapshotGuard yields MinSnapshotForNewReads = now - 13s (see TLiveEmptySnapshotRegistry).
    for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
        auto& appData = runtime.GetAppData(nodeIndex);
        auto holder = CreateImmutableSnapshotRegistryHolder();
        holder->Set(std::make_unique<TLiveEmptySnapshotRegistry>());
        appData.SnapshotRegistryHolder = holder;
        appData.LongTxServiceConfig.SetLocalSnapshotPromotionTimeSeconds(1);
        appData.LongTxServiceConfig.SetMaxClockSkewMs(12000);
        // If a real LongTxService is present (e.g. TTestEnv), it may take over this holder once its remote
        // storage is ready. Keep its exchange/rebuild cadence short so the registry it publishes keeps a
        // fresh OldestCollectionTime; harmless in runtimes that have no LongTxService.
        appData.LongTxServiceConfig.SetSnapshotsExchangeIntervalSeconds(1);
        appData.LongTxServiceConfig.SetSnapshotsRegistryUpdateIntervalSeconds(1);
    }
}

void RefreshTiering(TTestBasicRuntime& runtime, const TActorId& sender) {
    auto event = std::make_unique<TEvPrivate::TEvTieringModified>();

    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, event.release());
}

namespace {
std::optional<TPlanStep> ProposeSchemaTxOptional(TTestBasicRuntime& runtime, TActorId& sender, const TString& txBody, const ui64 txId) {
    auto event = std::make_unique<TEvColumnShard::TEvProposeTransaction>(NKikimrTxColumnShard::TX_KIND_SCHEMA, 0, sender, txId, txBody, 0, 0);
    *event->Record.MutableProcessingParams() = ExtractProcessingParams(*runtime.GetAppData().DomainsInfo->GetDomain());
    const auto now = runtime.GetTimeProvider()->Now();
    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, event.release());
    auto ev = runtime.GrabEdgeEvent<TEvColumnShard::TEvProposeTransactionResult>(sender);
    const auto& res = ev->Get()->Record;
    UNIT_ASSERT_EQUAL(res.GetTxId(), txId);
    UNIT_ASSERT_EQUAL(res.GetTxKind(), NKikimrTxColumnShard::TX_KIND_SCHEMA);
    if (res.GetStatus() == NKikimrTxColumnShard::PREPARED) {
        UNIT_ASSERT_LE(now.MilliSeconds(), res.GetMinStep());
        UNIT_ASSERT_EQUAL(res.GetMaxStep(), std::numeric_limits<ui64>::max());
        return { TPlanStep(res.GetMinStep()) };
    }
    return std::nullopt;
}
}   //namespace

void ProposeSchemaTxFail(TTestBasicRuntime& runtime, TActorId& sender, const TString& txBody, const ui64 txId) {
    const auto result = ProposeSchemaTxOptional(runtime, sender, txBody, txId);
    YDB_LOG_VERIFY(!result);
}

TPlanStep ProposeSchemaTx(TTestBasicRuntime& runtime, TActorId& sender, const TString& txBody, const ui64 txId) {
    const auto result = ProposeSchemaTxOptional(runtime, sender, txBody, txId);
    YDB_LOG_VERIFY(result);
    return *result;
}

void PlanSchemaTx(TTestBasicRuntime& runtime, const TActorId& sender, NOlap::TSnapshot snap) {
    PlanSchemaTxStepOnly(runtime, sender, snap);
    WaitSchemaTxCompletion(runtime, sender, snap.GetTxId());
}

void PlanSchemaTxStepOnly(TTestBasicRuntime& runtime, const TActorId& sender, NOlap::TSnapshot snap) {
    auto evSubscribe = std::make_unique<TEvColumnShard::TEvNotifyTxCompletion>(snap.GetTxId());
    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, evSubscribe.release());

    auto plan = std::make_unique<TEvTxProcessing::TEvPlanStep>(snap.GetPlanStep(), 0, TTestTxConfig::TxTablet0);
    auto tx = plan->Record.AddTransactions();
    tx->SetTxId(snap.GetTxId());
    ActorIdToProto(sender, tx->MutableAckTo());

    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, plan.release());
    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvTxProcessing::TEvPlanStepAck>(sender));
}

void WaitSchemaTxCompletion(TTestBasicRuntime& runtime, const TActorId& sender, ui64 txId) {
    auto ev = runtime.GrabEdgeEvent<TEvColumnShard::TEvNotifyTxCompletionResult>(sender);
    UNIT_ASSERT_EQUAL(ev->Get()->Record.GetTxId(), txId);
}

void PlanWriteTx(TTestBasicRuntime& runtime, const TActorId& sender, NOlap::TSnapshot snap, bool waitResult) {
    auto plan = std::make_unique<TEvTxProcessing::TEvPlanStep>(snap.GetPlanStep(), 0, TTestTxConfig::TxTablet0);
    auto tx = plan->Record.AddTransactions();
    tx->SetTxId(snap.GetTxId());
    ActorIdToProto(sender, tx->MutableAckTo());

    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, plan.release());
    UNIT_ASSERT(runtime.GrabEdgeEvent<TEvTxProcessing::TEvPlanStepAck>(sender));
    if (waitResult) {
        auto ev = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(sender);
        const auto& res = ev->Get()->Record;
        UNIT_ASSERT_EQUAL(res.GetTxId(), snap.GetTxId());
        UNIT_ASSERT_EQUAL(res.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }
}

ui32 WaitWriteResult(TTestBasicRuntime& runtime, ui64 shardId, std::vector<ui64>* writeIds) {
    TAutoPtr<IEventHandle> handle;
    auto event = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle);
    UNIT_ASSERT(event);

    auto& resWrite = event->Record;
    UNIT_ASSERT_EQUAL(resWrite.GetOrigin(), shardId);
    if (writeIds && resWrite.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
        writeIds->push_back(resWrite.GetTxId());
    }
    return resWrite.GetStatus();
}

bool WriteDataImpl(TTestBasicRuntime& runtime, TActorId& sender, const ui64 shardId, const ui64 tableId, const ui64 writeId, const TString& data,
    const std::shared_ptr<arrow::Schema>& schema, std::vector<ui64>* writeIds, const NEvWrite::EModificationType mType, const ui64 lockId,
    const std::optional<TDuration>& timeout = std::nullopt, const ui64 schemaVersion = 1) {
    const TString dedupId = ToString(writeId);

    auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(writeId, NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
    if (lockId) {
        write->SetLockId(lockId, 1);
    }
    if (timeout) {
        // When the shard throttles the write (e.g. small-blobs/compaction overload), it holds the request in its
        // queue until this timeout elapses and then rejects it with OVERLOADED; set it so a blocked write fails fast.
        write->Record.SetTimeoutSeconds(timeout->Seconds());
    }
    auto& operation = write->AddOperation(TEnumOperator<NEvWrite::EModificationType>::SerializeToWriteProto(mType),
        TTableId(0, tableId, schemaVersion), {}, 0, NKikimrDataEvents::FORMAT_ARROW);
    *operation.MutablePayloadSchema() = NArrow::SerializeSchema(*schema);
    NEvWrite::TPayloadWriter<NEvents::TDataEvents::TEvWrite> writer(*write);
    auto dataCopy = data;
    writer.AddDataToPayload(std::move(dataCopy));
    ForwardToTablet(runtime, shardId, sender, write.release());

    if (writeIds) {
        return WaitWriteResult(runtime, shardId, writeIds) == NKikimrTxColumnShard::EResultStatus::SUCCESS;
    }
    return true;
}

bool WriteData(TTestBasicRuntime& runtime, TActorId& sender, const ui64 shardId, const ui64 writeId, const ui64 tableId, const TString& data,
    const std::vector<NArrow::NTest::TTestColumn>& ydbSchema, std::vector<ui64>* writeIds, const NEvWrite::EModificationType mType,
    const ui64 lockId, const std::optional<TDuration>& timeout) {
    return WriteDataImpl(runtime, sender, shardId, tableId, writeId, data, NArrow::MakeArrowSchema(ydbSchema), writeIds, mType, lockId, timeout);
}

bool WriteData(TTestBasicRuntime& runtime, TActorId& sender, const ui64 writeId, const ui64 tableId, const TString& data,
    const std::vector<NArrow::NTest::TTestColumn>& ydbSchema, bool waitResult, std::vector<ui64>* writeIds,
    const NEvWrite::EModificationType mType, const ui64 lockId, const ui64 schemaVersion) {
    if (writeIds) {
        return WriteDataImpl(runtime, sender, TTestTxConfig::TxTablet0, tableId, writeId, data, NArrow::MakeArrowSchema(ydbSchema), writeIds,
            mType, lockId, std::nullopt, schemaVersion);
    }
    std::vector<ui64> ids;
    return WriteDataImpl(runtime, sender, TTestTxConfig::TxTablet0, tableId, writeId, data, NArrow::MakeArrowSchema(ydbSchema),
        waitResult ? &ids : nullptr, mType, lockId, std::nullopt, schemaVersion);
}

void ScanIndexStats(TTestBasicRuntime& runtime, TActorId& sender, const std::vector<ui64>& pathIds, NOlap::TSnapshot snap, ui64 scanId) {
    auto scan = std::make_unique<TEvDataShard::TEvKqpScan>();
    auto& record = scan->Record;

    record.SetTxId(snap.GetPlanStep());
    record.SetScanId(scanId);
    YDB_LOG_VERIFY(!pathIds.empty());
    record.SetLocalPathId(pathIds[0]);
    record.SetTablePath("/.sys/store_primary_index_portion_stats");

    // Schema: pathId, kind, rows, bytes, rawBytes. PK: {pathId, kind}
    //record.SetSchemaVersion(0);
    auto ydbSchema = NOlap::NReader::NSimple::NSysView::NPortions::TSchemaAdapter::GetStatsSchema();
    for (const auto& col : ydbSchema.Columns) {
        record.AddColumnTags(col.second.Id);
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(col.second.PType, col.second.PTypeMod);
        record.AddColumnTypes(columnType.TypeId);
        if (columnType.TypeInfo) {
            *record.AddColumnTypeInfos() = *columnType.TypeInfo;
        } else {
            *record.AddColumnTypeInfos() = NKikimrProto::TTypeInfo();
        }
    }

    for (ui64 pathId : pathIds) {
        std::vector<TCell> pk{ TCell::Make<ui64>(pathId) };
        TSerializedTableRange range(TConstArrayRef<TCell>(pk), true, TConstArrayRef<TCell>(pk), true);
        auto newRange = record.MutableRanges()->Add();
        range.Serialize(*newRange);
    }

    record.MutableSnapshot()->SetStep(snap.GetPlanStep());
    record.MutableSnapshot()->SetTxId(snap.GetTxId());
    record.SetDataFormat(NKikimrDataEvents::FORMAT_ARROW);

    ForwardToTablet(runtime, TTestTxConfig::TxTablet0, sender, scan.release());
}

template <class Checker>
TPlanStep ProposeCommitCheck(TTestBasicRuntime& runtime, TActorId& sender, ui64 shardId, ui64 txId, const std::vector<ui64>& /* writeIds */,
    const ui64 lockId, Checker&& checker) {
    auto write = std::make_unique<NEvents::TDataEvents::TEvWrite>(txId, NKikimrDataEvents::TEvWrite::MODE_PREPARE);
    auto* lock = write->Record.MutableLocks()->AddLocks();
    lock->SetLockId(lockId);
    write->Record.MutableLocks()->SetOp(NKikimrDataEvents::TKqpLocks::Commit);

    ForwardToTablet(runtime, shardId, sender, write.release());
    TAutoPtr<IEventHandle> handle;
    auto event = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle);
    UNIT_ASSERT(event);

    auto& res = event->Record;
    checker(res);
    return TPlanStep(res.GetMinStep());
}

TPlanStep ProposeCommit(
    TTestBasicRuntime& runtime, TActorId& sender, ui64 shardId, ui64 txId, const std::vector<ui64>& writeIds, const ui64 lockId) {
    const auto now = runtime.GetTimeProvider()->Now();
    return ProposeCommitCheck(runtime, sender, shardId, txId, writeIds, lockId, [&](auto& res) {
        YDB_LOG_VERIFY(res.GetTxId() == txId,
            {"txId", txId},
            {"res", res.GetTxId()});
        UNIT_ASSERT_EQUAL(res.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
        UNIT_ASSERT_LE(now.MilliSeconds(), res.GetMinStep());
        UNIT_ASSERT_UNEQUAL(res.GetMaxStep(), std::numeric_limits<ui64>::max());
        UNIT_ASSERT_LE(res.GetMinStep(), res.GetMaxStep());
    });
}

std::optional<TPlanStep> TryProposeCommit(
    TTestBasicRuntime& runtime, TActorId& sender, const ui64 txId, const std::vector<ui64>& writeIds, const ui64 lockId) {
    std::optional<TPlanStep> planStep;
    const auto result = ProposeCommitCheck(runtime, sender, TTestTxConfig::TxTablet0, txId, writeIds, lockId, [&](auto& res) {
        if (res.GetStatus() == NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED) {
            planStep = TPlanStep(res.GetMinStep());
        } else {
            UNIT_ASSERT_EQUAL(res.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
        }
    });
    Y_UNUSED(result);
    return planStep;
}

void ProposeCommitFail(
    TTestBasicRuntime& runtime, TActorId& sender, ui64 shardId, ui64 txId, const std::vector<ui64>& writeIds, const ui64 lockId) {
    const auto result = ProposeCommitCheck(runtime, sender, shardId, txId, writeIds, lockId, [&](auto& res) {
        UNIT_ASSERT_UNEQUAL(res.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_PREPARED);
    });
    Y_UNUSED(result);
}

TPlanStep ProposeCommit(TTestBasicRuntime& runtime, TActorId& sender, ui64 txId, const std::vector<ui64>& writeIds, const ui64 lockId) {
    return ProposeCommit(runtime, sender, TTestTxConfig::TxTablet0, txId, writeIds, lockId);
}

TPlanStep ProposeCommit(TTestBasicRuntime& runtime, TActorId& sender, ui64 txId, const std::vector<ui64>& writeIds) {
    return ProposeCommit(runtime, sender, TTestTxConfig::TxTablet0, txId, writeIds);
}

void PlanCommit(TTestBasicRuntime& runtime, TActorId& sender, TPlanStep planStep, const TSet<ui64>& txIds) {
    PlanCommit(runtime, sender, TTestTxConfig::TxTablet0, planStep, txIds);
}

void AdvanceMediatorTime(TTestBasicRuntime& runtime, const TActorId& sender, ui64 step) {
    runtime.Send(MakeMediatorTimecastProxyID(), sender, new TEvMediatorTimecast::TEvUpdate(0, 0, step));
}

void Wakeup(TTestBasicRuntime& runtime, const TActorId& sender, const ui64 shardId) {
    auto wakeup = std::make_unique<TEvPrivate::TEvPeriodicWakeup>(true);
    ForwardToTablet(runtime, shardId, sender, wakeup.release());
}

NKikimrTxDataShard::TEvCompactTableResult::EStatus CompactTable(
    TTestBasicRuntime& runtime, const TActorId& sender, const ui64 pathId, const ui64 forcedCompactionTxId, const ui64 shardId) {
    auto request = std::make_unique<TEvDataShard::TEvCompactTable>(/*ownerId=*/1, pathId);
    request->Record.SetTxId(forcedCompactionTxId);
    ForwardToTablet(runtime, shardId, sender, request.release());
    TEvDataShard::TEvCompactTableResult::TPtr result;
    for (ui32 i = 0; i < 120 && !result; ++i) {
        Wakeup(runtime, sender, shardId);
        runtime.SimulateSleep(TDuration::Seconds(1));
        result = runtime.GrabEdgeEvent<TEvDataShard::TEvCompactTableResult>(sender, TDuration::MilliSeconds(1));
    }
    UNIT_ASSERT_C(result, "the shard has not answered the forced compaction");
    return result->Get()->Record.GetStatus();
}

void PlanCommit(TTestBasicRuntime& runtime, TActorId& sender, ui64 shardId, TPlanStep planStep, const TSet<ui64>& txIds) {
    UNIT_ASSERT(!txIds.empty());
    auto plan = std::make_unique<TEvTxProcessing::TEvPlanStep>(planStep.Val(), 0, shardId);
    for (ui64 txId : txIds) {
        auto tx = plan->Record.AddTransactions();
        tx->SetTxId(txId);
        ActorIdToProto(sender, tx->MutableAckTo());
    }

    ForwardToTablet(runtime, shardId, sender, plan.release());
    TAutoPtr<IEventHandle> handle;

    for (ui32 i = 0; i < txIds.size(); ++i) {
        auto event = runtime.GrabEdgeEvent<NEvents::TDataEvents::TEvWriteResult>(handle);
        UNIT_ASSERT(event);

        auto& res = event->Record;
        UNIT_ASSERT(txIds.contains(res.GetTxId()));
        UNIT_ASSERT_EQUAL(res.GetStatus(), NKikimrDataEvents::TEvWriteResult::STATUS_COMPLETED);
    }
    Wakeup(runtime, sender, shardId);
}

TCell MakeTestCell(const TTypeInfo& typeInfo, ui32 value, std::vector<TString>& mem) {
    auto type = typeInfo.GetTypeId();

    if (type == NTypeIds::Utf8 || type == NTypeIds::String || type == NTypeIds::String4k || type == NTypeIds::String2m) {
        mem.push_back(ToString(value));
        const TString& str = mem.back();
        return TCell(str.data(), str.size());
    } else if (type == NTypeIds::JsonDocument || type == NTypeIds::Json) {
        mem.push_back("{}");
        const TString& str = mem.back();
        return TCell(str.data(), str.size());
    } else if (type == NTypeIds::Yson) {
        mem.push_back("{ \"a\" = [ { \"b\" = 1; } ]; }");
        const TString& str = mem.back();
        return TCell(str.data(), str.size());
    } else if (type == NTypeIds::Timestamp || type == NTypeIds::Interval || type == NTypeIds::Timestamp64 || type == NTypeIds::Interval64 ||
               type == NTypeIds::Uint64 || type == NTypeIds::Int64) {
        return TCell::Make<ui64>(value);
    } else if (type == NTypeIds::Uint32 || type == NTypeIds::Int32 || type == NTypeIds::Datetime) {
        return TCell::Make<ui32>(value);
    } else if (type == NTypeIds::Uint16 || type == NTypeIds::Int16 || type == NTypeIds::Date) {
        return TCell::Make<ui16>(value);
    } else if (type == NTypeIds::Uint8 || type == NTypeIds::Int8 || type == NTypeIds::Byte || type == NTypeIds::Bool) {
        return TCell::Make<ui8>(value);
    } else if (type == NTypeIds::Float) {
        return TCell::Make<float>(value);
    } else if (type == NTypeIds::Double) {
        return TCell::Make<double>(value);
    } else if (type == NTypeIds::Decimal) {
        const std::pair<ui64, i64> decimal(value, 0);
        mem.push_back(TString(reinterpret_cast<const char*>(&decimal), sizeof(decimal)));
        const TString& str = mem.back();
        return TCell(str.data(), str.size());
    }

    UNIT_ASSERT(false);
    return {};
}

std::vector<TCell> MakeTestCells(const std::vector<TTypeInfo>& types, ui32 value, std::vector<TString>& mem) {
    std::vector<TCell> cells;
    cells.reserve(types.size());

    for (const auto& typeInfo : types) {
        cells.push_back(MakeTestCell(typeInfo, value, mem));
    }

    return cells;
}

TString MakeTestBlobValues(const std::vector<ui64>& values, const std::vector<NArrow::NTest::TTestColumn>& columns,
    const TTestBlobOptions& options, const std::set<std::string>& notNullColumns) {
    NArrow::TArrowBatchBuilder batchBuilder(arrow::Compression::LZ4_FRAME, notNullColumns);
    const auto startStatus = batchBuilder.Start(NArrow::NTest::TTestColumn::ConvertToPairs(columns));
    UNIT_ASSERT_C(startStatus.ok(), startStatus.ToString());
    std::vector<ui32> nullPositions;
    std::vector<ui32> samePositions;
    for (size_t i = 0; i < columns.size(); ++i) {
        if (options.NullColumns.contains(columns[i].GetName())) {
            nullPositions.push_back(i);
        } else if (options.SameValueColumns.contains(columns[i].GetName())) {
            samePositions.push_back(i);
        }
    }

    std::vector<TString> mem;
    std::vector<TTypeInfo> types = TTestSchema::ExtractTypes(columns);
    for (ui64 value : values) {
        std::vector<TCell> cells = MakeTestCells(types, value, mem);
        for (auto& pos : nullPositions) {
            cells[pos] = TCell();
        }
        for (auto& pos : samePositions) {
            cells[pos] = MakeTestCell(types[pos], options.SameValue, mem);
        }
        NKikimr::TDbTupleRef unused;
        batchBuilder.AddRow(unused, NKikimr::TDbTupleRef(types.data(), cells.data(), types.size()));
    }

    auto batch = batchBuilder.FlushBatch(true);
    UNIT_ASSERT(batch);
    auto status = batch->ValidateFull();
    UNIT_ASSERT(status.ok());

    TString blob = batchBuilder.Finish();
    UNIT_ASSERT(!blob.empty());
    return blob;
}

TString MakeTestBlob(std::pair<ui64, ui64> range, const std::vector<NArrow::NTest::TTestColumn>& columns, const TTestBlobOptions& options,
    const std::set<std::string>& notNullColumns) {
    std::vector<ui64> values;
    values.reserve(range.second > range.first ? range.second - range.first : 0);
    for (ui64 i = range.first; i < range.second; i += 2) {
        values.push_back(i);
    }
    for (ui64 i = range.first + 1; i < range.second; i += 2) {
        values.push_back(i);
    }
    return MakeTestBlobValues(values, columns, options, notNullColumns);
}

TSerializedTableRange MakeTestRange(
    std::pair<ui64, ui64> range, bool inclusiveFrom, bool inclusiveTo, const std::vector<NArrow::NTest::TTestColumn>& columns) {
    std::vector<TString> mem;
    std::vector<TTypeInfo> types = TTestSchema::ExtractTypes(columns);
    std::vector<TCell> cellsFrom = MakeTestCells(types, range.first, mem);
    std::vector<TCell> cellsTo = MakeTestCells(types, range.second, mem);

    return TSerializedTableRange(TConstArrayRef<TCell>(cellsFrom), inclusiveFrom, TConstArrayRef<TCell>(cellsTo), inclusiveTo);
}

NArrow::TSimpleRow MakeTestKey(const ui64 value, const std::vector<NArrow::NTest::TTestColumn>& pk) {
    NArrow::TArrowBatchBuilder batchBuilder;
    const auto startStatus = batchBuilder.Start(NArrow::NTest::TTestColumn::ConvertToPairs(pk));
    UNIT_ASSERT_C(startStatus.ok(), startStatus.ToString());
    std::vector<TString> mem;
    std::vector<TTypeInfo> types = TTestSchema::ExtractTypes(pk);
    std::vector<TCell> cells = MakeTestCells(types, value, mem);
    batchBuilder.AddRow(NKikimr::TDbTupleRef(), NKikimr::TDbTupleRef(types.data(), cells.data(), types.size()));
    return NArrow::TSimpleRow(batchBuilder.FlushBatch(false), 0);
}

THashMap<TString, NColumnShard::NTiers::TTierConfig> TTestSchema::BuildSnapshot(const TTableSpecials& specials) {
    if (specials.Tiers.empty()) {
        return {};
    }
    THashMap<TString, NColumnShard::NTiers::TTierConfig> tiers;
    for (auto&& tier : specials.Tiers) {
        {
            NKikimrSchemeOp::TCompressionOptions compressionProto;
            if (tier.Codec) {
                compressionProto.SetCodec(tier.GetCodecId());
            }
            if (tier.CompressionLevel) {
                compressionProto.SetLevel(*tier.CompressionLevel);
            }
            NColumnShard::NTiers::TTierConfig tConfig(tier.S3, compressionProto);
            tiers.emplace(tier.Name, tConfig);
        }
    }
    return tiers;
}

void TTestSchema::InitSchema(const std::vector<NArrow::NTest::TTestColumn>& columns, const std::vector<NArrow::NTest::TTestColumn>& pk,
    const TTableSpecials& specials, NKikimrSchemeOp::TColumnTableSchema* schema) {
    for (ui32 i = 0; i < columns.size(); ++i) {
        *schema->MutableColumns()->Add() = columns[i].CreateColumn(i + 1);
        if (!specials.NeedTestStatistics(pk)) {
            continue;
        }
        const auto arrowType = NArrow::GetArrowType(columns[i].GetType());
        if (arrowType.ok() && arrow::is_primitive((*arrowType)->id())) {
            *schema->AddIndexes() = NOlap::NIndexes::TIndexMetaContainer(
                std::make_shared<NOlap::NIndexes::NMinMax::TIndexMeta>(1000 + i, "MIN_MAX::INDEX::" + columns[i].GetName(), "__LOCAL_METADATA",
                    false, i + 1, NOlap::NIndexes::TReadDataExtractorContainer(std::make_shared<NOlap::NIndexes::TDefaultDataExtractor>())))
                                        .SerializeToProto();
        }
    }

    Y_ABORT_UNLESS(pk.size() > 0);
    for (auto& column : ExtractNames(pk)) {
        schema->AddKeyColumnNames(column);
    }

    if (specials.HasCodec()) {
        schema->MutableDefaultCompression()->SetCodec(specials.GetCodecId());
    }
    if (specials.CompressionLevel) {
        schema->MutableDefaultCompression()->SetLevel(*specials.CompressionLevel);
    }
    if (specials.CompactionPlanner) {
        auto* plannerConstructor = schema->MutableOptions()->MutableCompactionPlannerConstructor();
        plannerConstructor->SetClassName(*specials.CompactionPlanner);
        if (*specials.CompactionPlanner == "tiling++") {
            plannerConstructor->MutableTiling()->SetJson(specials.CompactionPlannerFeatures);
        } else if (*specials.CompactionPlanner == "tiling-s") {
            // Through the planner's own constructor, the way a DDL request stores the settings.
            NJson::TJsonValue features;
            UNIT_ASSERT(NJson::ReadJsonFastTree(specials.CompactionPlannerFeatures, &features));
            const auto constructor = NOlap::NStorageOptimizer::IOptimizerPlannerConstructor::BuildDefault(*specials.CompactionPlanner);
            constructor->DeserializeFromJson(features).Validate();
            constructor->SerializeToProto(*plannerConstructor);
        } else if (*specials.CompactionPlanner == "lc-buckets") {
            plannerConstructor->MutableLCBuckets();   // the default levels
        } else {
            Y_ABORT("unsupported compaction planner in the test table specials: %s", specials.CompactionPlanner->c_str());
        }
    }
}

namespace {

NKikimrMiniKQL::TResult LocalMiniKQL(TTestBasicRuntime& runtime, ui64 tabletId, const TString& query) {
    TActorId sender = runtime.AllocateEdgeActor();

    auto evTx = new TEvTablet::TEvLocalMKQL;
    evTx->Record.MutableProgram()->MutableProgram()->SetText(query);
    ForwardToTablet(runtime, tabletId, sender, evTx);

    auto event = runtime.GrabEdgeEvent<TEvTablet::TEvLocalMKQLResponse>(sender);
    UNIT_ASSERT(event);
    UNIT_ASSERT_VALUES_EQUAL_C(event->Get()->Record.GetStatus(), NKikimrProto::OK,
        TStringBuilder() << event->Get()->Record.GetMiniKQLErrors() << event->Get()->Record.GetCompileResults().ShortDebugString());
    return event->Get()->Record.GetExecutionEngineEvaluatedResponse();
}

}   // namespace

ui64 CountLocalDbTableRows(
    TTestBasicRuntime& runtime, ui64 tabletId, const TString& tableName, const TString& rangeSpec, const TString& fieldsSpec) {
    const TString query = Sprintf(R"(
        (
            (let range %s)
            (let fields %s)
            (return (AsList
                (SetResult 'Result (SelectRange '%s range fields '()))
            ))
        )
    )", rangeSpec.c_str(), fieldsSpec.c_str(), tableName.c_str());
    const auto result = LocalMiniKQL(runtime, tabletId, query);
    return NClient::TValue::Create(result)[0]["List"].Size();
}

namespace {

std::set<std::pair<ui64, ui64>> ReadPathAndPortionIds(
    TTestBasicRuntime& runtime, ui64 tabletId, const TString& tableName, const std::vector<TString>& keyColumns) {
    TStringBuilder range;
    for (const auto& column : keyColumns) {
        range << "'('" << column << " (Null) (Void)) ";
    }
    const TString query = Sprintf(R"(
        (
            (let range '(%s))
            (let fields '('PathId 'PortionId))
            (return (AsList
                (SetResult 'Result (SelectRange '%s range fields '()))
            ))
        )
    )", range.c_str(), tableName.c_str());
    const NKikimrMiniKQL::TResult response = LocalMiniKQL(runtime, tabletId, query);
    const auto result = NClient::TValue::Create(response)[0];
    UNIT_ASSERT(!bool(result["Truncated"]));
    const auto rows = result["List"];
    std::set<std::pair<ui64, ui64>> ids;
    for (ui32 i = 0; i < rows.Size(); ++i) {
        ids.emplace(ui64(rows[i]["PathId"]), ui64(rows[i]["PortionId"]));
    }
    return ids;
}

}   // namespace

ui64 AssertIndexMatchesPortions(TTestBasicRuntime& runtime, ui64 tabletId, const std::vector<NArrow::NTest::TTestColumn>& pk) {
    std::vector<TString> indexKeyColumns = { "PathId" };
    for (const auto& column : pk) {
        indexKeyColumns.emplace_back("LastKey_" + column.GetName());
    }
    indexKeyColumns.emplace_back("PortionId");
    const auto portions = ReadPathAndPortionIds(runtime, tabletId, "IndexPortions", { "PathId", "PortionId" });
    const auto index = ReadPathAndPortionIds(runtime, tabletId, "IndexPortionsByLastKey", indexKeyColumns);
    UNIT_ASSERT_EQUAL_C(portions, index, "portions: " << portions.size() << ", index: " << index.size());
    return portions.size();
}

void EraseLocalDbTableRow(TTestBasicRuntime& runtime, ui64 tabletId, const TString& tableName, const TString& keySpec) {
    const TString query = Sprintf(R"(
        (
            (let key %s)
            (return (AsList
                (EraseRow '%s key)
            ))
        )
    )", keySpec.c_str(), tableName.c_str());
    Y_UNUSED(LocalMiniKQL(runtime, tabletId, query));
}

void UpdateLocalDbTableRow(
    TTestBasicRuntime& runtime, ui64 tabletId, const TString& tableName, const TString& keySpec, const TString& valuesSpec) {
    const TString query = Sprintf(R"(
        (
            (let key %s)
            (let values %s)
            (return (AsList
                (UpdateRow '%s key values)
            ))
        )
    )", keySpec.c_str(), valuesSpec.c_str(), tableName.c_str());
    Y_UNUSED(LocalMiniKQL(runtime, tabletId, query));
}

std::vector<NKikimrTxColumnShard::TSchemaPresetVersionInfo> ReadSchemaPresetVersions(TTestBasicRuntime& runtime, ui64 tabletId) {
    const auto result = LocalMiniKQL(runtime, tabletId, R"(
        (
            (let range '(
                '('Id (Null) (Void))
                '('SinceStep (Null) (Void))
                '('SinceTxId (Null) (Void))
            ))
            (let fields '('InfoProto))
            (return (AsList
                (SetResult 'Result (SelectRange 'SchemaPresetVersionInfo range fields '()))
            ))
        )
    )");
    const auto rows = NClient::TValue::Create(result)[0]["List"];
    std::vector<NKikimrTxColumnShard::TSchemaPresetVersionInfo> versions(rows.Size());
    for (ui32 i = 0; i < rows.Size(); ++i) {
        UNIT_ASSERT(versions[i].ParseFromString(TString(rows[i]["InfoProto"])));
    }
    return versions;
}

ui64 CountTxInfoRows(TTestBasicRuntime& runtime, ui64 tabletId) {
    const auto result = LocalMiniKQL(runtime, tabletId, R"(
        (
            (let range '(
                '('TxId (Null) (Void))
            ))
            (let fields '('TxId))
            (return (AsList
                (SetResult 'Result (SelectRange 'TxInfo range fields '()))
            ))
        )
    )");
    return NClient::TValue::Create(result)[0]["List"].Size();
}

std::optional<ui64> ReadIndexCounter(TTestBasicRuntime& runtime, ui64 tabletId, ui32 counterId) {
    const auto result = LocalMiniKQL(runtime, tabletId, Sprintf(R"(
        (
            (let key '('('Index (Uint32 '0)) '('Counter (Uint32 '%u))))
            (let select '('ValueUI64))
            (return (AsList (SetResult 'Result (SelectRow 'IndexCounters key select))))
        )
    )", counterId));
    const auto& row = result.GetValue().GetStruct(0).GetOptional();
    if (!row.HasOptional()) {
        return std::nullopt;
    }
    return row.GetOptional().GetStruct(0).GetOptional().GetUint64();
}

ui64 CountBackgroundSessionsRows(TTestBasicRuntime& runtime, ui64 tabletId) {
    const auto result = LocalMiniKQL(runtime, tabletId, R"(
        (
            (let range '(
                '('ClassName (Null) (Void))
                '('Identifier (Null) (Void))
            ))
            (let fields '('ClassName))
            (return (AsList
                (SetResult 'Result (SelectRange 'BackgroundSessions range fields '()))
            ))
        )
    )");
    return NClient::TValue::Create(result)[0]["List"].Size();
}

void VerifyNoBackupOrRestoreArtifacts(TTestBasicRuntime& runtime, const NYDBTest::NColumnShard::TController* csController, ui64 tabletId) {
    UNIT_ASSERT(csController);
    UNIT_ASSERT_VALUES_EQUAL(NColumnShard::TBackupTransactionOperator::GetCounter().Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(NColumnShard::TRestoreTransactionOperator::GetCounter().Val(), 0);
    UNIT_ASSERT_VALUES_EQUAL(csController->GetBackgroundSessionsCount(), 0);
    UNIT_ASSERT_VALUES_EQUAL(csController->GetTxOperatorsCount(), 0);

    UNIT_ASSERT_VALUES_EQUAL(CountTxInfoRows(runtime, tabletId), 0u);
    UNIT_ASSERT_VALUES_EQUAL(CountBackgroundSessionsRows(runtime, tabletId), 0u);
}

}   // namespace NKikimr::NTxUT

namespace NKikimr::NColumnShard {
NOlap::TIndexInfo BuildTableInfo(const std::vector<NArrow::NTest::TTestColumn>& ydbSchema, const std::vector<NArrow::NTest::TTestColumn>& key) {
    THashMap<ui32, NTable::TColumn> columns;
    THashMap<TString, ui32> columnIdByName;
    for (ui32 i = 0; i < ydbSchema.size(); ++i) {
        ui32 id = i + 1;
        auto& name = ydbSchema[i].GetName();
        auto& type = ydbSchema[i].GetType();

        columns[id] = NTable::TColumn(name, id, type, "");
        YDB_LOG_VERIFY(columnIdByName.emplace(name, id).second);
    }

    std::vector<ui32> pkIds;
    ui32 idx = 0;
    for (const auto& c : key) {
        auto it = columnIdByName.FindPtr(c.GetName());
        YDB_LOG_VERIFY(it);
        YDB_LOG_VERIFY(*it < columns.size());
        columns[*it].KeyOrder = idx++;
        pkIds.push_back(*it);
    }
    return NOlap::TIndexInfo::BuildDefault(1, NOlap::TTestStoragesManager::GetInstance(), columns, pkIds);
}

NTxUT::TPlanStep SetupSchema(TTestBasicRuntime& runtime, TActorId& sender, const TString& txBody, const ui64 txId) {
    auto controller = NYDBTest::TControllers::GetControllerAs<NYDBTest::NColumnShard::TController>();
    while (controller && !controller->IsActiveTablet(TTestTxConfig::TxTablet0)) {
        runtime.SimulateSleep(TDuration::Seconds(1));
    }

    using namespace NTxUT;
    const auto planStep = ProposeSchemaTx(runtime, sender, txBody, txId);
    PlanSchemaTx(runtime, sender, NOlap::TSnapshot(planStep, txId));
    return planStep;
}

NTxUT::TPlanStep SetupSchema(
    TTestBasicRuntime& runtime, TActorId& sender, ui64 pathId, const TestTableDescription& table, TString codec, const ui64 txId) {
    using namespace NTxUT;
    TString txBody;
    auto specials = TTestSchema::TTableSpecials().WithCodec(codec);
    if (table.Standalone) {
        txBody = TTestSchema::CreateStandaloneTableTxBody(pathId, table.Schema, table.Pk, specials);
    } else {
        txBody = TTestSchema::CreateInitShardTxBody(pathId, false, table.Schema, table.Pk, specials);
    }
    return SetupSchema(runtime, sender, txBody, txId);
}

NTxUT::TPlanStep PrepareTablet(TTestBasicRuntime& runtime, const ui64 tableId, const std::vector<NArrow::NTest::TTestColumn>& schema,
    const ui32 keySize, const bool standalone) {
    using namespace NTxUT;
    CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::TxTablet0, TTabletTypes::ColumnShard), &CreateColumnShard);

    TDispatchOptions options;
    options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
    runtime.DispatchEvents(options);

    TestTableDescription tableDescription{ .Standalone = standalone };
    tableDescription.Schema = schema;
    tableDescription.Pk = {};
    for (ui64 i = 0; i < keySize; ++i) {
        Y_ABORT_UNLESS(i < schema.size());
        tableDescription.Pk.push_back(schema[i]);
    }
    TActorId sender = runtime.AllocateEdgeActor();
    return SetupSchema(runtime, sender, tableId, tableDescription);
}

std::shared_ptr<arrow::RecordBatch> ReadAllAsBatch(
    TTestBasicRuntime& runtime, const ui64 tableId, const NOlap::TSnapshot& snapshot, const std::vector<NArrow::NTest::TTestColumn>& schema) {
    std::vector<ui32> fields;
    ui32 idx = 1;
    for (auto&& f : schema) {
        Y_UNUSED(f);
        fields.emplace_back(idx++);
    }

    NTxUT::TShardReader reader(runtime, TTestTxConfig::TxTablet0, tableId, snapshot);
    reader.SetReplyColumnIds(fields);
    auto rb = reader.ReadAll();
    //UNIT_ASSERT(reader.IsCorrectlyFinished());
    return rb ? rb : NArrow::MakeEmptyBatch(NArrow::MakeArrowSchema(schema));
}

}   // namespace NKikimr::NColumnShard
