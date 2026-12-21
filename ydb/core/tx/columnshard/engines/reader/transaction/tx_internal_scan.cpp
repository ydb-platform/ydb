#include "tx_internal_scan.h"

#include <ydb/core/formats/arrow/arrow_batch_builder.h>
#include <ydb/core/tx/columnshard/engines/reader/actor/actor.h>
#include <ydb/core/tx/columnshard/engines/reader/simple_reader/constructor/constructor.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/probes.h>
#include <ydb/core/tx/columnshard/engines/reader/trivial_reader/constructor/constructor.h>

#include <ydb/library/actors/struct_log/log_stack.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NOlap::NReader {

LWTRACE_USING(YDB_CS_SCAN);

void TTxInternalScan::SendError(const TString& problem, const TString& details, const TActorContext& ctx) const {
    const auto& request = *InternalScanEvent->Get();
    SendScanError(Self->TabletID(), InternalScanEvent->Sender, ScanGen, TStringBuilder() << request.GetPathId(), problem, details, ctx);
}

TSnapshot TTxInternalScan::GetSnapshot() const {
    const auto& request = *InternalScanEvent->Get();
    return Self->TablesManager.ResolveReadSnapshot(request.GetPathId().GetSchemeShardLocalPathId(), request.GetSnapshot());
}

ERequestSorting TTxInternalScan::GetRequestSorting() const {
    return InternalScanEvent->Get()->GetReverse() ? ERequestSorting::DESC : ERequestSorting::ASC;
}

TReadDescription TTxInternalScan::MakeReadDescription(const TSnapshot& snapshot, const ERequestSorting requestSorting,
    const std::shared_ptr<ITableMetadataAccessor>& tableMetadataAccessor) const {
    const auto& request = *InternalScanEvent->Get();
    AFL_VERIFY(Self->GetIndexOptional());
    // An internal scan always deduplicates, always through the trivial reader, and never resumes from
    // a cursor
    TReadDescription read(Self->TabletID(), snapshot, requestSorting, true, EReaderClass::Trivial, tableMetadataAccessor, std::nullopt);
    read.SetScanIdentifier(request.TaskIdentifier);
    if (request.ReadsConflicts()) {
        read.SetLock(request.GetLockId(), NKikimrDataEvents::OPTIMISTIC, Self->GetOperationsManager().GetLockOptional(request.GetLockId()),
            request.GetReadMode() == TEvColumnShard::TEvInternalScan::EReadMode::ConflictsOnly);
    } else {
        read.SetLock(std::nullopt, std::nullopt, nullptr, false);
    }
    read.ColumnIds = request.GetColumnIds();
    read.SetScanCursor(nullptr);
    if (request.RangesFilter) {
        read.PKRangesFilter = request.RangesFilter;
    }
    TProgramContainer program;
    program.OverrideProcessingColumns(read.ColumnIds);
    read.SetProgram(std::move(program));
    return read;
}

TConclusion<std::shared_ptr<ITableMetadataAccessor>> TTxInternalScan::MakeTableAccessor(const TSnapshot& snapshot) const {
    const auto& request = *InternalScanEvent->Get();
    Y_UNUSED(snapshot);
    return Self->TablesManager.BuildTableMetadataAccessor(
        "internal_request", request.GetPathId().GetInternalPathId(), request.GetPathId().GetSchemeShardLocalPathId());
}

std::unique_ptr<TTxInternalScan::TDiagnosticsEvent> TTxInternalScan::MakeDiagnosticsEvent(const TReadDescription& read) const {
    if (!AppDataVerified().ColumnShardConfig.GetEnableDiagnostics()) {
        return nullptr;
    }
    auto graphOptional = read.GetProgram().GetGraphOptional();
    TString dotGraph = graphOptional ? graphOptional->DebugDOT() : "";
    TString ssaProgram = read.GetProgram().ProtoDebugString();
    auto requestMessage = InternalScanEvent->Get()->ToString();
    auto pkRangesFilter = read.PKRangesFilter->DebugString();
    if (pkRangesFilter.size() > 1024) {
        pkRangesFilter = pkRangesFilter.substr(0, 1024) + "...";
    }
    return std::make_unique<TDiagnosticsEvent>(
        std::move(requestMessage), std::move(dotGraph), std::move(ssaProgram), std::move(pkRangesFilter), false);
}

void TTxInternalScan::StartScanActor(
    const TReadMetadataBase::TConstPtr& readMetadataRange, std::unique_ptr<TDiagnosticsEvent>&& diagnostics, const TActorContext& ctx) const {
    const auto& request = *InternalScanEvent->Get();
    TStringBuilder detailedInfo;
    if (IS_LOG_PRIORITY_ENABLED(NActors::NLog::PRI_TRACE, NKikimrServices::TX_COLUMNSHARD_SCAN)) {
        detailedInfo << " read metadata: (" << readMetadataRange->DebugString() << ")";
    }

    const TVersionedIndex* index = Self->HasIndex() ? &Self->GetIndexAs<TColumnEngineForLogs>().GetVersionedIndex() : nullptr;
    readMetadataRange->OnBeforeStartReading(*Self);

    const ui64 requestCookie = Self->InFlightReadsTracker.AddInFlightRequest(readMetadataRange, index, request.GetPathId().GetInternalPathId());
    if (diagnostics) {
        diagnostics->RequestId = requestCookie;
        ctx.Send(Self->ScanDiagnosticsActorId, std::move(diagnostics));
    }
    auto orbit = std::make_shared<NLWTrace::TOrbit>();
    LWTRACK(StartScan, *orbit, request.GetPathId().GetInternalPathId().GetRawValue(), Self->TabletID(), request.GetLockId(), ScanId);
    auto scanActorId = ctx.Register(new TColumnShardScan(Self->SelfId(), InternalScanEvent->Sender, Self->ScanDiagnosticsActorId,
        Self->GetStoragesManager(), Self->DataAccessorsManager.GetObjectPtrVerified(), Self->ColumnDataManager.GetObjectPtrVerified(),
        TComputeShardingPolicy(), ScanId, request.GetLockId(), ScanGen, requestCookie, Self->TabletID(), TDuration::Max(), readMetadataRange,
        NKikimrDataEvents::FORMAT_ARROW, Self->Counters.GetScanCounters(), {}, std::move(orbit)));

    Self->InFlightReadsTracker.AddScanActorId(requestCookie, scanActorId);
    YDB_LOG_DEBUG("",
        {"event", "TTxInternalScan started"},
        {"actorId", scanActorId},
        {"traceDetailed", detailedInfo});
}

bool TTxInternalScan::Execute(TTransactionContext& /*txc*/, const TActorContext& /*ctx*/) {
    const auto& request = *InternalScanEvent->Get();
    const auto* lock = Self->GetOperationsManager().GetLockOptional(request.GetLockId());
    if (lock && !lock->NeedsAborting()) {
        ScanLock = lock->GetSharingInfo();
        if (request.ReadsConflicts()) {
            RegisterScanReadRange(*Self, request.GetLockId(), Target);
        }
    }
    return true;
}

void TTxInternalScan::Complete(const TActorContext& ctx) {
    TMemoryProfileGuard mpg("TTxInternalScan::Complete");
    const auto& request = *InternalScanEvent->Get();
<<<<<<< HEAD
    const TSnapshot snapshot = GetSnapshot();
=======
    if (!IsScanLockActive(*Self, request.GetLockId(), ScanLock)) {
        return SendScanLockInvalidated(Self->TabletID(), InternalScanEvent->Sender, ScanGen, ctx);
    }
    const TSnapshot snapshot = Target.Snapshot;
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
    YDB_LOG_CREATE_CONTEXT(
        {"tablet", Self->TabletID()},
        {"snapshot", snapshot.DebugString()},
        {"taskId", request.TaskIdentifier});
    const ERequestSorting requestSorting = GetRequestSorting();
    const TScannerConstructorContext context(snapshot, 0);

    auto accessorConclusion = MakeTableAccessor(snapshot);
    if (accessorConclusion.IsFail()) {
        return SendError("cannot build table metadata accessor for request: " + accessorConclusion.GetErrorMessage(),
            AppDataVerified().ColumnShardConfig.GetReaderClassName(), ctx);
    }
    TReadDescription read = MakeReadDescription(snapshot, requestSorting, accessorConclusion.DetachResult());

    const NTrivial::TIndexScannerConstructor scannerConstructor(context);
    auto metadataConclusion = MakeReadMetadata(Self, Self->Counters.GetScanCounters(), scannerConstructor, read);
    if (metadataConclusion.IsFail()) {
        return SendError("cannot create read metadata", metadataConclusion.GetErrorMessage(), ctx);
    }

    StartScanActor(metadataConclusion.DetachResult(), MakeDiagnosticsEvent(read), ctx);
}

}   // namespace NKikimr::NOlap::NReader
