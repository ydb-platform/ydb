<<<<<<< HEAD
#include "actor.h"

#include <ydb/core/formats/arrow/reader/position.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/probes.h>
#include <ydb/core/tx/columnshard/resource_subscriber/actor.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <yql/essentials/core/issue/yql_issue.h>

namespace NKikimr::NOlap::NReader {

constexpr TStringBuf NoScanIteratorDiagnostics = "NO";

NKqp::TScanStatistics TColumnShardScan::GetScanStats() {
    TVector<NKqp::TPerStepScanStatistics> timesPerStep = [&] {
        auto cnt = ScanCountersPool.ReadStepsCounters();
        TVector<NKqp::TPerStepScanStatistics> timesPerStep;
        for (auto& [k, v] : cnt) {
            NKqp::TPerStepScanStatistics stats;
            stats.StepName = k;
            stats.IntegralExecutionDuration = v.ExecutionDuration;
            stats.IntegralWaitDuration = v.WaitDuration;
            ui64& prevBytes = PreviousPerStepBytesMeasurement[k];
            ui64 thisBytes = v.RawBytesRead;
            stats.DeltaRawBytesRead = thisBytes - prevBytes;
            prevBytes = thisBytes;
            timesPerStep.emplace_back(stats);
        }
        return timesPerStep;
    }();
    Sort(timesPerStep, [](const auto& l, const auto& r) {
        return l.StepName < r.StepName;
    });
    NKqp::TScanStatistics stats;
    int index = 0;
    for (auto& v : timesPerStep) {
        stats.emplace(index, std::move(v));
        index++;
    }
    return stats;
}

LWTRACE_USING(YDB_CS_SCAN);

constexpr TDuration SCAN_HARD_TIMEOUT = TDuration::Minutes(60);
constexpr TDuration COMPUTE_HARD_TIMEOUT = TDuration::Minutes(10);

void TColumnShardScan::PassAway() {
    TDuration duration = StartInstant ? TDuration::MilliSeconds((TMonotonic::Now() - *StartInstant).MilliSeconds()) : TDuration::Zero();
    LWTRACK(ScanFinished, *ScanOrbit, PathId, TabletId, TxId, ScanId, duration, TotalRowsCount, TotalPartialSourcesCount, TotalBlobBytes,
        TotalRawBytes);
    Send(ResourceSubscribeActorId, new TEvents::TEvPoisonPill);
    IActor::PassAway();
}

TColumnShardScan::TColumnShardScan(const TActorId& columnShardActorId, const TActorId& scanComputeActorId,
    const TActorId& scanDiagnosticsActorId, const std::shared_ptr<IStoragesManager>& storagesManager,
    const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
    const std::shared_ptr<NColumnFetching::TColumnDataManager>& columnDataManager, const TComputeShardingPolicy& computeShardingPolicy,
    ui32 scanId, ui64 txId, ui32 scanGen, ui64 requestCookie, ui64 tabletId, TDuration timeout,
    const TReadMetadataBase::TConstPtr& readMetadataRange, NKikimrDataEvents::EDataFormat dataFormat,
    const NColumnShard::TScanCounters& scanCountersPool, const NConveyorComposite::TCPULimitsConfig& cpuLimits,
    std::shared_ptr<NLWTrace::TOrbit> orbit, ui64 pathId, std::optional<NKqp::NScheduler::NHdrf::TFullPoolId> schedulerPool)
    : StoragesManager(storagesManager)
    , DataAccessorsManager(dataAccessorsManager)
    , ColumnDataManager(columnDataManager)
    , ScanOrbit(std::move(orbit))
    , PathId(pathId)
    , SchedulerPool(std::move(schedulerPool))
    , ColumnShardActorId(columnShardActorId)
    , ScanComputeActorId(scanComputeActorId)
    , ScanDiagnosticsActorId(scanDiagnosticsActorId)
    , BlobCacheActorId(NBlobCache::MakeBlobCacheServiceId())
    , ScanId(scanId)
    , TxId(txId)
    , ScanGen(scanGen)
    , RequestCookie(requestCookie)
    , DataFormat(dataFormat)
    , TabletId(tabletId)
    , CPULimits(cpuLimits)
    , ReadMetadataRange(readMetadataRange)
    , Timeout(timeout ? timeout : COMPUTE_HARD_TIMEOUT)
    , ScanCountersPool(scanCountersPool, TValidator::CheckNotNull(ReadMetadataRange)->GetProgram().GetGraphOptional())
    , Stats(NTracing::TTraceClient::GetLocalClient("SHARD", ::ToString(TabletId) /*, "SCAN_TXID:" + ::ToString(TxId)*/))
    , ComputeShardingPolicy(computeShardingPolicy)
{
    AFL_VERIFY(ReadMetadataRange);
    KeyYqlSchema = ReadMetadataRange->GetKeyYqlSchema();
}

void TColumnShardScan::Bootstrap(const TActorContext& ctx) {
    //    TLogContextGuard gLogging(NActors::TLogContextBuilder::Build(NKikimrServices::TX_COLUMNSHARD_SCAN) ("SelfId", SelfId())(
    //        "TabletId", TabletId)("ScanId", ScanId)("TxId", TxId)("ScanGen", ScanGen));
    auto g = Stats->MakeGuard("bootstrap");
    ScanActorId = ctx.SelfID;

    Y_ABORT_UNLESS(!ScanIterator);
    ResourceSubscribeActorId = ctx.Register(new NResourceBroker::NSubscribe::TActor(TabletId, SelfId()));

    std::shared_ptr<TReadContext> context =
        std::make_shared<TReadContext>(StoragesManager, DataAccessorsManager, ColumnDataManager, ScanCountersPool, ReadMetadataRange, SelfId(),
            ResourceSubscribeActorId, ComputeShardingPolicy, ScanId, CPULimits, ScanOrbit, TxId, SchedulerPool);
    ScanIterator = ReadMetadataRange->StartScan(context);
    auto startResult = ScanIterator->Start();
    StartInstant = TMonotonic::Now();
    if (!startResult) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "BootstrapError"},
            {"error", startResult.GetErrorMessage()});
        SendScanError("scanner_start_error:" + startResult.GetErrorMessage());
        Finish(NColumnShard::TScanCounters::EStatusFinish::ProblemOnStart);
    } else {
        ScheduleWakeup(TMonotonic::Now() + Timeout / 5);

        // propagate self actor id // TODO: FlagSubscribeOnSession ?
        Send(ScanComputeActorId, new NKqp::TEvKqpCompute::TEvScanInitActor(ScanId, ctx.SelfID, ScanGen, TabletId, true),
            IEventHandle::FlagTrackDelivery);

        Become(&TColumnShardScan::StateScan);
        ContinueProcessing();
    }
}

void TColumnShardScan::HandleScan(NColumnShard::TEvPrivate::TEvTaskProcessedResult::TPtr& ev) {
    TDuration delta = TDuration::Zero();
    if (ChunksLimiter.HasMore()) {
        delta = TInstant::Now() - StartWaitTime;
        WaitTime += delta;
    }
    StartWaitTime = TInstant::Now();
    TotalBlobBytes += ev->Get()->GetBlobBytes();
    TotalRawBytes += ev->Get()->GetRawBytes();
    TotalRowsCount += ev->Get()->GetFilteredRows();
    if (ev->Get()->GetSourceId() > 0) {
        ++TotalPartialSourcesCount;
        LWTRACK(ScanFinishSource, *ScanOrbit, PathId, TabletId, TxId, ScanId, (ui64)ev->Get()->GetSourceId(), ev->Get()->GetBlobBytes(),
            ev->Get()->GetRawBytes(), ev->Get()->GetFilteredRows(), ev->Get()->GetTotalRows(), ev->Get()->GetTotalReservedBytes());
    }
    auto g = Stats->MakeGuard("task_result", IS_INFO_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN));
    auto& result = ev->Get()->MutableResult();
    if (result.IsFail()) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "TEvTaskProcessedResult"},
            {"error", result.GetErrorMessage()});
        SendScanError("task_error:" + result.GetErrorMessage());
        Finish(NColumnShard::TScanCounters::EStatusFinish::ConveyorInternalError);
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "TEvTaskProcessedResult"});
        if (!ScanIterator->Finished()) {
            ScanIterator->Apply(result.GetResult());
        }
    }
    ContinueProcessing();
}

void TColumnShardScan::HandleScan(NKqp::TEvKqpCompute::TEvScanDataAck::TPtr& ev) {
    auto ackProcessingGuard = ScanCountersPool.GetResultsForReplyGuard();
    StartWaitTime = TInstant::Now();
    auto g = Stats->MakeGuard("ack", IS_INFO_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN));

    LWTRACK(AckReceived, *ScanOrbit, PathId, TabletId, TxId, ScanId,
        LastResultInstant ? TDuration::MilliSeconds((TMonotonic::Now() - *LastResultInstant).MilliSeconds()) : TDuration::Zero());

    AFL_VERIFY(!AckReceivedInstant);
    AckReceivedInstant = TMonotonic::Now();

    AFL_VERIFY(ev->Get()->Generation == ScanGen)("ev_gen", ev->Get()->Generation)("scan_gen", ScanGen);

    ChunksLimiter = TChunksLimiter(ev->Get()->FreeSpace, ev->Get()->MaxChunksCount);
    AFL_VERIFY(ev->Get()->MaxChunksCount == 1);
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "TEvScanDataAck"},
        {"info", ChunksLimiter.DebugString()});
    if (ScanIterator) {
        if (!!ScanIterator->GetAvailableResultsCount() && !*ScanIterator->GetAvailableResultsCount()) {
            ScanCountersPool.OnEmptyAck();
        } else {
            ScanCountersPool.OnNotEmptyAck();
        }
    }
    ContinueProcessing();
}

void TColumnShardScan::HandleScan(NKqp::TEvKqpCompute::TEvScanPing::TPtr&) {
    if (!AckReceivedInstant) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "ping_from_kqp"});
        LastResultInstant = TMonotonic::Now();
    }
}

void TColumnShardScan::HandleScan(NActors::TEvents::TEvPoison::TPtr& /*ev*/) noexcept {
    AbortReason = "poisoned";
    Finish(NColumnShard::TScanCounters::EStatusFinish::Poisoned);
}

void TColumnShardScan::HandleScan(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev) noexcept {
    auto& msg = ev->Get()->Record;
    const TString reason = ev->Get()->GetIssues().ToOneLineString();

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "Scan got AbortExecution",
        {"scanActorId", ScanActorId},
        {"txId", TxId},
        {"scanId", ScanId},
        {"gen", ScanGen},
        {"tablet", TabletId},
        {"code", NYql::NDqProto::StatusIds_StatusCode_Name(msg.GetStatusCode())},
        {"reason", reason});

    AbortReason = std::move(reason);
    Finish(NColumnShard::TScanCounters::EStatusFinish::ExternalAbort);
}

void TColumnShardScan::HandleScan(TEvents::TEvUndelivered::TPtr& ev) {
    ui32 eventType = ev->Get()->SourceType;
    switch (eventType) {
        case NKqp::TEvKqpCompute::TEvScanInitActor::EventType:
            AbortReason = "init failed";
            break;
        case NKqp::TEvKqpCompute::TEvScanData::EventType:
            AbortReason = "failed to send data batch";
            break;
    }

    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "Scan undelivered",
        {"scanActorId", ScanActorId},
        {"event", eventType},
        {"txId", TxId},
        {"scanId", ScanId},
        {"gen", ScanGen},
        {"tablet", TabletId},
        {"reason", ev->Get()->Reason},
        {"description", AbortReason});

    Finish(NColumnShard::TScanCounters::EStatusFinish::UndeliveredEvent);
}

void TColumnShardScan::CheckHanging(const bool logging) const {
    if (logging) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"HASACK", AckReceivedInstant},
            {"fi", FinishInstant},
            {"si", !!ScanIterator},
            {"finished", ScanIterator ? ScanIterator->Finished() : true},
            {"hasMore", ChunksLimiter.HasMore()},
            {"inWaiting", ScanCountersPool.InWaiting()},
            {"countersWaiting", ScanCountersPool.DebugString()},
            {"scanActorId", ScanActorId},
            {"txId", TxId},
            {"scanId", ScanId},
            {"gen", ScanGen},
            {"tablet", TabletId},
            {"debug", ScanIterator ? ScanIterator->DebugString() : Default<TString>()},
            {"last", LastResultInstant});
    }
    const bool ok = !!FinishInstant || !ScanIterator || !ChunksLimiter.HasMore() || ScanCountersPool.InWaiting();
    AFL_VERIFY_DEBUG(ok)
    ("finished", ScanIterator->Finished())("scan_actor_id", ScanActorId)("tx_id", TxId)("scan_id", ScanId)("gen", ScanGen)("tablet", TabletId)(
        "debug", ScanIterator->DebugString())("counters", ScanCountersPool.DebugString());
    if (!ok) {
        YDB_LOG_CRIT_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"error", "CheckHanging"},
            {"scanActorId", ScanActorId},
            {"txId", TxId},
            {"scanId", ScanId},
            {"gen", ScanGen},
            {"tablet", TabletId},
            {"debug", ScanIterator->DebugString()},
            {"counters", ScanCountersPool.DebugString()});
        ScanCountersPool.OnHangingRequestDetected();
    }
}

void TColumnShardScan::HandleScan(TEvents::TEvWakeup::TPtr& /*ev*/) {
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "guard execution timeout"},
        {"scanActorId", ScanActorId});
    CheckHanging(true);
    if (!AckReceivedInstant && TMonotonic::Now() >= GetComputeDeadline()) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "scan_termination"},
            {"deadline", GetComputeDeadline()},
            {"timeout", Timeout});
        SendScanError("ColumnShard scanner timeout: HAS_ACK=0");
        Finish(NColumnShard::TScanCounters::EStatusFinish::Deadline);
    } else {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "scan_continue"},
            {"deadline", GetComputeDeadlineOptional()},
            {"timeout", Timeout},
            {"now", TMonotonic::Now()});
        ScheduleWakeup(TMonotonic::Now() + Timeout / 5);
    }
}

bool TColumnShardScan::ProduceResults() noexcept {
    auto g = Stats->MakeGuard("ProduceResults", IS_INFO_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN));
    //    TLogContextGuard gLogging(NActors::TLogContextBuilder::Build()("method", "produce result"));

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"stage", "start"},
        {"iterator", ScanIterator->DebugString()});
    Y_ABORT_UNLESS(!Finished);
    Y_ABORT_UNLESS(ScanIterator);

    // Stop a scan whose transaction can no longer commit: nobody will ever see its rows. Conflicts are
    // detected while the scan runs, so this has to be re-checked as results come, not only once.
    if (ReadMetadataRange->HasWritesAndBroken()) {
        SendScanAborted();
        Finish(NColumnShard::TScanCounters::EStatusFinish::BrokenLock);
        return false;
    }

    if (ScanIterator->Finished()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "scan iterator is finished"},
            {"iterator", ScanIterator->DebugString()});
        return false;
    }

    if (!ChunksLimiter.HasMore()) {
        ScanIterator->PrepareResults();
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "limit exhausted"},
            {"limit", ChunksLimiter.DebugString()});
        return false;
    }

    auto resultConclusion = ScanIterator->GetBatch();
    if (resultConclusion.IsFail()) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "got error"},
            {"iterator", ScanIterator->DebugString()},
            {"message", resultConclusion.GetErrorMessage()});
        SendScanError(resultConclusion.GetErrorMessage());
        Finish(NColumnShard::TScanCounters::EStatusFinish::IteratorInternalErrorResult);
        return false;
    }

    std::unique_ptr<TPartialReadResult> resultOpt = resultConclusion.DetachResult();
    if (!resultOpt) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "no data is ready yet"},
            {"iterator", ScanIterator->DebugString()});
        return false;
    }

    auto& result = *resultOpt;

    if (!result.GetRecordsCount()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "got empty batch"},
            {"iterator", ScanIterator->DebugString()});
        return true;
    }

    {
        auto shardedBatch = result.ExtractShardedBatch();
        auto batch = shardedBatch.ExtractRecordBatch();
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "ready result"},
            {"iterator", ScanIterator->DebugString()},
            {"columns", batch->num_columns()},
            {"rows", batch->num_rows()});

        AFL_VERIFY(DataFormat == NKikimrDataEvents::FORMAT_ARROW);

        MakeResult(0);
        if (shardedBatch.IsSharded()) {
            YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                {"event", "compute_sharding_success"},
                {"count", shardedBatch.GetSplittedByShards().size()},
                {"info", ComputeShardingPolicy.DebugString()});
            Result->SplittedBatches = shardedBatch.GetSplittedByShards();
        } else {
            if (ComputeShardingPolicy.IsEnabled()) {
                YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                    {"event", "compute_sharding_problems"},
                    {"info", ComputeShardingPolicy.DebugString()});
            }
        }
        TMemoryProfileGuard mGuard("SCAN_PROFILE::RESULT::TO_KQP", IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN_MEMORY));
        Rows += batch->num_rows();
        Bytes += NArrow::GetTableDataSize(batch);

        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "data_format"},
            {"batchSize", NArrow::GetTableDataSize(Result->ArrowBatch)},
            {"numRows", batch->num_rows()},
            {"batchColumns", JoinSeq(",", batch->schema()->field_names())});
        Result->ArrowBatch = std::move(batch);
    }
    if (CurrentLastReadKey && result.GetScanCursor()->GetPKCursor() && CurrentLastReadKey->GetPKCursor()) {
        auto pNew = result.GetScanCursor()->GetPKCursor();
        auto pOld = CurrentLastReadKey->GetPKCursor();
        if (ReadMetadataRange->IsAscSorted()) {
            AFL_VERIFY(*pOld <= *pNew)("old", pOld->DebugString())("new", pNew->DebugString());
        } else if (ReadMetadataRange->IsDescSorted()) {
            AFL_VERIFY(*pNew <= *pOld)("old", pOld->DebugString())("new", pNew->DebugString());
        }
    }
    CurrentLastReadKey = result.GetScanCursor();

    if (CurrentLastReadKey->GetPKCursor()) {
        Result->LastKey = ConvertLastKey(CurrentLastReadKey->GetPKCursor()->ToBatch());
    }
    Result->LastCursorProto = CurrentLastReadKey->SerializeToProto();
    SendResult(false, false, result.GetSourceId());
    ScanIterator->OnSentDataFromInterval(result.GetNotFinishedInterval());
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"stage", "finished"},
        {"iterator", ScanIterator->DebugString()});
    return true;
}

void TColumnShardScan::ContinueProcessing() {
    if (!ScanIterator) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "ContinueProcessing"},
            {"stage", "iterator is not initialized"});
        return;
    }
    // Send new results if there is available capacity
    while (ScanIterator && ProduceResults()) {
    }
    if (!!AckReceivedInstant) {
        LastResultInstant = TMonotonic::Now();
    }

    if (ScanIterator) {
        // Switch to the next range if the current one is finished
        if (ScanIterator->Finished()) {
            if (ChunksLimiter.HasMore()) {
                auto g = Stats->MakeGuard("Finish");
                MakeResult();
                SendResult(false, true);
                Finish(NColumnShard::TScanCounters::EStatusFinish::Success);
            }
        } else {
            while (true) {
                TConclusion<bool> hasMoreData = ScanIterator->ReadNextInterval();
                if (hasMoreData.IsFail()) {
                    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                        {"event", "ContinueProcessing"},
                        {"error", hasMoreData.GetErrorMessage()});
                    SendScanError("iterator_error:" + hasMoreData.GetErrorMessage());
                    return Finish(NColumnShard::TScanCounters::EStatusFinish::IteratorInternalErrorScan);
                } else if (!*hasMoreData) {
                    break;
                }
            }
        }
    }
    CheckHanging(false);
}

void TColumnShardScan::MakeResult(size_t reserveRows /*= 0*/) {
    if (!Finished && !Result) {
        Result = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(ScanId, ScanGen);
        if (reserveRows) {
            Y_ABORT_UNLESS(DataFormat != NKikimrDataEvents::FORMAT_ARROW);
            Result->Rows.reserve(reserveRows);
        }
    }
}

void TColumnShardScan::AddRow(const TConstArrayRef<TCell>& row) {
    Result->Rows.emplace_back(TOwnedCellVec::Make(row));
    ++Rows;

    // NOTE: Some per-row overhead to deal with the case when no columns were requested
    Bytes += std::max((ui64)8, (ui64)Result->Rows.back().DataSize());
}

NKikimr::TOwnedCellVec TColumnShardScan::ConvertLastKey(const std::shared_ptr<arrow::RecordBatch>& lastReadKey) {
    Y_ABORT_UNLESS(lastReadKey, "last key must be passed");

    struct TSingeRowWriter: public IRowWriter {
        TOwnedCellVec Row;
        bool Done = false;

        void AddRow(const TConstArrayRef<TCell>& row) override {
            Y_ABORT_UNLESS(!Done);
            Row = TOwnedCellVec::Make(row);
            Done = true;
        }
    } singleRowWriter;

    NArrow::TArrowToYdbConverter converter(KeyYqlSchema, singleRowWriter, false, false);
    TString errStr;
    bool ok = converter.Process(*lastReadKey, errStr);
    Y_ABORT_UNLESS(ok, "%s", errStr.c_str());

    Y_ABORT_UNLESS(singleRowWriter.Done);
    return singleRowWriter.Row;
}

bool TColumnShardScan::SendResult(bool pageFault, bool lastBatch, ui64 sourceId) {
    if (Finished) {
        return true;
    }

    Result->PageFault = pageFault;
    Result->PageFaults = PageFaults;
    Result->Finished = lastBatch;
    if (ScanIterator) {
        Result->AvailablePacks = ScanIterator->GetAvailableResultsCount();
    }

    PageFaults = 0;

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "send_data"},
        {"computeActorId", ScanComputeActorId},
        {"bytes", Bytes},
        {"rows", Rows},
        {"faults", Result->PageFaults},
        {"finished", Result->Finished},
        {"fault", Result->PageFault},
        {"schema", (Result->ArrowBatch ? Result->ArrowBatch->schema()->ToString() : "")});
    Finished = Result->Finished;
    if (Finished) {
        YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "scan_finished"},
            {"computeActorId", ScanComputeActorId},
            {"packsSum", PacksSum},
            {"bytes", Bytes},
            {"bytesSum", BytesSum},
            {"rows", Rows},
            {"rowsSum", RowsSum},
            {"faults", Result->PageFaults},
            {"finished", Result->Finished},
            {"fault", Result->PageFault},
            {"stats", Stats->ToJson()},
            {"iterator", (ScanIterator ? ScanIterator->DebugString(false) : "NO")});
        Result->StatsOnFinished = std::make_shared<TScanStatsOwner>(ScanIterator->GetStats());
    } else {
        AFL_VERIFY(ChunksLimiter.Take(Bytes));
        Result->RequestedBytesLimitReached = !ChunksLimiter.HasMore();
        AFL_VERIFY(AckReceivedInstant);
        ScanCountersPool.AckWaitingInfo(TMonotonic::Now() - *AckReceivedInstant);
    }
    ReadMetadataRange->OnReplyConstruction(TabletId, *Result);
    AckReceivedInstant.reset();
    LastResultInstant = TMonotonic::Now();

    Result->CpuTime = ScanCountersPool.GetExecutionDuration();
    Result->CurrentStats = GetScanStats();
    Result->WaitTime = WaitTime;
    Result->RawBytes = ScanCountersPool.GetRawBytes();

    if (AppDataVerified().ColumnShardConfig.GetCombineChunksInResult() && Result->ArrowBatch) {
        for (const auto& column : Result->ArrowBatch->columns()) {
            if (column->num_chunks() > 1) {
                Result->ArrowBatch = Result->ArrowBatch->CombineChunks().ValueOr(Result->ArrowBatch);
                break;
            }
        }
    }

    Result->ArrowBatch = NArrow::ClaimMemoryOwnership(Result->ArrowBatch);

    LWTRACK(SendResult, *ScanOrbit, PathId, TabletId, TxId, ScanId, sourceId, Result->GetRowsCount(),
        (Result->ArrowBatch ? NArrow::GetTableDataSize(Result->ArrowBatch) : 0), Result->CpuTime, Result->WaitTime, TInstant::Now() - LastSend,
        Result->Finished);
    Send(ScanComputeActorId, Result.Release(), IEventHandle::FlagTrackDelivery);   // TODO: FlagSubscribeOnSession ?
    LastSend = TInstant::Now();

    if (Finished || ++BuildResultCounter % 100 == 0) {
        ReportStats();
    }

    return true;
}

void TColumnShardScan::SendScanError(const TString& reason) {
    AFL_VERIFY(reason);
    const TString msg = TStringBuilder() << "Scan failed at tablet " << TabletId << ", reason: " + reason;

    auto ev = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>(ScanGen, TabletId);
    ev->Record.SetStatus(Ydb::StatusIds::GENERIC_ERROR);
    auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_RESULT_UNAVAILABLE, msg);
    NYql::IssueToMessage(issue, ev->Record.MutableIssues()->Add());
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "scan_finish"},
        {"computeActorId", ScanComputeActorId},
        {"stats", Stats->ToJson()},
        {"iterator", (ScanIterator ? ScanIterator->DebugString(false) : "NO")},
        {"reason", reason});

    Send(ScanComputeActorId, ev.Release());
}

void TColumnShardScan::SendScanAborted() {
    // Same answer datashard gives a read on a broken write lock: the rows would be inconsistent, and the
    // transaction cannot commit anyway, so abort instead of returning them.
    const TString msg = TStringBuilder() << "Read conflict with concurrent transaction at tablet " << TabletId;
    auto ev = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>(ScanGen, TabletId);
    ev->Record.SetStatus(Ydb::StatusIds::ABORTED);
    auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED, msg);
    NYql::IssueToMessage(issue, ev->Record.MutableIssues()->Add());
    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "scan_aborted"},
        {"computeActorId", ScanComputeActorId},
        {"reason", msg});

    Send(ScanComputeActorId, ev.Release());
}

void TColumnShardScan::Finish(const NColumnShard::TScanCounters::EStatusFinish status) {
    if (AppDataVerified().ColumnShardConfig.GetEnableDiagnostics()) {
        auto scanIteratorDiagnostics = ScanIterator ? ScanIterator->DebugString(true) : TString(NoScanIteratorDiagnostics);
        Send(ScanDiagnosticsActorId,
            std::make_unique<NColumnShard::TEvPrivate::TEvReportScanIteratorDiagnostics>(RequestCookie, std::move(scanIteratorDiagnostics)));
    }
    const TString iteratorDebugString = ScanIterator ? ScanIterator->DebugString(false) : "NO";
    ScanIterator.reset();
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "Scan finished for tablet",
        {"scanActorId", ScanActorId},
        {"tabletId", TabletId});
    Send(ColumnShardActorId, new NColumnShard::TEvPrivate::TEvReadFinished(RequestCookie, TxId));
    AFL_VERIFY(StartInstant);
    FinishInstant = TMonotonic::Now();
    ScanCountersPool.OnScanFinished(status, *FinishInstant - *StartInstant);
    ReportStats();
    YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "scan_finish"},
        {"computeActorId", ScanComputeActorId},
        {"stats", Stats->ToJson()},
        {"iterator", iteratorDebugString});
    PassAway();
}

void TColumnShardScan::ReportStats() {
    Send(ColumnShardActorId, new NColumnShard::TEvPrivate::TEvScanStats(Rows, Bytes));
    Rows = 0;
    Bytes = 0;
}

void TColumnShardScan::ScheduleWakeup(const TMonotonic deadline) {
    if (deadline != TMonotonic::Max()) {
        Schedule(deadline, new TEvents::TEvWakeup);
    }
}

TMonotonic TColumnShardScan::GetScanDeadline() const {
    AFL_VERIFY(!!AckReceivedInstant);
    return *AckReceivedInstant + SCAN_HARD_TIMEOUT;
}

TMonotonic TColumnShardScan::GetComputeDeadline() const {
    auto result = GetComputeDeadlineOptional();
    AFL_VERIFY(!!result);
    return *result;
}

std::optional<TMonotonic> TColumnShardScan::GetComputeDeadlineOptional() const {
    if (AckReceivedInstant) {
        return std::nullopt;
    }
    return (LastResultInstant ? *LastResultInstant : *StartInstant) + Timeout;
}

}   // namespace NKikimr::NOlap::NReader
=======
#include "actor.h"

#include <ydb/core/formats/arrow/reader/position.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/engines/reader/tracing/probes.h>
#include <ydb/core/tx/columnshard/resource_subscriber/actor.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>

#include <yql/essentials/core/issue/yql_issue.h>

namespace NKikimr::NOlap::NReader {

constexpr TStringBuf NoScanIteratorDiagnostics = "NO";

NKqp::TScanStatistics TColumnShardScan::GetScanStats() {
    TVector<NKqp::TPerStepScanStatistics> timesPerStep = [&] {
        auto cnt = ScanCountersPool.ReadStepsCounters();
        TVector<NKqp::TPerStepScanStatistics> timesPerStep;
        for (auto& [k, v] : cnt) {
            NKqp::TPerStepScanStatistics stats;
            stats.StepName = k;
            stats.IntegralExecutionDuration = v.ExecutionDuration;
            stats.IntegralWaitDuration = v.WaitDuration;
            ui64& prevBytes = PreviousPerStepBytesMeasurement[k];
            ui64 thisBytes = v.RawBytesRead;
            stats.DeltaRawBytesRead = thisBytes - prevBytes;
            prevBytes = thisBytes;
            timesPerStep.emplace_back(stats);
        }
        return timesPerStep;
    }();
    Sort(timesPerStep, [](const auto& l, const auto& r) {
        return l.StepName < r.StepName;
    });
    NKqp::TScanStatistics stats;
    int index = 0;
    for (auto& v : timesPerStep) {
        stats.emplace(index, std::move(v));
        index++;
    }
    return stats;
}

LWTRACE_USING(YDB_CS_SCAN);

constexpr TDuration SCAN_HARD_TIMEOUT = TDuration::Minutes(60);
constexpr TDuration COMPUTE_HARD_TIMEOUT = TDuration::Minutes(10);

void TColumnShardScan::PassAway() {
    TDuration duration = StartInstant ? TDuration::MilliSeconds((TMonotonic::Now() - *StartInstant).MilliSeconds()) : TDuration::Zero();
    LWTRACK(ScanFinished, *ScanOrbit, PathId, TabletId, TxId, ScanId, duration, TotalRowsCount, TotalPartialSourcesCount, TotalBlobBytes,
        TotalRawBytes);
    Send(ResourceSubscribeActorId, new TEvents::TEvPoisonPill);
    IActor::PassAway();
}

TColumnShardScan::TColumnShardScan(const TActorId& columnShardActorId, const TActorId& scanComputeActorId,
    const TActorId& scanDiagnosticsActorId, const std::shared_ptr<IStoragesManager>& storagesManager,
    const std::shared_ptr<NDataAccessorControl::IDataAccessorsManager>& dataAccessorsManager,
    const std::shared_ptr<NColumnFetching::TColumnDataManager>& columnDataManager, const TComputeShardingPolicy& computeShardingPolicy,
    ui32 scanId, ui64 txId, ui32 scanGen, ui64 requestCookie, ui64 tabletId, TDuration timeout,
    const TReadMetadataBase::TConstPtr& readMetadataRange, NKikimrDataEvents::EDataFormat dataFormat,
    const NColumnShard::TScanCounters& scanCountersPool, const NConveyorComposite::TCPULimitsConfig& cpuLimits,
    std::shared_ptr<NLWTrace::TOrbit> orbit, ui64 pathId, std::optional<NKqp::NScheduler::NHdrf::TFullPoolId> schedulerPool)
    : StoragesManager(storagesManager)
    , DataAccessorsManager(dataAccessorsManager)
    , ColumnDataManager(columnDataManager)
    , ScanOrbit(std::move(orbit))
    , PathId(pathId)
    , SchedulerPool(std::move(schedulerPool))
    , ColumnShardActorId(columnShardActorId)
    , ScanComputeActorId(scanComputeActorId)
    , ScanDiagnosticsActorId(scanDiagnosticsActorId)
    , BlobCacheActorId(NBlobCache::MakeBlobCacheServiceId())
    , ScanId(scanId)
    , TxId(txId)
    , ScanGen(scanGen)
    , RequestCookie(requestCookie)
    , DataFormat(dataFormat)
    , TabletId(tabletId)
    , CPULimits(cpuLimits)
    , ReadMetadataRange(readMetadataRange)
    , Timeout(timeout ? timeout : COMPUTE_HARD_TIMEOUT)
    , ScanCountersPool(scanCountersPool, TValidator::CheckNotNull(ReadMetadataRange)->GetProgram().GetGraphOptional())
    , Stats(NTracing::TTraceClient::GetLocalClient("SHARD", ::ToString(TabletId) /*, "SCAN_TXID:" + ::ToString(TxId)*/))
    , ComputeShardingPolicy(computeShardingPolicy)
{
    YDB_LOG_VERIFY(ReadMetadataRange);
    KeyYqlSchema = ReadMetadataRange->GetKeyYqlSchema();
}

void TColumnShardScan::Bootstrap(const TActorContext& ctx) {
    //    TLogContextGuard gLogging(NActors::TLogContextBuilder::Build(NKikimrServices::TX_COLUMNSHARD_SCAN) ("SelfId", SelfId())(
    //        "TabletId", TabletId)("ScanId", ScanId)("TxId", TxId)("ScanGen", ScanGen));
    auto g = Stats->MakeGuard("bootstrap");
    ScanActorId = ctx.SelfID;

    Y_ABORT_UNLESS(!ScanIterator);
    ResourceSubscribeActorId = ctx.Register(new NResourceBroker::NSubscribe::TActor(TabletId, SelfId()));

    std::shared_ptr<TReadContext> context =
        std::make_shared<TReadContext>(StoragesManager, DataAccessorsManager, ColumnDataManager, ScanCountersPool, ReadMetadataRange, SelfId(),
            ResourceSubscribeActorId, ComputeShardingPolicy, ScanId, CPULimits, ScanOrbit, TxId, SchedulerPool);
    ScanIterator = ReadMetadataRange->StartScan(context);
    auto startResult = ScanIterator->Start();
    StartInstant = TMonotonic::Now();
    if (!startResult) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "BootstrapError"},
            {"error", startResult.GetErrorMessage()});
        SendScanError("scanner_start_error:" + startResult.GetErrorMessage());
        Finish(NColumnShard::TScanCounters::EStatusFinish::ProblemOnStart);
    } else {
        ScheduleWakeup(TMonotonic::Now() + Timeout / 5);

        // propagate self actor id // TODO: FlagSubscribeOnSession ?
        Send(ScanComputeActorId, new NKqp::TEvKqpCompute::TEvScanInitActor(ScanId, ctx.SelfID, ScanGen, TabletId, true),
            IEventHandle::FlagTrackDelivery);

        Become(&TColumnShardScan::StateScan);
        ContinueProcessing();
    }
}

void TColumnShardScan::HandleScan(NColumnShard::TEvPrivate::TEvTaskProcessedResult::TPtr& ev) {
    TDuration delta = TDuration::Zero();
    if (ChunksLimiter.HasMore()) {
        delta = TInstant::Now() - StartWaitTime;
        WaitTime += delta;
    }
    StartWaitTime = TInstant::Now();
    TotalBlobBytes += ev->Get()->GetBlobBytes();
    TotalRawBytes += ev->Get()->GetRawBytes();
    TotalRowsCount += ev->Get()->GetFilteredRows();
    if (ev->Get()->GetSourceId() > 0) {
        ++TotalPartialSourcesCount;
        LWTRACK(ScanFinishSource, *ScanOrbit, PathId, TabletId, TxId, ScanId, (ui64)ev->Get()->GetSourceId(), ev->Get()->GetBlobBytes(),
            ev->Get()->GetRawBytes(), ev->Get()->GetFilteredRows(), ev->Get()->GetTotalRows(), ev->Get()->GetTotalReservedBytes());
    }
    auto g = Stats->MakeGuard("task_result", IS_INFO_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN));
    auto& result = ev->Get()->MutableResult();
    if (result.IsFail()) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "TEvTaskProcessedResult"},
            {"error", result.GetErrorMessage()});
        SendScanError("task_error:" + result.GetErrorMessage());
        Finish(NColumnShard::TScanCounters::EStatusFinish::ConveyorInternalError);
    } else {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "TEvTaskProcessedResult"});
        if (!ScanIterator->Finished()) {
            ScanIterator->Apply(result.GetResult());
        }
    }
    ContinueProcessing();
}

void TColumnShardScan::HandleScan(NKqp::TEvKqpCompute::TEvScanDataAck::TPtr& ev) {
    auto ackProcessingGuard = ScanCountersPool.GetResultsForReplyGuard();
    StartWaitTime = TInstant::Now();
    auto g = Stats->MakeGuard("ack", IS_INFO_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN));

    LWTRACK(AckReceived, *ScanOrbit, PathId, TabletId, TxId, ScanId,
        LastResultInstant ? TDuration::MilliSeconds((TMonotonic::Now() - *LastResultInstant).MilliSeconds()) : TDuration::Zero());

    YDB_LOG_VERIFY(!AckReceivedInstant);
    AckReceivedInstant = TMonotonic::Now();

    YDB_LOG_VERIFY(ev->Get()->Generation == ScanGen,
        {"evGen", ev->Get()->Generation},
        {"scanGen", ScanGen});

    ChunksLimiter = TChunksLimiter(ev->Get()->FreeSpace, ev->Get()->MaxChunksCount);
    YDB_LOG_VERIFY(ev->Get()->MaxChunksCount == 1);
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "TEvScanDataAck"},
        {"info", ChunksLimiter.DebugString()});
    if (ScanIterator) {
        if (!!ScanIterator->GetAvailableResultsCount() && !*ScanIterator->GetAvailableResultsCount()) {
            ScanCountersPool.OnEmptyAck();
        } else {
            ScanCountersPool.OnNotEmptyAck();
        }
    }
    ContinueProcessing();
}

void TColumnShardScan::HandleScan(NKqp::TEvKqpCompute::TEvScanPing::TPtr&) {
    if (!AckReceivedInstant) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "ping_from_kqp"});
        LastResultInstant = TMonotonic::Now();
    }
}

void TColumnShardScan::HandleScan(NActors::TEvents::TEvPoison::TPtr& /*ev*/) noexcept {
    AbortReason = "poisoned";
    Finish(NColumnShard::TScanCounters::EStatusFinish::Poisoned);
}

void TColumnShardScan::HandleScan(NKqp::TEvKqp::TEvAbortExecution::TPtr& ev) noexcept {
    auto& msg = ev->Get()->Record;
    const TString reason = ev->Get()->GetIssues().ToOneLineString();

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "Scan got AbortExecution",
        {"scanActorId", ScanActorId},
        {"txId", TxId},
        {"scanId", ScanId},
        {"gen", ScanGen},
        {"tablet", TabletId},
        {"code", NYql::NDqProto::StatusIds_StatusCode_Name(msg.GetStatusCode())},
        {"reason", reason});

    AbortReason = std::move(reason);
    Finish(NColumnShard::TScanCounters::EStatusFinish::ExternalAbort);
}

void TColumnShardScan::HandleScan(TEvents::TEvUndelivered::TPtr& ev) {
    ui32 eventType = ev->Get()->SourceType;
    switch (eventType) {
        case NKqp::TEvKqpCompute::TEvScanInitActor::EventType:
            AbortReason = "init failed";
            break;
        case NKqp::TEvKqpCompute::TEvScanData::EventType:
            AbortReason = "failed to send data batch";
            break;
    }

    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "Scan undelivered",
        {"scanActorId", ScanActorId},
        {"event", eventType},
        {"txId", TxId},
        {"scanId", ScanId},
        {"gen", ScanGen},
        {"tablet", TabletId},
        {"reason", ev->Get()->Reason},
        {"description", AbortReason});

    Finish(NColumnShard::TScanCounters::EStatusFinish::UndeliveredEvent);
}

void TColumnShardScan::CheckHanging(const bool logging) const {
    if (logging) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD, "",
            {"HASACK", AckReceivedInstant},
            {"fi", FinishInstant},
            {"si", !!ScanIterator},
            {"finished", ScanIterator ? ScanIterator->Finished() : true},
            {"hasMore", ChunksLimiter.HasMore()},
            {"inWaiting", ScanCountersPool.InWaiting()},
            {"countersWaiting", ScanCountersPool.DebugString()},
            {"scanActorId", ScanActorId},
            {"txId", TxId},
            {"scanId", ScanId},
            {"gen", ScanGen},
            {"tablet", TabletId},
            {"debug", ScanIterator ? ScanIterator->DebugString() : Default<TString>()},
            {"last", LastResultInstant});
    }
    const bool ok = !!FinishInstant || !ScanIterator || !ChunksLimiter.HasMore() || ScanCountersPool.InWaiting();
    YDB_LOG_VERIFY_DEBUG(ok,
        {"finished", ScanIterator->Finished()},
        {"scanActorId", ScanActorId},
        {"txId", TxId},
        {"scanId", ScanId},
        {"gen", ScanGen},
        {"tablet", TabletId},
        {"debug", ScanIterator->DebugString()},
        {"counters", ScanCountersPool.DebugString()});
    if (!ok) {
        YDB_LOG_CRIT_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"error", "CheckHanging"},
            {"scanActorId", ScanActorId},
            {"txId", TxId},
            {"scanId", ScanId},
            {"gen", ScanGen},
            {"tablet", TabletId},
            {"debug", ScanIterator->DebugString()},
            {"counters", ScanCountersPool.DebugString()});
        ScanCountersPool.OnHangingRequestDetected();
    }
}

void TColumnShardScan::HandleScan(TEvents::TEvWakeup::TPtr& /*ev*/) {
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "guard execution timeout"},
        {"scanActorId", ScanActorId});
    CheckHanging(true);
    if (!AckReceivedInstant && TMonotonic::Now() >= GetComputeDeadline()) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "scan_termination"},
            {"deadline", GetComputeDeadline()},
            {"timeout", Timeout});
        SendScanError("ColumnShard scanner timeout: HAS_ACK=0");
        Finish(NColumnShard::TScanCounters::EStatusFinish::Deadline);
    } else {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "scan_continue"},
            {"deadline", GetComputeDeadlineOptional()},
            {"timeout", Timeout},
            {"now", TMonotonic::Now()});
        ScheduleWakeup(TMonotonic::Now() + Timeout / 5);
    }
}

bool TColumnShardScan::ProduceResults() noexcept {
    try {
        return ProduceResultsImpl();
    } catch (...) {
        OnUnexpectedException(CurrentExceptionMessage());
        return false;
    }
}

void TColumnShardScan::OnUnexpectedException(const TString& message) {
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "exception_on_scan"},
        {"message", message},
        {"finished", Finished});
    if (FinishInstant) {
        return;
    }
    if (!Finished) {
        SendScanError("exception on scan: " + message);
    }
    Finish(NColumnShard::TScanCounters::EStatusFinish::IteratorInternalErrorResult);
}

bool TColumnShardScan::ProduceResultsImpl() {
    auto g = Stats->MakeGuard("ProduceResults", IS_INFO_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN));
    //    TLogContextGuard gLogging(NActors::TLogContextBuilder::Build()("method", "produce result"));

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"stage", "start"},
        {"iterator", ScanIterator->DebugString()});
    Y_ABORT_UNLESS(!Finished);
    Y_ABORT_UNLESS(ScanIterator);

    // Stop a scan whose transaction can no longer commit: nobody will ever see its rows. Conflicts are
    // detected while the scan runs, so this has to be re-checked as results come, not only once.
    if (ReadMetadataRange->HasWritesAndBroken()) {
        SendScanAborted();
        Finish(NColumnShard::TScanCounters::EStatusFinish::BrokenLock);
        return false;
    }

    if (ScanIterator->Finished()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "scan iterator is finished"},
            {"iterator", ScanIterator->DebugString()});
        return false;
    }

    if (!ChunksLimiter.HasMore()) {
        ScanIterator->PrepareResults();
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "limit exhausted"},
            {"limit", ChunksLimiter.DebugString()});
        return false;
    }

    auto resultConclusion = ScanIterator->GetBatch();
    if (resultConclusion.IsFail()) {
        YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "got error"},
            {"iterator", ScanIterator->DebugString()},
            {"message", resultConclusion.GetErrorMessage()});
        SendScanError(resultConclusion.GetErrorMessage());
        Finish(NColumnShard::TScanCounters::EStatusFinish::IteratorInternalErrorResult);
        return false;
    }

    std::unique_ptr<TPartialReadResult> resultOpt = resultConclusion.DetachResult();
    if (!resultOpt) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "no data is ready yet"},
            {"iterator", ScanIterator->DebugString()});
        return false;
    }

    auto& result = *resultOpt;

    if (!result.GetRecordsCount()) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "got empty batch"},
            {"iterator", ScanIterator->DebugString()});
        return true;
    }

    {
        auto shardedBatch = result.ExtractShardedBatch();
        auto batch = shardedBatch.ExtractRecordBatch();
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "ready result"},
            {"iterator", ScanIterator->DebugString()},
            {"columns", batch->num_columns()},
            {"rows", batch->num_rows()});

        YDB_LOG_VERIFY(DataFormat == NKikimrDataEvents::FORMAT_ARROW);

        MakeResult(0);
        if (shardedBatch.IsSharded()) {
            YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                {"event", "compute_sharding_success"},
                {"count", shardedBatch.GetSplittedByShards().size()},
                {"info", ComputeShardingPolicy.DebugString()});
            Result->SplittedBatches = shardedBatch.GetSplittedByShards();
        } else {
            if (ComputeShardingPolicy.IsEnabled()) {
                YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                    {"event", "compute_sharding_problems"},
                    {"info", ComputeShardingPolicy.DebugString()});
            }
        }
        TMemoryProfileGuard mGuard("SCAN_PROFILE::RESULT::TO_KQP", IS_DEBUG_LOG_ENABLED(NKikimrServices::TX_COLUMNSHARD_SCAN_MEMORY));
        Rows += batch->num_rows();
        Bytes += NArrow::GetTableDataSize(batch);

        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"stage", "data_format"},
            {"batchSize", NArrow::GetTableDataSize(Result->ArrowBatch)},
            {"numRows", batch->num_rows()},
            {"batchColumns", JoinSeq(",", batch->schema()->field_names())});
        Result->ArrowBatch = std::move(batch);
    }
    if (CurrentLastReadKey && result.GetScanCursor()->GetPKCursor() && CurrentLastReadKey->GetPKCursor()) {
        auto pNew = result.GetScanCursor()->GetPKCursor();
        auto pOld = CurrentLastReadKey->GetPKCursor();
        if (ReadMetadataRange->IsAscSorted()) {
            YDB_LOG_VERIFY(*pOld <= *pNew,
                {"old", pOld->DebugString()},
                {"new", pNew->DebugString()});
        } else if (ReadMetadataRange->IsDescSorted()) {
            YDB_LOG_VERIFY(*pNew <= *pOld,
                {"old", pOld->DebugString()},
                {"new", pNew->DebugString()});
        }
    }
    CurrentLastReadKey = result.GetScanCursor();

    if (CurrentLastReadKey->GetPKCursor()) {
        Result->LastKey = ConvertLastKey(CurrentLastReadKey->GetPKCursor()->ToBatch());
    }
    Result->LastCursorProto = CurrentLastReadKey->SerializeToProto();
    SendResult(false, false, result.GetSourceId());
    ScanIterator->OnSentDataFromInterval(result.GetNotFinishedInterval());
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"stage", "finished"},
        {"iterator", ScanIterator->DebugString()});
    return true;
}

void TColumnShardScan::ContinueProcessing() {
    if (!ScanIterator) {
        YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "ContinueProcessing"},
            {"stage", "iterator is not initialized"});
        return;
    }
    // Send new results if there is available capacity
    while (ScanIterator && ProduceResults()) {
    }
    if (!!AckReceivedInstant) {
        LastResultInstant = TMonotonic::Now();
    }

    if (ScanIterator) {
        // Switch to the next range if the current one is finished
        if (ScanIterator->Finished()) {
            if (ChunksLimiter.HasMore()) {
                auto g = Stats->MakeGuard("Finish");
                MakeResult();
                SendResult(false, true);
                Finish(NColumnShard::TScanCounters::EStatusFinish::Success);
            }
        } else {
            while (true) {
                TConclusion<bool> hasMoreData = ScanIterator->ReadNextInterval();
                if (hasMoreData.IsFail()) {
                    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
                        {"event", "ContinueProcessing"},
                        {"error", hasMoreData.GetErrorMessage()});
                    SendScanError("iterator_error:" + hasMoreData.GetErrorMessage());
                    return Finish(NColumnShard::TScanCounters::EStatusFinish::IteratorInternalErrorScan);
                } else if (!*hasMoreData) {
                    break;
                }
            }
        }
    }
    CheckHanging(false);
}

void TColumnShardScan::MakeResult(size_t reserveRows /*= 0*/) {
    if (!Finished && !Result) {
        Result = MakeHolder<NKqp::TEvKqpCompute::TEvScanData>(ScanId, ScanGen);
        if (reserveRows) {
            Y_ABORT_UNLESS(DataFormat != NKikimrDataEvents::FORMAT_ARROW);
            Result->Rows.reserve(reserveRows);
        }
    }
}

void TColumnShardScan::AddRow(const TConstArrayRef<TCell>& row) {
    Result->Rows.emplace_back(TOwnedCellVec::Make(row));
    ++Rows;

    // NOTE: Some per-row overhead to deal with the case when no columns were requested
    Bytes += std::max((ui64)8, (ui64)Result->Rows.back().DataSize());
}

NKikimr::TOwnedCellVec TColumnShardScan::ConvertLastKey(const std::shared_ptr<arrow::RecordBatch>& lastReadKey) {
    Y_ABORT_UNLESS(lastReadKey, "last key must be passed");

    struct TSingeRowWriter: public IRowWriter {
        TOwnedCellVec Row;
        bool Done = false;

        void AddRow(const TConstArrayRef<TCell>& row) override {
            Y_ABORT_UNLESS(!Done);
            Row = TOwnedCellVec::Make(row);
            Done = true;
        }
    } singleRowWriter;

    NArrow::TArrowToYdbConverter converter(KeyYqlSchema, singleRowWriter, false, false);
    TString errStr;
    bool ok = converter.Process(*lastReadKey, errStr);
    Y_ABORT_UNLESS(ok, "%s", errStr.c_str());

    Y_ABORT_UNLESS(singleRowWriter.Done);
    return singleRowWriter.Row;
}

bool TColumnShardScan::SendResult(bool pageFault, bool lastBatch, ui64 sourceId) {
    if (Finished) {
        return true;
    }

    Result->PageFault = pageFault;
    Result->PageFaults = PageFaults;
    Result->Finished = lastBatch;
    if (ScanIterator) {
        Result->AvailablePacks = ScanIterator->GetAvailableResultsCount();
    }

    PageFaults = 0;

    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "send_data"},
        {"computeActorId", ScanComputeActorId},
        {"bytes", Bytes},
        {"rows", Rows},
        {"faults", Result->PageFaults},
        {"finished", Result->Finished},
        {"fault", Result->PageFault},
        {"schema", (Result->ArrowBatch ? Result->ArrowBatch->schema()->ToString() : "")});
    if (lastBatch) {
        YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
            {"event", "scan_finished"},
            {"computeActorId", ScanComputeActorId},
            {"packsSum", PacksSum},
            {"bytes", Bytes},
            {"bytesSum", BytesSum},
            {"rows", Rows},
            {"rowsSum", RowsSum},
            {"faults", Result->PageFaults},
            {"finished", Result->Finished},
            {"fault", Result->PageFault},
            {"stats", Stats->ToJson()},
            {"iterator", (ScanIterator ? ScanIterator->DebugString(false) : "NO")});
        Result->StatsOnFinished = std::make_shared<TScanStatsOwner>(ScanIterator->GetStats());
        // TODO: Attach the ColumnShard step counters to the final scan data event.
    } else {
        YDB_LOG_VERIFY(ChunksLimiter.Take(Bytes));
        Result->RequestedBytesLimitReached = !ChunksLimiter.HasMore();
        YDB_LOG_VERIFY(AckReceivedInstant);
        ScanCountersPool.AckWaitingInfo(TMonotonic::Now() - *AckReceivedInstant);
    }
    ReadMetadataRange->OnReplyConstruction(TabletId, *Result);
    AckReceivedInstant.reset();
    LastResultInstant = TMonotonic::Now();

    Result->CpuTime = ScanCountersPool.GetExecutionDuration();
    Result->CurrentStats = GetScanStats();
    Result->WaitTime = WaitTime;
    Result->RawBytes = ScanCountersPool.GetRawBytes();

    if (AppDataVerified().ColumnShardConfig.GetCombineChunksInResult() && Result->ArrowBatch) {
        for (const auto& column : Result->ArrowBatch->columns()) {
            if (column->num_chunks() > 1) {
                Result->ArrowBatch = Result->ArrowBatch->CombineChunks().ValueOr(Result->ArrowBatch);
                break;
            }
        }
    }

    Result->ArrowBatch = NArrow::ClaimMemoryOwnership(Result->ArrowBatch);

    LWTRACK(SendResult, *ScanOrbit, PathId, TabletId, TxId, ScanId, sourceId, Result->GetRowsCount(),
        (Result->ArrowBatch ? NArrow::GetTableDataSize(Result->ArrowBatch) : 0), Result->CpuTime, Result->WaitTime, TInstant::Now() - LastSend,
        Result->Finished);
    Send(ScanComputeActorId, Result.Release(), IEventHandle::FlagTrackDelivery);   // TODO: FlagSubscribeOnSession ?
    Finished = lastBatch;
    LastSend = TInstant::Now();

    if (Finished || ++BuildResultCounter % 100 == 0) {
        ReportStats();
    }

    return true;
}

void TColumnShardScan::SendScanError(const TString& reason) {
    YDB_LOG_VERIFY(reason);
    const TString msg = TStringBuilder() << "Scan failed at tablet " << TabletId << ", reason: " + reason;

    auto ev = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>(ScanGen, TabletId);
    ev->Record.SetStatus(Ydb::StatusIds::GENERIC_ERROR);
    auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_RESULT_UNAVAILABLE, msg);
    NYql::IssueToMessage(issue, ev->Record.MutableIssues()->Add());
    YDB_LOG_ERROR_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "scan_finish"},
        {"computeActorId", ScanComputeActorId},
        {"stats", Stats->ToJson()},
        {"iterator", (ScanIterator ? ScanIterator->DebugString(false) : "NO")},
        {"reason", reason});

    Send(ScanComputeActorId, ev.Release());
    Finished = true;
}

void TColumnShardScan::SendScanAborted() {
    // Same answer datashard gives a read on a broken write lock: the rows would be inconsistent, and the
    // transaction cannot commit anyway, so abort instead of returning them.
    const TString msg = TStringBuilder() << "Read conflict with concurrent transaction at tablet " << TabletId;
    auto ev = MakeHolder<NKqp::TEvKqpCompute::TEvScanError>(ScanGen, TabletId);
    ev->Record.SetStatus(Ydb::StatusIds::ABORTED);
    auto issue = NYql::YqlIssue({}, NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED, msg);
    NYql::IssueToMessage(issue, ev->Record.MutableIssues()->Add());
    YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "scan_aborted"},
        {"computeActorId", ScanComputeActorId},
        {"reason", msg});

    Send(ScanComputeActorId, ev.Release());
    Finished = true;
}

void TColumnShardScan::Finish(const NColumnShard::TScanCounters::EStatusFinish status) {
    if (AppDataVerified().ColumnShardConfig.GetEnableDiagnostics()) {
        auto scanIteratorDiagnostics = ScanIterator ? ScanIterator->DebugString(true) : TString(NoScanIteratorDiagnostics);
        Send(ScanDiagnosticsActorId,
            std::make_unique<NColumnShard::TEvPrivate::TEvReportScanIteratorDiagnostics>(RequestCookie, std::move(scanIteratorDiagnostics)));
    }
    const TString iteratorDebugString = ScanIterator ? ScanIterator->DebugString(false) : "NO";
    ScanIterator.reset();
    YDB_LOG_DEBUG_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "Scan finished for tablet",
        {"scanActorId", ScanActorId},
        {"tabletId", TabletId});
    Send(ColumnShardActorId, new NColumnShard::TEvPrivate::TEvReadFinished(RequestCookie, TxId));
    YDB_LOG_VERIFY(StartInstant);
    FinishInstant = TMonotonic::Now();
    ScanCountersPool.OnScanFinished(status, *FinishInstant - *StartInstant);
    ReportStats();
    YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD_SCAN, "",
        {"event", "scan_finish"},
        {"computeActorId", ScanComputeActorId},
        {"stats", Stats->ToJson()},
        {"iterator", iteratorDebugString});
    PassAway();
}

void TColumnShardScan::ReportStats() {
    Send(ColumnShardActorId, new NColumnShard::TEvPrivate::TEvScanStats(Rows, Bytes));
    Rows = 0;
    Bytes = 0;
}

void TColumnShardScan::ScheduleWakeup(const TMonotonic deadline) {
    if (deadline != TMonotonic::Max()) {
        Schedule(deadline, new TEvents::TEvWakeup);
    }
}

TMonotonic TColumnShardScan::GetScanDeadline() const {
    YDB_LOG_VERIFY(!!AckReceivedInstant);
    return *AckReceivedInstant + SCAN_HARD_TIMEOUT;
}

TMonotonic TColumnShardScan::GetComputeDeadline() const {
    auto result = GetComputeDeadlineOptional();
    YDB_LOG_VERIFY(!!result);
    return *result;
}

std::optional<TMonotonic> TColumnShardScan::GetComputeDeadlineOptional() const {
    if (AckReceivedInstant) {
        return std::nullopt;
    }
    return (LastResultInstant ? *LastResultInstant : *StartInstant) + Timeout;
}

}   // namespace NKikimr::NOlap::NReader
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
