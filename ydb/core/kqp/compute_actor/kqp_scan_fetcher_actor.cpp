#include "kqp_scan_fetcher_actor.h"

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/formats/arrow/size_calcer.h>
#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/stats/cs_scan_stats.h>
#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tx/datashard/range_ops.h>

#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_impl.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NKikimr::NKqp::NScanPrivate {

namespace {

using namespace NYql;
using namespace NYql::NDq;
using namespace NKikimr::NKqp::NComputeActor;

constexpr TDuration REGISTRATION_TIMEOUT = TDuration::Seconds(60);
constexpr TDuration PING_PERIOD = TDuration::Seconds(30);

enum EEvWakeupTag: ui64 {
    ReportCsScanStats = 1,
};

}   // anonymous namespace

TKqpScanFetcherActor::TKqpScanFetcherActor(const TActorId& executerId, ui32 stageId,
    const NKikimrKqp::TKqpSnapshot& snapshot, const TComputeRuntimeSettings& settings,
    std::vector<NActors::TActorId>&& computeActors, const ui64 txId, const TMaybe<ui64> lockTxId, const ui32 lockNodeId,
    const TMaybe<NKikimrDataEvents::ELockMode> lockMode, const TString& databasePath,
    const std::optional<NScheduler::NHdrf::TFullPoolId>& schedulerPool,
    const NKikimrTxDataShard::TKqpTransaction_TScanTaskMeta& meta, const TShardsScanningPolicy& shardsScanningPolicy,
    TIntrusivePtr<TKqpCounters> counters, NWilson::TTraceId traceId,
    const TCPULimits& cpuLimits, const bool useBatchPool, bool createSuspended)
    : ExecuterId(executerId)
    , StageId(stageId)
    , Meta(meta)
    , ScanDataMeta(Meta)
    , RuntimeSettings(settings)
    , DatabasePath(databasePath)
    , SchedulerPool(schedulerPool)
    , TxId(txId)
    , LockTxId(lockTxId)
    , LockNodeId(lockNodeId)
    , LockMode(lockMode)
    , CPULimits(cpuLimits)
    , UseBatchPool(useBatchPool)
    , WaitingForCompute(createSuspended || meta.GetDeferProbeScan())
    , ComputeActorIds(std::move(computeActors))
    , Snapshot(snapshot)
    , ShardsScanningPolicy(shardsScanningPolicy)
    , Counters(counters)
    , ScanSpan(MakeScanTrace(traceId, ScanDataMeta.TablePath))
    , InFlightShards(ScanId, *this, ScanSpan.GetTraceId())
    , InFlightComputes(ComputeActorIds)
    , TableKind(Meta.GetTable().HasTableKind() ? (NKqp::ETableKind)Meta.GetTable().GetTableKind() : NKqp::ETableKind::Unknown) {
    YDB_LOG_ENSURE(!Meta.GetReads().empty());
    YDB_LOG_ENSURE(TableKind != NKqp::ETableKind::SysView);
    YDB_LOG_DEBUG("Created scan fetcher actor",
        {"meta", meta.DebugString()});
    KeyColumnTypes.reserve(Meta.GetKeyColumnTypes().size());
    for (size_t i = 0; i < Meta.KeyColumnTypesSize(); i++) {
        NScheme::TTypeId typeId = Meta.GetKeyColumnTypes().at(i);
        NScheme::TTypeInfo typeInfo = NScheme::NTypeIds::IsParametrizedType(typeId)
                                          ? NScheme::TypeInfoFromProto(typeId, Meta.GetKeyColumnTypeInfos().at(i))
                                          : NScheme::TTypeInfo(typeId);
        KeyColumnTypes.push_back(typeInfo);
    }
}

TVector<NKikimr::TSerializedTableRange> TKqpScanFetcherActor::BuildSerializedTableRanges(
    const NKikimrTxDataShard::TKqpTransaction::TScanTaskMeta::TReadOpMeta& readData) {
    TVector<TSerializedTableRange> resultLocal;
    resultLocal.reserve(readData.GetKeyRanges().size());
    for (const auto& range : readData.GetKeyRanges()) {
        auto& sr = resultLocal.emplace_back(TSerializedTableRange(range));
        if (!range.HasTo()) {
            sr.To = sr.From;
            sr.FromInclusive = sr.ToInclusive = true;
        }
    }
    Y_DEBUG_ABORT_UNLESS(!resultLocal.empty());
    return resultLocal;
}

void TKqpScanFetcherActor::Bootstrap() {
    LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ". ";

    ShardsScanningPolicy.FillRequestScanFeatures(Meta, MaxInFlight, IsAggregationRequest);
    for (const auto& read : Meta.GetReads()) {
        auto& state = PendingShards.emplace_back(TShardState(read.GetShardId()));
        state.Ranges = BuildSerializedTableRanges(read);
    }
    RegistrationStartTime = Now();
    for (auto&& c : ComputeActorIds) {
        Sender<TEvScanExchange::TEvRegisterFetcher>().SendTo(c);
    }
    YDB_LOG_DEBUG("Bootstrapped scan fetcher actor",
        {"event", "bootstrap"},
        {"logPrefix", LogPrefix},
        {"computeActorsCount", ComputeActorIds.size()},
        {"pendingShardsCount", PendingShards.size()},
        {"selfId", SelfId()});
    if (!WaitingForCompute) {
        StartTableScan();
    }
    Become(&TKqpScanFetcherActor::StateFunc);
    Schedule(PING_PERIOD, NActors::NewEvent<NActors::TEvents::TEvWakeup>());
}

void TKqpScanFetcherActor::HandleExecute(TEvScanExchange::TEvAckData::TPtr& ev) {
    RegistrationFinished = true;
    if (!ev->Get()->GetFreeSpace()) {
        // A suspended task or deferred probe cannot accept data yet.
        // Another actor sharing this fetcher may already have resumed.
        return;
    }
    YDB_LOG_DEBUG("Received AckData from compute actor",
        {"event", "AckDataFromCompute"},
        {"logPrefix", LogPrefix},
        {"selfId", SelfId()},
        {"scanId", ScanId},
        {"packsToSend", InFlightComputes.GetPacksToSendCount()},
        {"from", ev->Sender},
        {"pendingShardsCount", PendingShards.size()},
        {"inFlightScansCount", InFlightShards.GetScansCount()},
        {"inFlightShardsCount", InFlightShards.GetShardsCount()});
    InFlightComputes.OnComputeAck(ev->Sender, ev->Get()->GetFreeSpace());
    if (WaitingForCompute) {
        WaitingForCompute = false;
        StartTableScan();
    }
    CheckFinish();
}

void TKqpScanFetcherActor::HandleExecute(TEvScanExchange::TEvTerminateFromCompute::TPtr& ev) {
    YDB_LOG_DEBUG("Received terminate event from compute actor",
        {"event", "TEvTerminateFromCompute"},
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"info", ev->Get()->GetIssues().ToOneLineString()});
    TStringBuilder sb;
    sb << "Send abort execution from compute actor, message: " << ev->Get()->GetIssues().ToOneLineString();

    InFlightShards.AbortAllScanners(sb);
    PassAway();
}

void TKqpScanFetcherActor::HandleExecute(TEvKqpCompute::TEvScanInitActor::TPtr& ev) {
    if (!InFlightShards.IsActive()) {
        return;
    }
    auto& msg = ev->Get()->Record;
    auto scanActorId = ActorIdFromProto(msg.GetScanActorId());
    InFlightShards.RegisterScannerActor(msg.GetTabletId(), msg.GetGeneration(), scanActorId, msg.GetAllowPings());
}

void TKqpScanFetcherActor::HandleExecute(TEvKqpCompute::TEvScanData::TPtr& ev) {
    if (!InFlightShards.IsActive()) {
        return;
    }
    auto state = InFlightShards.GetShardStateByActorId(ev->Sender);
    if (!state || state->Generation != ev->Get()->Generation) {
        return;
    }
    YDB_LOG_ENSURE(state->State == EShardState::Running,
        {"state", state->State},
        {"actorId", state->ActorId},
        {"evSender", ev->Sender});

    if (auto scanner = InFlightShards.GetShardScanner(state->TabletId)) {
        scanner->Trace.OnData(
            ev->Sender.NodeId(), ev->Get()->GetRowsCount(),
            ev->Get()->CpuTime, ev->Get()->WaitTime, ev->Get()->Finished);
    }

    TStringBuilder locks;
    for (const auto& lock : ev->Get()->LocksInfo.Locks) {
        locks << lock.ShortDebugString();
    }

    TStringBuilder brokenLocks;
    for (const auto& lock : ev->Get()->LocksInfo.BrokenLocks) {
        brokenLocks << lock.ShortDebugString();
    }

    YDB_LOG_DEBUG("Received TEvScanData from shard scanner",
        {"logPrefix", LogPrefix},
        {"sender", ev->Sender},
        {"scanId", ev->Get()->ScanId},
        {"finished", ev->Get()->Finished},
        {"locks", locks},
        {"brokenLocks", brokenLocks});

    TInstant startTime = TActivationContext::Now();
    if (ev->Get()->Finished) {
        state->State = EShardState::PostRunning;
    }

    ev->Get()->ArrowBatch = NArrow::ClaimMemoryOwnership(ev->Get()->ArrowBatch);

    PendingScanData.emplace_back(std::make_pair(ev, startTime));

    ProcessScanData();
    CheckFinish();
}

void TKqpScanFetcherActor::HandleExecute(TEvKqpCompute::TEvScanError::TPtr& ev) {
    if (!InFlightShards.IsActive()) {
        return;
    }
    auto& msg = ev->Get()->Record;

    Ydb::StatusIds::StatusCode status = msg.GetStatus();
    TIssues issues;
    IssuesFromMessage(msg.GetIssues(), issues);

    YDB_LOG_WARN("Received EvScanError from shard scanner",
        {"logPrefix", this->LogPrefix},
        {"status", Ydb::StatusIds_StatusCode_Name(status)},
        {"reason", issues},
        {"tabletId", msg.GetTabletId()},
        {"actorId", ev->Sender});

    auto state = InFlightShards.GetShardStateByActorId(ev->Sender);
    if (!state) {
        state = InFlightShards.GetShardState(msg.GetTabletId());
        if (!state) {
            YDB_LOG_WARN("Received scan error from unknown shard source",
                {"event", "incorrect_error_source"},
                {"logPrefix", this->LogPrefix},
                {"actorId", ev->Sender},
                {"tabletId", msg.GetTabletId()});
            return;
        }
    }
    if (state->Generation != ev->Get()->Record.GetGeneration()) {
        return;
    }

    if (auto scanner = InFlightShards.GetShardScanner(state->TabletId)) {
        scanner->Trace.Finish(status);
    }

    if (state->State == EShardState::Starting) {
        if (FindSchemeErrorInIssues(status, issues)) {
            return EnqueueResolveShard(state);
        }
        SendGlobalFail(NDqProto::COMPUTE_STATE_FAILURE, YdbStatusToDqStatus(status), issues);
        return PassAway();
    }

    if (auto scanner = InFlightShards.GetShardScanner(state->TabletId)) {
        if (!scanner || scanner->Stopped()) {
            // Drop errors from stopped fetchers
            return;
        }
    }

    if (state->State == EShardState::PostRunning || state->State == EShardState::Running) {
        YDB_LOG_ERROR("Tablet retry limit exceeded for broken tablet",
            {"logPrefix", this->LogPrefix},
            {"tabletId", state->TabletId},
            {"totalRetries", state->TotalRetries});
        SendGlobalFail(NDqProto::COMPUTE_STATE_FAILURE, YdbStatusToDqStatus(status), issues);
        return PassAway();
    }
}

void TKqpScanFetcherActor::HandleExecute(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
    if (!InFlightShards.IsActive()) {
        return;
    }
    auto& msg = *ev->Get();

    auto state = InFlightShards.GetShardState(msg.TabletId);
    if (!state) {
        return;
    }

    const auto shardState = state->State;
    YDB_LOG_WARN("Received EvDeliveryProblem for shard",
        {"logPrefix", this->LogPrefix},
        {"tabletId", msg.TabletId},
        {"notDelivered", msg.NotDelivered},
        {"shardState", shardState});
    if (state->State == EShardState::Starting || state->State == EShardState::Running) {
        return RetryDeliveryProblem(state);
    }
}

void TKqpScanFetcherActor::HandleExecute(TEvPrivate::TEvRetryShard::TPtr& ev) {
    if (!InFlightShards.IsActive()) {
        return;
    }
    auto state = InFlightShards.GetShardStateVerified(ev->Get()->TabletId);
    InFlightShards.StartScanner(*state);
}

void TKqpScanFetcherActor::HandleExecute(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
    if (!InFlightShards.IsActive()) {
        return;
    }
    YDB_LOG_ENSURE(!PendingResolveShards.empty());
    auto state = std::move(PendingResolveShards.front());
    PendingResolveShards.pop_front();
    ResolveNextShard();

    YDB_LOG_ENSURE(!InFlightShards.GetShardScanner(state.TabletId));

    YDB_LOG_ENSURE(state.State == EShardState::Resolving);
    YDB_LOG_DEBUG("Received TEvResolveKeySetResult for table",
        {"logPrefix", this->LogPrefix},
        {"tablePath", ScanDataMeta.TablePath});

    auto* request = ev->Get()->Request.Get();
    if (request->ErrorCount > 0) {
        YDB_LOG_ERROR("Resolve request failed for table",
            {"logPrefix", this->LogPrefix},
            {"tablePath", ScanDataMeta.TablePath},
            {"errorCount", request->ErrorCount});

        auto statusCode = NDqProto::StatusIds::UNAVAILABLE;
        auto issueCode = TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE;
        TString error;

        for (const auto& x : request->ResultSet) {
            if ((ui32)x.Status < (ui32)NSchemeCache::TSchemeCacheRequest::EStatus::OkScheme) {
                switch (x.Status) {
                    case NSchemeCache::TSchemeCacheRequest::EStatus::PathErrorNotExist:
                        statusCode = NDqProto::StatusIds::SCHEME_ERROR;
                        issueCode = TIssuesIds::KIKIMR_SCHEME_MISMATCH;
                        error = TStringBuilder() << "Table '" << ScanDataMeta.TablePath << "' not exists.";
                        break;
                    case NSchemeCache::TSchemeCacheRequest::EStatus::TypeCheckError:
                        statusCode = NDqProto::StatusIds::SCHEME_ERROR;
                        issueCode = TIssuesIds::KIKIMR_SCHEME_MISMATCH;
                        error = TStringBuilder() << "Table '" << ScanDataMeta.TablePath << "' scheme changed.";
                        break;
                    case NSchemeCache::TSchemeCacheRequest::EStatus::LookupError:
                        statusCode = NDqProto::StatusIds::UNAVAILABLE;
                        issueCode = TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE;
                        error = TStringBuilder() << "Failed to resolve table '" << ScanDataMeta.TablePath << "'.";
                        break;
                    default:
                        statusCode = NDqProto::StatusIds::SCHEME_ERROR;
                        issueCode = TIssuesIds::KIKIMR_SCHEME_MISMATCH;
                        error = TStringBuilder() << "Unresolved table '" << ScanDataMeta.TablePath << "'. Status: " << x.Status;
                        break;
                }
            }
        }

        SendGlobalFail(statusCode, issueCode, error);
        return;
    }

    auto keyDesc = std::move(request->ResultSet[0].KeyDescription);

    if (keyDesc->GetPartitions().empty()) {
        TString error = TStringBuilder() << "No partitions to read from '" << ScanDataMeta.TablePath << "'";
        YDB_LOG_ERROR("No partitions found for table",
            {"logPrefix", this->LogPrefix},
            {"error", error});
        SendGlobalFail(NDqProto::StatusIds::SCHEME_ERROR, TIssuesIds::KIKIMR_SCHEME_MISMATCH, error);
        return;
    }

    const auto& tr = *AppData()->TypeRegistry;
    YDB_LOG_DEBUG("Processing shard resolution result",
        {"event", "on_resolving"},
        {"logPrefix", this->LogPrefix},
        {"tabletId", state.TabletId},
        {"state", state.State},
        {"generation", state.Generation},
        {"tableKind", TableKind},
        {"hasOlapProgram", Meta.HasOlapProgram()});
    if (TableKind == NKqp::ETableKind::Olap) {
        bool found = false;
        for (auto&& partition : keyDesc->GetPartitions()) {
            if (partition.ShardId != state.TabletId) {
                continue;
            }
            auto newShard = TShardState(partition.ShardId);
            YDB_LOG_ENSURE(!found);
            newShard.Generation = state.Generation;
            newShard.LastKey = std::move(state.LastKey);
            newShard.LastCursorProto = std::move(state.LastCursorProto);
            newShard.Ranges = state.Ranges;
            PendingShards.emplace_front(std::move(newShard));
            found = true;
        }
        YDB_LOG_ENSURE(found);
    } else {
        TVector<TShardState> newShards;
        newShards.reserve(keyDesc->GetPartitions().size());

        for (ui64 idx = 0, i = 0; idx < keyDesc->GetPartitions().size(); ++idx) {
            const auto& partition = keyDesc->GetPartitions()[idx];

            TTableRange partitionRange{ idx == 0 ? state.Ranges.front().From.GetCells()
                                                 : keyDesc->GetPartitions()[idx - 1].Range->EndKeyPrefix.GetCells(),
                idx == 0 ? state.Ranges.front().FromInclusive : !keyDesc->GetPartitions()[idx - 1].Range->IsInclusive,
                keyDesc->GetPartitions()[idx].Range->EndKeyPrefix.GetCells(), keyDesc->GetPartitions()[idx].Range->IsInclusive };

            YDB_LOG_DEBUG("Processing resolved partition for shard",
                {"logPrefix", this->LogPrefix},
                {"shardId", partition.ShardId},
                {"range", DebugPrintRange(KeyColumnTypes, partitionRange, tr)},
                {"rangeIndex", i},
                {"rangesCount", state.Ranges.size()});

            auto newShard = TShardState(partition.ShardId);

            for (ui64 j = i; j < state.Ranges.size(); ++j) {
                auto comparison = CompareRanges(partitionRange, state.Ranges[j].ToTableRange(), KeyColumnTypes);
                YDB_LOG_DEBUG("Compare range with partition range",
                    {"logPrefix", this->LogPrefix},
                    {"rangeIndex", j},
                    {"stateRange", DebugPrintRange(KeyColumnTypes, state.Ranges[j].ToTableRange(), tr)},
                    {"partitionRange", DebugPrintRange(KeyColumnTypes, partitionRange, tr)},
                    {"comparison", comparison});

                if (comparison > 0) {
                    continue;
                } else if (comparison == 0) {
                    auto intersection = Intersect(KeyColumnTypes, partitionRange, state.Ranges[j].ToTableRange());
                    YDB_LOG_DEBUG("Adding intersection range to new shard",
                        {"logPrefix", this->LogPrefix},
                        {"shardId", partition.ShardId},
                        {"range", DebugPrintRange(KeyColumnTypes, intersection, tr)});

                    newShard.Ranges.emplace_back(TSerializedTableRange(intersection));
                } else {
                    break;
                }
                i = j;
            }

            if (!newShard.Ranges.empty()) {
                newShards.emplace_back(std::move(newShard));
            }
        }

        YDB_LOG_ENSURE(!newShards.empty());

        for (int i = newShards.ysize() - 1; i >= 0; --i) {
            PendingShards.emplace_front(std::move(newShards[i]));
        }

        if (!state.LastKey.empty()) {
            PendingShards.front().LastKey = std::move(state.LastKey);
            while (!PendingShards.empty() && PendingShards.front().GetScanRanges(KeyColumnTypes).empty()) {
                YDB_LOG_DEBUG("Nothing to read from resolved shard, skipping",
                    {"logPrefix", this->LogPrefix},
                    {"pendingShardState", PendingShards.front().ToString(KeyColumnTypes)});
                auto readShard = std::move(PendingShards.front());
                PendingShards.pop_front();
                PendingShards.front().LastKey = std::move(readShard.LastKey);
                PendingShards.front().LastCursorProto = std::move(readShard.LastCursorProto);
            }

            YDB_LOG_ENSURE(!PendingShards.empty());
        }
    }
    StartTableScan();
}

void TKqpScanFetcherActor::HandleExecute(TEvents::TEvUndelivered::TPtr& ev) {
    switch (ev->Get()->SourceType) {
        case TEvDataShard::TEvKqpScan::EventType:
            // Handled by TEvPipeCache::TEvDeliveryProblem event.
            return;
        case TEvKqpCompute::TEvScanDataAck::EventType: {
            auto info = InFlightShards.GetShardScanner(ev->Cookie);
            if (!!info) {
                auto state = InFlightShards.GetShardStateVerified(info->GetTabletId());
                YDB_LOG_WARN("Undelivered scan data ack event",
                    {"event", "TEvents::TEvUndelivered"},
                    {"logPrefix", this->LogPrefix},
                    {"fromTablet", info->GetTabletId()},
                    {"state", state->State},
                    {"details", info->ToString()},
                    {"node", SelfId().NodeId()});
                YDB_LOG_ENSURE(state->State == EShardState::Running || state->State == EShardState::Starting,
                    {"state", state->State});
                RetryDeliveryProblem(state);
            }
            return;
        }
    }
    YDB_LOG_ENSURE(false && "Unexpected event type",
        {"sourceType", ev->Get()->SourceType});
}

void TKqpScanFetcherActor::HandleExecute(TEvInterconnect::TEvNodeDisconnected::TPtr& ev) {
    auto nodeId = ev->Get()->NodeId;
    YDB_LOG_NOTICE("Node disconnected from scan fetcher",
        {"logPrefix", this->LogPrefix},
        {"nodeId", nodeId});

    TrackingNodes.erase(nodeId);
    SendGlobalFail(
        NDqProto::StatusIds::UNAVAILABLE, TIssuesIds::DEFAULT_ERROR, TStringBuilder() << "Connection with node " << nodeId << " lost.");
}

bool TKqpScanFetcherActor::SendGlobalFail(
    const NYql::NDqProto::StatusIds::StatusCode statusCode, const TIssuesIds::EIssueCode issueCode, const TString& message) {
    EndQueryTraceSpan(ScanSpan, NYql::NDq::DqStatusToYdbStatus(statusCode));
    for (auto&& i : ComputeActorIds) {
        Send(i, NActors::NewEvent<TEvScanExchange::TEvTerminateFromFetcher>(statusCode, issueCode, message));
    }
    return true;
}

bool TKqpScanFetcherActor::SendGlobalFail(
    const NDqProto::EComputeState state, NYql::NDqProto::StatusIds::StatusCode statusCode, const TIssues& issues) {
    EndQueryTraceSpan(ScanSpan, NYql::NDq::DqStatusToYdbStatus(statusCode));
    for (auto&& i : ComputeActorIds) {
        Send(i, NActors::NewEvent<TEvScanExchange::TEvTerminateFromFetcher>(state, statusCode, issues));
    }
    return true;
}

void TKqpScanFetcherActor::SendCsScanStats() {
    if (PendingCsScanStats) {
        Send(ExecuterId, PendingCsScanStats.Release());
    }
}

bool TKqpScanFetcherActor::SendScanFinished() {
    SendCsScanStats();
    EndQueryTraceSpan(ScanSpan, Ydb::StatusIds::SUCCESS);
    for (const auto& actorId : ComputeActorIds) {
        Send(actorId, new TEvScanExchange::TEvFetcherFinished());
    }
    return true;
}

std::unique_ptr<NKikimr::TEvDataShard::TEvKqpScan> TKqpScanFetcherActor::BuildEvKqpScan(const ui32 scanId, const ui32 gen,
    const TSmallVec<TSerializedTableRange>& ranges, const std::optional<NKikimrKqp::TEvKqpScanCursor>& cursor) const {
    auto ev = std::make_unique<TEvDataShard::TEvKqpScan>();
    ev->Record.SetLocalPathId(ScanDataMeta.TableId.PathId.LocalPathId);
    for (auto& column : ScanDataMeta.GetColumns()) {
        ev->Record.AddColumnTags(column.Tag);
        auto columnType = NScheme::ProtoColumnTypeFromTypeInfoMod(column.Type, column.TypeMod);
        ev->Record.AddColumnTypes(columnType.TypeId);
        if (columnType.TypeInfo) {
            *ev->Record.AddColumnTypeInfos() = *columnType.TypeInfo;
        } else {
            *ev->Record.AddColumnTypeInfos() = NKikimrProto::TTypeInfo();
        }
    }
    ev->Record.MutableSkipNullKeys()->CopyFrom(Meta.GetSkipNullKeys());
    if (cursor) {
        *ev->Record.MutableScanCursor() = *cursor;
    }

    auto protoRanges = ev->Record.MutableRanges();
    protoRanges->Reserve(ranges.size());

    for (auto& range : ranges) {
        auto newRange = protoRanges->Add();
        range.Serialize(*newRange);
    }

    ev->Record.MutableSnapshot()->CopyFrom(Snapshot);
    if (RuntimeSettings.Timeout) {
        ev->Record.SetTimeoutMs(RuntimeSettings.Timeout.Get()->MilliSeconds());
    }
    ev->Record.SetStatsMode(TableKind == ETableKind::Olap ? RuntimeSettings.StatsMode : NDqProto::DQ_STATS_MODE_NONE);
    ev->Record.SetScanId(scanId);
    ev->Record.SetTxId(std::get<ui64>(TxId));
    if (LockTxId) {
        ev->Record.SetLockTxId(*LockTxId);
        if (LockMode) {
            ev->Record.SetLockMode(*LockMode);
        }
    }
    ev->Record.SetLockNodeId(LockNodeId);
    ev->Record.SetTablePath(ScanDataMeta.TablePath);
    ev->Record.SetSchemaVersion(ScanDataMeta.TableId.SchemaVersion);

    ev->Record.SetGeneration(gen);

    if (Meta.HasOptionalSorting()) {
        if (Meta.GetOptionalSorting() == (ui32)ERequestSorting::DESC) {
            ev->Record.SetReverse(true);
        } else if (Meta.GetOptionalSorting() == (ui32)ERequestSorting::ASC) {
            ev->Record.SetReverse(false);
        }
    } else {
        ev->Record.SetReverse(Meta.GetReverse());
    }
    ev->Record.SetItemsLimit(Meta.GetItemsLimit());
    if (Meta.GetRequireSortedRead()) {
        YQL_ENSURE(Meta.HasOptionalSorting() && Meta.GetOptionalSorting() != (ui32)ERequestSorting::NONE);
        YQL_ENSURE(Meta.ReadsSize() == 1 && ComputeActorIds.size() == 1);
        ev->Record.SetCSScanPolicy("PLAIN");
    }

    if (Meta.GroupByColumnNamesSize()) {
        ev->Record.MutableComputeShardingPolicy()->SetShardsCount(ComputeActorIds.size());
        for (auto&& i : Meta.GetGroupByColumnNames()) {
            ev->Record.MutableComputeShardingPolicy()->AddColumnNames(i);
        }
    }

    if (Meta.HasOlapProgram()) {
        TString programBytes;
        TStringOutput stream(programBytes);
        Meta.GetOlapProgram().SerializeToArcadiaStream(&stream);
        ev->Record.SetOlapProgram(programBytes);
        ev->Record.SetOlapProgramType(NKikimrSchemeOp::EOlapProgramType::OLAP_PROGRAM_SSA_PROGRAM_WITH_PARAMETERS);
    }

    if (const auto cpuGroupThreadsLimit = CPULimits.GetCPUGroupThreadsLimitOptional()) {
        ev->Record.SetCpuGroupThreadsLimit(*cpuGroupThreadsLimit);
        ev->Record.SetCpuGroupName(CPULimits.GetCPUGroupName());
    }

    if (SchedulerPool) {
        ev->Record.SetDatabaseId(SchedulerPool->DatabaseId);
        ev->Record.SetPoolId(SchedulerPool->PoolId);
    }

    if (UseBatchPool) {
        ev->Record.SetUseBatchPool(true);
    }

    ev->Record.SetDataFormat(Meta.GetDataFormat());
    return ev;
}

void TKqpScanFetcherActor::ProcessPendingScanDataItem(TEvKqpCompute::TEvScanData::TPtr& ev, const TInstant& enqueuedAt) {
    auto& msg = *ev->Get();

    auto state = InFlightShards.GetShardStateByActorId(ev->Sender);
    if (!state) {
        return;
    }

    TDuration latency;
    if (enqueuedAt != TInstant::Zero()) {
        latency = TActivationContext::Now() - enqueuedAt;
        Counters->ScanQueryRateLimitLatency->Collect(latency.MilliSeconds());
    }

    YDB_LOG_ENSURE(state->ActorId == ev->Sender,
        {"expected", state->ActorId},
        {"got", ev->Sender});

    state->LastKey = std::move(msg.LastKey);
    state->LastCursorProto = std::move(msg.LastCursorProto);
    if (msg.CsScanStats && TableKind == ETableKind::Olap && RuntimeSettings.CollectProfile() && msg.CsScanStats->MetastepsSize()) {
        if (PendingCsScanStats) {
            MergeScanStats(*PendingCsScanStats->Record.MutableStats(), *msg.CsScanStats);
        } else {
            PendingCsScanStats = MakeHolder<TEvKqp::TEvSendCsScanStats>();
            PendingCsScanStats->Record.SetStageId(StageId);
            *PendingCsScanStats->Record.MutableStats() = std::move(*msg.CsScanStats);
            if (RuntimeSettings.ReportStatsSettings && RuntimeSettings.ReportStatsSettings->MaxInterval) {
                Schedule(RuntimeSettings.ReportStatsSettings->MaxInterval, new NActors::TEvents::TEvWakeup(EEvWakeupTag::ReportCsScanStats));
            }
        }
    }
    const ui64 rowsCount = msg.GetRowsCount();
    ++BlocksReceived;
    if (msg.ArrowBatch) {
        TotalBytesReceived += NArrow::GetTableDataSize(msg.ArrowBatch);
    }
    YDB_LOG_DEBUG("Processed EvScanData from shard scanner",
        {"event", "gotEvScanData"},
        {"logPrefix", this->LogPrefix},
        {"rowsCount", rowsCount},
        {"finished", msg.Finished},
        {"generation", msg.Generation},
        {"bytesLimitReached", msg.RequestedBytesLimitReached},
        {"scanId", ScanId},
        {"packsToSend", InFlightComputes.GetPacksToSendCount()},
        {"from", ev->Sender},
        {"pendingShardsCount", PendingShards.size()},
        {"inFlightScansCount", InFlightShards.GetScansCount()},
        {"cursor", state->CursorDebugString()},
        {"inFlightShardsCount", InFlightShards.GetShardsCount()},
        {"delayedForSecondsByRateLimiter", latency.SecondsFloat()},
        {"tabletId", state->TabletId},
        {"locksCount", msg.LocksInfo.Locks.size()},
        {"brokenLocksCount", msg.LocksInfo.BrokenLocks.size()});
    auto shardScanner = InFlightShards.GetShardScannerVerified(state->TabletId);
    auto tasksForCompute = shardScanner->OnReceiveData(msg, shardScanner);
    YDB_LOG_ENSURE(tasksForCompute.size() == 1 || tasksForCompute.size() == 0 || tasksForCompute.size() == ComputeActorIds.size(),
        {"size", tasksForCompute.size()},
        {"computeSize", ComputeActorIds.size()});
    for (auto&& i : tasksForCompute) {
        const std::optional<ui32> computeShardId = i->GetComputeShardId();
        InFlightComputes.OnReceiveData(computeShardId, std::move(i));
    }

    state->AvailablePacks = msg.AvailablePacks;
    InFlightShards.MutableStatistics(state->TabletId).AddPack(rowsCount, 0);
    Stats.AddReadStat(state->TabletId, rowsCount, 0);

    YDB_LOG_DEBUG("Checking items limit for aggregation request",
        {"logPrefix", this->LogPrefix},
        {"isAggregationRequest", IsAggregationRequest},
        {"itemsLimit", Meta.GetItemsLimit()},
        {"totalRowsCount", InFlightShards.GetTotalRowsCount()},
        {"rowsCount", rowsCount});
    if (msg.Finished) {
        Stats.CompleteShard(state);
        InFlightShards.StopScanner(state->TabletId);
        StartTableScan();
    }
}

void TKqpScanFetcherActor::ProcessScanData() {
    YDB_LOG_ENSURE(!PendingScanData.empty());

    auto ev = std::move(PendingScanData.front().first);
    auto enqueuedAt = std::move(PendingScanData.front().second);
    PendingScanData.pop_front();

    auto state = InFlightShards.GetShardStateByActorId(ev->Sender);
    if (!state) {
        return;
    }

    YDB_LOG_ENSURE(state->State == EShardState::Running || state->State == EShardState::PostRunning,
        {"state", state->State});
    ProcessPendingScanDataItem(ev, enqueuedAt);
}

void TKqpScanFetcherActor::StartTableScan() {
    const ui32 maxAllowedInFlight = MaxInFlight;
    bool isFirst = true;
    while (!PendingShards.empty() && GetShardsInProgressCount() + 1 <= maxAllowedInFlight) {
        if (isFirst) {
            YDB_LOG_DEBUG("Starting table scans",
                {"logPrefix", this->LogPrefix},
                {"event", "beforeStartTableScan"},
                {"pendingShardsCount", PendingShards.size()},
                {"inFlightScansCount", InFlightShards.GetScansCount()},
                {"pendingResolveShardsCount", PendingResolveShards.size()});
            isFirst = false;
        }
        auto state = InFlightShards.Put(std::move(PendingShards.front()));
        PendingShards.pop_front();
        InFlightShards.StartScanner(*state);
    }
    if (!isFirst) {
        YDB_LOG_DEBUG("Finished starting table scans",
            {"logPrefix", this->LogPrefix},
            {"event", "afterStartTableScan"},
            {"pendingShardsCount", PendingShards.size()},
            {"inFlightScansCount", InFlightShards.GetScansCount()},
            {"pendingResolveShardsCount", PendingResolveShards.size()});
    }
    YDB_LOG_DEBUG("Scheduled table scans with current shard statistics",
        {"logPrefix", this->LogPrefix},
        {"inFlightScansCount", InFlightShards.GetScansCount()},
        {"pendingShardsCount", PendingShards.size()},
        {"pendingResolveShardsCount", PendingResolveShards.size()},
        {"averageReadRows", Stats.AverageReadRows()},
        {"averageReadBytes", Stats.AverageReadBytes()});
}

void TKqpScanFetcherActor::RetryDeliveryProblem(TShardState::TPtr state) {
    if (auto scanner = InFlightShards.GetShardScanner(state->TabletId)) {
        scanner->Trace.Finish(Ydb::StatusIds::UNAVAILABLE);
    }
    InFlightShards.StopScanner(state->TabletId, false);
    Counters->ScanQueryShardDisconnect->Inc();

    if (state->TotalRetries >= ShardsScanningPolicy.CriticalTotalRetriesCount) {
        YDB_LOG_ERROR("Retry limit exceeded for broken pipe with tablet",
            {"logPrefix", this->LogPrefix},
            {"tabletId", state->TabletId},
            {"totalRetries", state->TotalRetries});
        SendGlobalFail(NDqProto::StatusIds::UNAVAILABLE, TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
            TStringBuilder() << "Retries limit with shard " << state->TabletId << " exceeded.");
        return;
    }

    if (state->RetryAttempt >= ShardsScanningPolicy.ReaskShardRetriesCount) {
        state->ResetRetry();
        Send(state->ActorId, new NActors::TEvents::TEvPoisonPill());
        return EnqueueResolveShard(state);
    }

    auto retryDelay = state->CalcRetryDelay();
    YDB_LOG_WARN("Broken pipe with tablet, restarting scan from last received key",
        {"logPrefix", this->LogPrefix},
        {"tabletId", state->TabletId},
        {"lastKey", state->PrintLastKey(KeyColumnTypes)},
        {"retryAttempt", state->RetryAttempt},
        {"totalRetries", state->TotalRetries},
        {"retryDelay", retryDelay});

    state->RetryTimer = CreateLongTimer(TlsActivationContext->AsActorContext(), retryDelay,
        IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvRetryShard>(state->TabletId, state->Generation)));
}

void TKqpScanFetcherActor::ResolveShard(TShardState& state) {
    Counters->ScanQueryShardResolve->Inc();

    state.State = EShardState::Resolving;
    state.ResolveAttempt++;
    state.SubscribedOnTablet = false;
    YDB_LOG_ENSURE(state.Ranges.size());

    auto range = TTableRange(state.Ranges.front().From.GetCells(), state.Ranges.front().FromInclusive, state.Ranges.back().To.GetCells(),
        state.Ranges.back().ToInclusive);

    TVector<TKeyDesc::TColumnOp> columns;
    columns.reserve(ScanDataMeta.GetColumns().size());
    for (const auto& column : ScanDataMeta.GetColumns()) {
        TKeyDesc::TColumnOp op;
        op.Column = column.Tag;
        op.Operation = TKeyDesc::EColumnOperation::Read;
        op.ExpectedType = column.Type;
        columns.emplace_back(std::move(op));
    }

    auto keyDesc = MakeHolder<TKeyDesc>(ScanDataMeta.TableId, range, TKeyDesc::ERowOperation::Read, KeyColumnTypes, columns);

    YDB_LOG_DEBUG("Sending TEvResolveKeySet request for table",
        {"logPrefix", this->LogPrefix},
        {"tablePath", ScanDataMeta.TablePath},
        {"range", DebugPrintRange(KeyColumnTypes, range, *AppData()->TypeRegistry)},
        {"resolveAttempt", state.ResolveAttempt});

    auto request = MakeHolder<NSchemeCache::TSchemeCacheRequest>();
    request->DatabaseName = DatabasePath;
    request->ResultSet.emplace_back(std::move(keyDesc));
    Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(request), 0, 0, ScanSpan.GetTraceId());
}

void TKqpScanFetcherActor::EnqueueResolveShard(const std::shared_ptr<TShardState>& state) {
    YDB_LOG_DEBUG("Enqueued shard for table resolution",
        {"logPrefix", this->LogPrefix},
        {"tabletId", state->TabletId});
    InFlightShards.StopScanner(state->TabletId);
    NYDBTest::TControllers::GetKqpController()->OnInitTabletResolving(state->TabletId);
    PendingResolveShards.emplace_back(*state);
    if (PendingResolveShards.size() == 1) {
        ResolveNextShard();
    }
}

void TKqpScanFetcherActor::StopOnError(const TString& errorMessage) {
    YDB_LOG_ERROR("Unexpected error in scan fetcher actor",
        {"logPrefix", this->LogPrefix},
        {"problem", errorMessage});
    TIssue issue(errorMessage);
    TIssues issues;
    issues.AddIssue(std::move(issue));
    SendGlobalFail(NDqProto::COMPUTE_STATE_FAILURE, NYql::NDqProto::StatusIds::INTERNAL_ERROR, issues);
}

ui32 TKqpScanFetcherActor::GetShardsInProgressCount() const {
    return InFlightShards.GetShardsCount() + PendingResolveShards.size();
}

void TKqpScanFetcherActor::CheckFinish() {
    if (GetShardsInProgressCount() == 0 && InFlightComputes.GetPacksToSendCount() == 0) {
        SendScanFinished();
        InFlightShards.Stop();
        YDB_LOG_DEBUG("Scan fetcher finished, all shards completed",
            {"logPrefix", this->LogPrefix},
            {"maxInFlight", MaxInFlight},
            {"durationStats", InFlightShards.GetDurationStats()},
            {"statistics", InFlightShards.StatisticsToString()});
        PassAway();
    }
}

void TKqpScanFetcherActor::HandleExecute(NActors::TEvents::TEvWakeup::TPtr& ev) {
    if (ev->Get()->Tag == EEvWakeupTag::ReportCsScanStats) {
        SendCsScanStats();
        return;
    }

    if (RegistrationFinished) {
        InFlightShards.PingAllScanners();
    } else if (Now() - RegistrationStartTime > REGISTRATION_TIMEOUT) {
        YDB_LOG_DEBUG("Registration timeout exceeded, aborting fetcher",
            {"event", "TEvWakeup"},
            {"logPrefix", LogPrefix},
            {"info", "Abort fetcher due to Registration timeout"});
        InFlightShards.AbortAllScanners("Abort fetcher due to Registration timeout");
        TIssues issues;
        issues.AddIssue(TIssue("Abort fetcher due to Registration timeout"));
        SendGlobalFail(NDqProto::COMPUTE_STATE_FAILURE, NYql::NDqProto::StatusIds::INTERNAL_ERROR, issues);
        PassAway();
        return;
    }
    Schedule(PING_PERIOD, NActors::NewEvent<NActors::TEvents::TEvWakeup>());
}

void TKqpScanFetcherActor::OnMonitoringPage(NActors::NMon::TEvHttpInfo::TPtr& ev) {
    TStringStream str;
    const auto elapsed = TInstant::Now() - RegistrationStartTime;
    const double elapsedSec = elapsed.SecondsFloat();

    HTML(str) {
        PRE() {
            str << "TKqpScanFetcherActor, SelfId=" << SelfId() << Endl;
            str << "ScanId: " << ScanId << ", TxId: " << std::get<ui64>(TxId) << Endl;
            str << "Elapsed: " << elapsed << Endl;
            str << "PendingScanData: " << PendingScanData.size()
                << ", PendingShards: " << PendingShards.size()
                << ", PendingResolveShards: " << PendingResolveShards.size() << Endl;
            str << "InFlightShards(Scans/Shards): " << InFlightShards.GetScansCount()
                << "/" << InFlightShards.GetShardsCount()
                << ", PacksToSendCount: " << InFlightComputes.GetPacksToSendCount() << Endl;
            str << "BlocksReceived: " << BlocksReceived
                << ", TotalBytesReceived: " << TotalBytesReceived << Endl;
            if (BlocksReceived > 0) {
                str << "AvgBlockSize: " << (TotalBytesReceived / BlocksReceived) << " bytes" << Endl;
            }
            if (elapsedSec > 0) {
                str << "Throughput: " << (ui64)(TotalBytesReceived / elapsedSec) << " bytes/sec" << Endl;
            }

            str << Endl << "Compute Actor(s):" << Endl;
            TABLE_SORTABLE_CLASS("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH_ATTRS({{"title", "Compute actor receiving data from this fetcher"}}) { str << "ActorId"; }
                        TABLEH_ATTRS({{"title", "Last FreeSpace value reported by compute actor"}}) { str << "FreeSpace"; }
                        TABLEH_ATTRS({{"title", "Total chunks sent to compute actor"}}) { str << "DataChunksSent"; }
                        TABLEH_ATTRS({{"title", "Accepted acks (only when compute was not free)"}}) { str << "AcksReceived"; }
                        TABLEH_ATTRS({{"title", "DataChunksSent minus AcksReceived: events stuck in compute mailbox"}}) { str << "Sent-Acked"; }
                        TABLEH_ATTRS({{"title", "All acks from compute including ones ignored because compute was already free"}}) { str << "TotalAcksFromCompute"; }
                        TABLEH_ATTRS({{"title", "Packs queued locally, waiting for ack before sending"}}) { str << "DataQueue"; }
                    }
                }
                TABLEBODY() {
                    InFlightComputes.ForEachCompute([&](const TActorId& actorId, const TInFlightComputes::TComputeActorInfo& info) {
                        TABLER() {
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("kqp_node", ev->Get()->Request.GetParams(), {{"ca", ToString(actorId)}, {"sf", ""}})) {
                                    str << actorId;
                                }
                            }
                            TABLED() { str << info.GetFreeSpace(); }
                            TABLED() { str << info.GetDataChunksSent(); }
                            TABLED() { str << info.GetAcksReceived(); }
                            TABLED() { str << (i64)info.GetDataChunksSent() - (i64)info.GetAcksReceived(); }
                            TABLED() { str << info.GetTotalAcksFromCompute(); }
                            TABLED() { str << info.GetPacksToSendCount(); }
                        }
                    });
                }
            }

    // i64 DataChunksInFlightCount = 0;
    // ui64 PendingMessageCount = 0;

            str << Endl << "Shard Scanner(s):" << Endl;
            TABLE_SORTABLE_CLASS("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH_ATTRS({{"title", "DataShard tablet serving this key range"}}) { str << "TabletId"; }
                        TABLEH_ATTRS({{"title", "Scan actor on the shard side"}}) { str << "ActorId"; }
                        TABLEH() { str << "ScanId"; }
                        TABLEH_ATTRS({{"title", "DataChunksInFlightCount"}}) { str << "Inflight"; }
                        TABLEH_ATTRS({{"title", "Cumulative time chunks waited in queue for a free compute actor"}}) { str << "WaitOutputTime"; }
                        TABLEH_ATTRS({{"title", "NeedAck"}}) { str << "Ack"; }
                        TABLEH_ATTRS({{"title", "Finished"}}) { str << "F"; }
                    }
                }
                TABLEBODY() {
                    InFlightShards.ForEachScanner([&](ui64 tabletId, const TShardScannerInfo& scanner) {
                        TABLER() {
                            TABLED() {
                                HREF(NActors::NMon::BuildActorsLink("../tablets", ev->Get()->Request.GetParams(), {{"TabletID", ToString(tabletId)}, {"ca", ""}, {"sf", ""}})) {
                                    str << tabletId;
                                }
                            }
                            TABLED() { str << scanner.GetActorIdStr(); }
                            TABLED() { str << scanner.ScanId; }
                            TABLED() { str << scanner.DataChunksInFlightCount; }
                            TABLED() { str << scanner.GetWaitOutputTime(); }
                            TABLED() { str << scanner.NeedAck; }
                            TABLED() { str << scanner.IsFinished(); }
                        }
                    });
                }
            }
        }
    }
    this->Send(ev->Sender, NActors::NewEvent<NActors::NMon::TEvHttpInfoRes>(str.Str()));
}

}   // namespace NKikimr::NKqp::NScanPrivate
