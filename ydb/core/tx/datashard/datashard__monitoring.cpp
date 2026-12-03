#include "datashard_impl.h"
#include "operation.h"

#include <ydb/core/base/mon_auth.h>
#include <ydb/core/tablet_flat/flat_stat_table.h>
#include <ydb/core/util/pb.h>

#include <library/cpp/mime/types/mime.h>
#include <library/cpp/resource/resource.h>

#include <library/cpp/html/pcdata/pcdata.h>
#include <util/string/subst.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::CMS

namespace NKikimr::NDataShard {

void TDataShard::HandleMonIndexPage(NMon::TEvRemoteHttpInfo::TPtr& ev) {
    YDB_LOG_DEBUG("HTTP request",
        {"tabletId", TabletID()},
        {"url", ev->Get()->PathInfo()});

    TString blob;
    NResource::FindExact("datashard/index.html", &blob);

    if (blob.empty()) {
        Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(NMonitoring::HTTPNOTFOUND));
        return;
    }

    const TStringBuf monRoot = NKikimr::IsTabletDevUiSecurePath(ev->Get()->PathInfo())
        ? TStringBuf("../..")
        : TStringBuf("..");
    SubstGlobal(blob, "{{MON_ROOT}}", monRoot);

    TStringBuilder hnsw;
    if (AppData()->FeatureFlags.GetEnableHnswIndex() && !HnswIndexCache.empty()) {
        hnsw << "<h3>HNSW indexes</h3><p>Snapshot at page load; reload to refresh.</p>"
             << "<table class='table table-sm'><thead><tr>"
             << "<th>Local table</th><th>Index path</th><th>Ready</th><th>Building</th>"
             << "<th>Reserved bytes</th><th>Builds</th><th>Rebuilds</th>"
             << "<th>Cache hits</th><th>Cache misses</th>"
             << "<th>Unsupported reads</th><th>Range fallbacks</th><th>Candidate fallbacks</th>"
             << "</tr></thead><tbody>";
        for (const auto& [localTid, indexes] : HnswIndexCache) {
            for (const auto& [indexId, entry] : indexes) {
                Y_UNUSED(entry);
                const auto stats = GetHnswIndexStats(localTid, indexId);
                hnsw << "<tr><td>" << localTid << "</td><td>" << indexId
                     << "</td><td>" << stats->Ready << "</td><td>" << stats->Building
                     << "</td><td>" << stats->MemoryBytes << "</td><td>" << stats->Builds
                     << "</td><td>" << stats->Rebuilds << "</td><td>" << stats->CacheHits
                     << "</td><td>" << stats->CacheMisses << "</td><td>" << stats->UnsupportedReads
                     << "</td><td>" << stats->RangeFallbacks << "</td><td>" << stats->CandidateFallbacks
                     << "</td></tr>";
            }
        }
        hnsw << "</tbody></table>";
    }
    SubstGlobal(blob, "{{HNSW_INDEX_STATS}}", hnsw);

    TStringBuilder response;
    response << "HTTP/1.1 200 Ok\r\n";
    response << "Content-Type: text/html\r\n";
    response << "Content-Length: " << blob.size() << "\r\n";
    response << "\r\n";
    response.Out.Write(blob.data(), blob.size());
    Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes(std::move(response)));
}

void TDataShard::Handle(TEvDataShard::TEvGetInfoRequest::TPtr& ev) {
    auto* response = new TEvDataShard::TEvGetInfoResponse;
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    for (auto& pr : GetUserTables()) {
        auto& rec = *response->Record.AddUserTables();
        rec.SetName(pr.second->Name);
        rec.SetPath(pr.second->Path);
        rec.SetLocalId(pr.second->LocalTid);
        rec.SetPathId(pr.first);
        rec.SetSchemaVersion(pr.second->GetTableSchemaVersion());
        pr.second->GetSchema(*rec.MutableDescription());

        if (pr.second->Stats.StatsUpdateTime) {
            auto &stats = *rec.MutableStats();
            stats.SetRowCount(pr.second->Stats.DataStats.RowCount);
            stats.SetDataSize(pr.second->Stats.DataStats.DataSize.Size);
            stats.SetLastAccessTime(pr.second->Stats.AccessTime.ToStringLocalUpToSeconds());
            stats.SetLastUpdateTime(pr.second->Stats.UpdateTime.ToStringLocalUpToSeconds());
            stats.SetLastStatsUpdateTime(LastDbStatsUpdateTime.ToStringLocalUpToSeconds());
            stats.SetLastStatsReportTime(LastDbStatsReportTime.ToStringLocalUpToSeconds());
        }

        auto *resourceMetrics = Executor()->GetResourceMetrics();
        if (resourceMetrics) {
            auto &metrics = *rec.MutableMetrics();
            resourceMetrics->Fill(metrics);
        }
    }

    auto& info = *response->Record.MutableTabletInfo();
    info.SetSchemeShard(PathOwnerId);
    info.SetMediator(LastKnownMediator);
    info.SetGeneration(Generation());
    info.SetIsFollower(IsFollower());
    info.SetState(DatashardStateName(State));
    info.SetIsActive(IsStateActive());
    info.SetHasSharedBlobs(HasSharedBlobs());
    info.SetFollowerId(FollowerId());

    auto addControl = [&](ui64 value, const TString& name) {
        auto& control = *response->Record.AddControls();
        control.SetName(name);
        control.SetValue(ToString(value));
    };

    addControl(MaxTxInFly, "DataShardControls.MaxTxInFly");
    addControl(DisableByKeyFilter, "DataShardControls.DisableByKeyFilter");
    addControl(MaxTxLagMilliseconds, "DataShardControls.MaxTxLagMilliseconds");
    addControl(CanCancelROWithReadSets, "DataShardControls.CanCancelROWithReadSets");
    addControl(DataTxProfileLogThresholdMs, "DataShardControls.DataTxProfileLogThresholdMs");
    addControl(DataTxProfileBufferThresholdMs, "DataShardControls.DataTxProfileBufferThresholdMs");
    addControl(DataTxProfileBufferSize, "DataShardControls.DataTxProfileBufferSize");
    addControl(PerShardReadSizeLimit, "TxLimitControls.PerShardReadSizeLimit");

    auto completed = Pipeline.GetExecutionUnit(EExecutionUnitKind::CompletedOperations).GetInFly();
    auto waiting = Pipeline.GetExecutionUnit(EExecutionUnitKind::BuildAndWaitDependencies).GetInFly();
    auto executing = Pipeline.GetActiveOps().size() - waiting - completed;
    auto& activities = *response->Record.MutableActivities();
    activities.SetInFlyPlanned(TxInFly());
    activities.SetInFlyImmediate(ImmediateInFly());
    activities.SetExecutingOps(executing);
    activities.SetWaitingOps(waiting);
    activities.SetExecuteBlockers(Pipeline.GetExecuteBlockers().size());
    activities.SetDataTxCached(Pipeline.GetDataTxCacheSize());
    activities.SetOutReadSets(OutReadSets.CountReadSets());
    activities.SetOutReadSetsAcks(OutReadSets.CountAcks());
    activities.SetDelayedAcks(Pipeline.GetDelayedAcks().size());
    activities.SetLocks(SysLocks.LocksCount());
    activities.SetBrokenLocks(SysLocks.BrokenLocksCount());
    activities.SetLastPlannedTx(Pipeline.GetLastPlannedTx().TxId);
    activities.SetLastPlannedStep(Pipeline.GetLastPlannedTx().Step);
    activities.SetLastCompletedTx(Pipeline.GetLastCompleteTx().TxId);
    activities.SetLastCompletedStep(Pipeline.GetLastCompleteTx().Step);
    activities.SetUtmostCompletedTx(Pipeline.GetUtmostCompleteTx().TxId);
    activities.SetUtmostCompletedStep(Pipeline.GetUtmostCompleteTx().Step);
    activities.SetDataTxCompleteLag(GetTxCompleteLag().MilliSeconds());
    activities.SetScanTxCompleteLag(GetScanTxCompleteLag().MilliSeconds());

    auto& pcfg = *response->Record.MutablePipelineConfig();
    pcfg.SetOutOfOrderEnabled(Pipeline.GetConfig().OutOfOrder());
    pcfg.SetActiveTxsLimit(Pipeline.GetConfig().LimitActiveTx);
    pcfg.SetAllowImmediate(!Pipeline.GetConfig().NoImmediate());
    pcfg.SetForceOnlineRW(Pipeline.GetConfig().ForceOnlineRW());
    pcfg.SetDirtyOnline(Pipeline.GetConfig().DirtyOnline());
    pcfg.SetDirtyImmediate(Pipeline.GetConfig().DirtyImmediate());
    pcfg.SetDataTxCacheSize(Pipeline.GetConfig().LimitDataTxCache);

    Send(ev->Sender, response);
}

void TDataShard::OnTabletCounters(const NKikimrTabletBase::TEvGetCounters& request,
        NKikimrTabletBase::TEvGetCountersResponse& response) const {
    // A recovering, inactive or follower tablet cannot confirm leader readiness.
    if (request.GetIncludeImmediateWrites() && !IsFollower() && IsStateNewReadAllowed()) {
        response.SetHasImmediateWrites(Pipeline.HasImmediateWriteOps());
    }
}

void TDataShard::Handle(TEvDataShard::TEvListOperationsRequest::TPtr& ev) {
    auto* response = new TEvDataShard::TEvListOperationsResponse;
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    auto addOperation = [&](const TOperation::TPtr& op) {
        auto& rec = *response->Record.AddOperations();
        rec.SetTxId(op->GetTxId());
        rec.SetStep(op->GetStep());
        rec.SetKind(ToString(op->GetKind()));
        rec.SetIsImmediate(op->IsImmediate());
        rec.SetIsReadOnly(op->IsReadOnly());
        rec.SetIsWaiting(op->IsWaitingDependencies());
        rec.SetIsExecuting(op->IsExecuting());
        rec.SetIsCompleted(op->IsCompleted());
        rec.SetExecutionUnit(ToString(op->GetCurrentUnit()));
        rec.SetReceivedAt(op->GetReceivedAt().GetValue());
    };

    for (auto& pr : Pipeline.GetImmediateOps())
        addOperation(pr.second);
    for (auto& pr : TransQueue.GetTxsInFly())
        addOperation(pr.second);

    Send(ev->Sender, response);
}

void TDataShard::Handle(TEvDataShard::TEvGetOperationRequest::TPtr& ev) {
    auto* response = new TEvDataShard::TEvGetOperationResponse;

    auto op = Pipeline.FindOp(ev->Get()->Record.GetTxId());
    if (!op) {
        response->Record.MutableStatus()->SetCode(Ydb::StatusIds::NOT_FOUND);
        Send(ev->Sender, response);
        return;
    }

    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    auto& resp = response->Record;

    op->Serialize(*resp.MutableBasicInfo());

    auto& plan = *resp.MutableExecutionPlan();
    for (auto kind : op->GetExecutionPlan()) {
        plan.AddUnits(ToString(kind));
    }
    plan.SetIsFinished(op->IsExecutionPlanFinished());
    plan.SetCurrentUnit(static_cast<ui32>(op->GetCurrentUnitIndex()));

    auto& protoDeps = *resp.MutableDependencies();

    auto fillOpDependencies = [&](
        const absl::flat_hash_set<TOperation::TPtr, THash<TOperation::TPtr>>& deps,
        ::google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TEvGetOperationResponse_TDependency>& arr)
    {
        for (auto& op : deps) {
            auto& dep = *arr.Add();
            dep.SetTarget(op->GetTxId());
            dep.AddTypes("Data");
        }
    };

    auto fillVolatileDependencies = [&](
        const absl::flat_hash_set<ui64>& deps,
        ::google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TEvGetOperationResponse_TDependency>& arr)
    {
        for (ui64 txId : deps) {
            auto& dep = *arr.Add();
            dep.SetTarget(txId);
            dep.AddTypes("Data");
        }
    };

    fillOpDependencies(op->GetDependencies(), *protoDeps.MutableDependencies());
    fillOpDependencies(op->GetDependents(), *protoDeps.MutableDependents());
    fillVolatileDependencies(op->GetVolatileDependencies(), *protoDeps.MutableDependencies());

    if (op->IsExecuting() && !op->InReadSets().empty()) {
        auto& inData = *resp.MutableInputData();
        for (auto& pr : op->InReadSets()) {
            auto& rs = *inData.AddInputRS();
            rs.SetFrom(pr.first.first);
            rs.SetReceived(pr.second.size());
        }
        inData.SetRemainedInputRS(op->GetRemainReadSets());
    }

    auto& profile = *resp.MutableExecutionProfile();
    for (auto& pr : op->GetExecutionProfile().UnitProfiles) {
        auto& unit = *profile.AddUnitProfiles();
        unit.SetUnitKind(ToString(pr.first));
        if (pr.first == op->GetCurrentUnit()) {
            auto waitTime = AppData()->TimeProvider->Now() - pr.second.ExecuteTime
                - pr.second.CommitTime - pr.second.CompleteTime
                - op->GetExecutionProfile().StartUnitAt;
            unit.SetWaitTime(waitTime.GetValue());
        } else {
            unit.SetWaitTime(pr.second.WaitTime.GetValue());
        }
        unit.SetExecuteTime(pr.second.ExecuteTime.GetValue());
        unit.SetCommitTime(pr.second.CommitTime.GetValue());
        unit.SetCompleteTime(pr.second.CompleteTime.GetValue());
        unit.SetExecuteCount(pr.second.ExecuteCount);
    }

    TActiveTransaction *tx = dynamic_cast<TActiveTransaction*>(op.Get());
    if (tx) {
        tx->FillState(resp);
    }

    Send(ev->Sender, response);
}

void TDataShard::Handle(TEvDataShard::TEvGetDataHistogramRequest::TPtr& ev) {
    auto* response = new TEvDataShard::TEvGetDataHistogramResponse;
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);
    const auto& rec = ev->Get()->Record;

    if (rec.GetCollectKeySampleMs() > 0) {
        EnableKeyAccessSampling(ActorContext(),
            AppData()->TimeProvider->Now() + TDuration::MilliSeconds(rec.GetCollectKeySampleMs()));
    }

    if (rec.GetActualData()) {
        if (CurrentKeySampler == DisabledKeySampler) {
            // datashard stores expired stats
            Send(ev->Sender, response, 0, ev->Cookie);
            return;
        }
    }

    for (const auto& pr : TableInfos) {
        const auto& tinfo = *pr.second;
        const NTable::TStats& stats = tinfo.Stats.DataStats;

        auto& hist = *response->Record.AddTableHistograms();
        hist.SetTableName(pr.second->Name);
        for (ui32 ki : tinfo.KeyColumnIds) {
            hist.AddKeyNames(tinfo.Columns.FindPtr(ki)->Name);
        }
        SerializeHistogram(tinfo, stats.DataSizeHistogram, *hist.MutableSizeHistogram());
        SerializeHistogram(tinfo, stats.RowCountHistogram, *hist.MutableCountHistogram());
        SerializeKeySample(tinfo, tinfo.Stats.AccessStats, *hist.MutableKeyAccessSample());
    }

    Send(ev->Sender, response, 0, ev->Cookie);
}

void TDataShard::Handle(TEvDataShard::TEvGetRSInfoRequest::TPtr& ev) {
    auto* response = new TEvDataShard::TEvGetRSInfoResponse;
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);

    for (auto& pr : OutReadSets.CurrentReadSets) {
        auto& rs = *response->Record.AddOutReadSets();
        rs.SetTxId(pr.second.TxId);
        rs.SetOrigin(pr.second.Origin);
        rs.SetSource(pr.second.From);
        rs.SetDestination(pr.second.To);
        rs.SetSeqNo(pr.first);
    }

    for (auto& p : OutReadSets.ReadSetAcks) {
        auto& rec = p->Record;
        auto& ack = *response->Record.AddOutRSAcks();
        ack.SetTxId(rec.GetTxId());
        ack.SetStep(rec.GetStep());
        ack.SetOrigin(rec.GetTabletConsumer());
        ack.SetSource(rec.GetTabletSource());
        ack.SetDestination(rec.GetTabletDest());
        ack.SetSeqNo(rec.GetSeqno());
    }

    for (auto& pr : Pipeline.GetDelayedAcks()) {
        for (auto& ack : pr.second) {
            auto* ev = ack->CastAsLocal<TEvTxProcessing::TEvReadSetAck>();
            if (ev) {
                auto& rec = ev->Record;
                auto& ack = *response->Record.AddDelayedRSAcks();
                ack.SetTxId(rec.GetTxId());
                ack.SetStep(rec.GetStep());
                ack.SetOrigin(rec.GetTabletConsumer());
                ack.SetSource(rec.GetTabletSource());
                ack.SetDestination(rec.GetTabletDest());
                ack.SetSeqNo(rec.GetSeqno());
            }
        }
    }

    for (auto& e : OutReadSets.Expectations) {
        ui64 source = e.first;
        for (auto& pr : e.second) {
            auto& p = *response->Record.AddExpectations();
            p.SetSource(source);
            p.SetTxId(pr.first);
            p.SetStep(pr.second);
        }
    }

    for (auto& pr : PersistentTablets) {
        auto& p = *response->Record.AddPipes();
        p.SetDestination(pr.first);
        p.SetOutReadSets(pr.second.OutReadSets.size());
        p.SetSubscribed(pr.second.Subscribed);
    }

    Send(ev->Sender, response);
}

static TString MakeReadSetData(bool commit) {
    NKikimrTx::TReadSetData data;
    data.SetDecision(commit ? NKikimrTx::TReadSetData::DECISION_COMMIT : NKikimrTx::TReadSetData::DECISION_ABORT);

    TString encoded;
    YDB_LOG_ENSURE(data.SerializeToString(&encoded));

    return encoded;
}

void TDataShard::HandleMonSendReadSetToSelf(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext &ctx) {
    auto cgi = ev->Get()->Cgi();
    ui64 step = 0, txId = 0, srcTabletId = 0, seqNo = 0;
    bool commit = false;
    if (!cgi.Has("step") || !TryFromString(cgi.Get("step"), step) ||
        !cgi.Has("txId") || !TryFromString(cgi.Get("txId"), txId) ||
        !cgi.Has("srcTabletId") || !TryFromString(cgi.Get("srcTabletId"), srcTabletId) ||
        !cgi.Has("seqNo") || !TryFromString(cgi.Get("seqNo"), seqNo) ||
        !cgi.Has("commit") || !TryFromString(cgi.Get("commit"), commit)) {
        Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes("HTTP/1.1 400 Bad Request\r\nContent-Type: text-plain\r\nConnection: Close\r\n\r\nInvalid request parameters."));
        return;
    }
    auto tx = GetVolatileTxManager().FindByTxId(txId);
    if (!tx) {
        Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes("HTTP/1.1 400 Bad Request\r\nContent-Type: text-plain\r\nConnection: Close\r\n\r\nTransaction not found."));
        return;
    }
    if (step != tx->Version.Step) {
        Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes("HTTP/1.1 400 Bad Request\r\nContent-Type: text-plain\r\nConnection: Close\r\n\r\nMismatching transaction step."));
        return;
    }
    auto event = std::make_unique<TEvTxProcessing::TEvReadSet>(
        step, txId, srcTabletId, TabletID(), srcTabletId,
        MakeReadSetData(commit), seqNo
    );
    ctx.Send(ctx.SelfID, std::move(event));
    Send(ev->Sender, new NMon::TEvRemoteBinaryInfoRes("HTTP/1.1 200 OK\r\nContent-Type: text-plain\r\nConnection: Close\r\n\r\nRead Set is sent."));
}

void TDataShard::Handle(TEvDataShard::TEvGetSlowOpProfilesRequest::TPtr& ev) {
    auto* response = new TEvDataShard::TEvGetSlowOpProfilesResponse;
    response->Record.MutableStatus()->SetCode(Ydb::StatusIds::SUCCESS);
    Pipeline.FillStoredExecutionProfiles(response->Record);
    Send(ev->Sender, response);
}

} // namespace NKikimr::NDataShard

#undef YDB_LOG_THIS_FILE_COMPONENT
