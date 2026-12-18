#include "controller_impl.h"
#include "logging.h"
#include "private_events.h"
#include "schema_sync.h"
#include "target_base.h"
#include "util.h"

#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/yql/public/ydb_issue/ydb_issue_message.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <google/protobuf/util/time_util.h>
#include <library/cpp/protobuf/interop/cast.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/string/builder.h>
#include <util/generic/map.h>

#include <variant>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

using TDescribeResult = TEvPrivate::TEvDescribeTargetsResult;

struct TTableToDescribe {
    TString SrcPath;
};

struct TTopicToDescribe {
    TString SrcPath;
    TString Consumer;
};

using TTargetToDescribe = std::variant<TTableToDescribe, TTopicToDescribe>;

// Source statistics are optional: a stats request gets the available results after this time.
constexpr auto DescribeStatsTimeout = TDuration::Seconds(5);

bool HasStats(const TDescribeResult::TTargetResult& result) {
    return std::visit([](const auto& x) { return x.has_value(); }, result);
}

class TTargetDescriber: public TActorBootstrapped<TTargetDescriber> {
    void Reply() {
        // The next round starts at the first target sent after the first batch (or never sent) without fresh stats.
        std::optional<ui64> cursor;
        auto it = Targets.lower_bound(Cursor);
        for (ui32 i = 0; Sent && i < Targets.size(); ++i, ++it) {
            if (it == Targets.end()) {
                it = Targets.begin();
            }
            const auto* result = Result.FindPtr(it->first);
            if (i >= MaxInflight && (!result || !HasStats(*result))) {
                cursor = it->first;
                break;
            }
        }
        if (!Snapshot) {
            Snapshot = std::make_shared<const TDescribeResult::TResult>(std::move(Result));
        }
        Send(Parent, new TEvPrivate::TEvDescribeTargetsResult(Sender, ReplicationId, Revision, cursor, std::move(Snapshot)));
        PassAway();
    }

    std::shared_ptr<const TDescribeResult::TResult> GetSnapshot() {
        if (!Snapshot) {
            Snapshot = std::make_shared<const TDescribeResult::TResult>(Result);
        }
        return Snapshot;
    }

    void Handle(TEvPrivate::TEvJoinTargetDescriber::TPtr& ev) {
        if (ev->Get()->Deadline < DeadlineAt) {
            Waiters.push_back(ev->Get()->Waiter);
            Schedule(ev->Get()->Deadline - TActivationContext::Now(), new TEvents::TEvWakeup(Waiters.size()));
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        const auto tag = ev->Get()->Tag;
        if (!tag) {
            return Reply();
        }
        // A waiter out of time gets the stats collected so far.
        Send(Parent, new TEvPrivate::TEvDescribeTargetsResult(Waiters.at(tag - 1), ReplicationId, Revision, std::nullopt,
            GetSnapshot(), true));
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        const auto* table = std::get_if<TTableToDescribe>(Targets.FindPtr(ev->Cookie));
        if (!table) {
            YDB_LOG_WARN("Unknown describe response",
                {"cookie", ev->Cookie});
            return;
        }

        const auto id = ev->Cookie;
        const auto& path = table->SrcPath;

        if (Result.contains(id)) {
            YDB_LOG_WARN("Duplicate describe response",
                {"id", id},
                {"path", path});
            return;
        }

        auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            YDB_LOG_DEBUG("Describe succeeded",
                {"id", id},
                {"path", path});
            Result.emplace(id, std::move(result));
            Snapshot.reset();
        } else {
            YDB_LOG_ERROR("Describe failed",
                {"id", id},
                {"path", path},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
            Result.emplace(id, TDescribeResult::TTableResult{});
            Snapshot.reset();
        }

        OnResult();
    }

    void Handle(TEvYdbProxy::TEvDescribeConsumerResponse::TPtr& ev) {
        const auto id = ev->Cookie;
        const auto* target = std::get_if<TTopicToDescribe>(Targets.FindPtr(id));
        if (!target || Result.contains(id)) {
            return;
        }

        std::optional<ui64> lagMs;
        const auto& result = ev->Get()->Result;
        if (result.IsSuccess()) {
            const auto& description = NYdb::TProtoAccessor::GetProto(result.GetConsumerDescription());
            const auto& stats = description.consumer().consumer_stats();
            if (stats.has_max_committed_time_lag() && !description.partitions().empty()
                && AllOf(description.partitions(), [](const auto& partition) {
                    return partition.partition_consumer_stats().has_max_committed_time_lag();
                }))
            {
                lagMs = google::protobuf::util::TimeUtil::DurationToMilliseconds(stats.max_committed_time_lag());
            }
        }

        Result.emplace(id, lagMs);
        Snapshot.reset();
        OnResult();
    }

    void OnResult() {
        --Inflight;
        if (Result.size() == Targets.size()) {
            Reply();
        } else {
            SendRequests();
        }
    }

    void SendRequests() {
        for (; Inflight < MaxInflight && Sent < Targets.size(); ++Inflight, ++Sent) {
            if (Next == Targets.end()) {
                Next = Targets.begin();
            }
            const auto& [id, target] = *Next++;
            if (const auto* topic = std::get_if<TTopicToDescribe>(&target)) {
                Send(YdbProxy, new TEvYdbProxy::TEvDescribeConsumerRequest(topic->SrcPath, topic->Consumer,
                    NYdb::NTopic::TDescribeConsumerSettings().IncludeStats(true).Deadline(Deadline)), 0, id);
            } else {
                Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(std::get<TTableToDescribe>(target).SrcPath,
                    NYdb::NTable::TDescribeTableSettings().Deadline(Deadline)), 0, id);
            }
        }
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_TARGET_DESCRIBER;
    }

    explicit TTargetDescriber(
            const TActorId& sender,
            const TActorId& parent,
            ui64 rid,
            const TActorId& proxy,
            ui64 revision,
            ui64 cursor,
            TInstant deadline,
            TMap<ui64, TTargetToDescribe>&& targets)
        : Sender(sender)
        , Parent(parent)
        , ReplicationId(rid)
        , YdbProxy(proxy)
        , Revision(revision)
        , Cursor(cursor)
        , DeadlineAt(deadline)
        , Targets(std::move(targets))
        , LogPrefix(CreateActorLogPrefix("TargetDescriber", ReplicationId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        const auto now = TActivationContext::Now();
        if (!YdbProxy || Targets.empty() || now >= DeadlineAt) {
            return Reply();
        }

        // Even a live proxy may never receive a response from the source: return the available results on timeout.
        const auto timeout = DeadlineAt - now;
        Deadline = NYdb::TDeadline::AfterDuration(timeout);
        Schedule(timeout, new TEvents::TEvWakeup());
        // Start where the previous round stopped, so a timeout cannot starve the same targets.
        Next = Targets.lower_bound(Cursor);
        SendRequests();
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            hFunc(TEvYdbProxy::TEvDescribeConsumerResponse, Handle);
            hFunc(TEvPrivate::TEvJoinTargetDescriber, Handle);
            hFunc(TEvents::TEvWakeup, Handle);
            sFunc(TEvents::TEvPoison, Reply);
        }
    }

private:
    const TActorId Sender;
    const TActorId Parent;
    const ui64 ReplicationId;
    const TActorId YdbProxy;
    const ui64 Revision;
    const ui64 Cursor;
    const TInstant DeadlineAt;
    const TMap<ui64, TTargetToDescribe> Targets;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    static constexpr ui32 MaxInflight = 32;
    NYdb::TDeadline Deadline;
    TMap<ui64, TTargetToDescribe>::const_iterator Next;
    ui32 Inflight = 0;
    ui32 Sent = 0;
    TEvPrivate::TEvDescribeTargetsResult::TResult Result;
    // Rebuilt from Result only after it changes.
    std::shared_ptr<const TEvPrivate::TEvDescribeTargetsResult::TResult> Snapshot;
    TVector<TActorId> Waiters;

}; // TTargetDescriber

} // anonymous namespace

class TController::TTxDescribeReplication: public TTxBase {
    const TActorId Sender;
    TEvController::TEvDescribeReplication::TPtr PubEv;
    // Carried from the caller's first request through replays.
    const std::optional<TDescribeStatsCarry> Carry;
    TEvPrivate::TEvDescribeTargetsResult::TPtr PrivEv;
    TReplication::TPtr Replication;
    THolder<TEvController::TEvDescribeReplicationResult> Result;
    TMap<ui64, TTargetToDescribe> TargetsToDescribe;

    using TInitialScanProgress = NYdb::NTable::TChangefeedDescription::TInitialScanProgress;

    static bool CanDescribeMirror(const TReplication& replication, const TReplication::ITarget& target) {
        return target.GetKind() == TReplication::ETargetKind::Topic
            && replication.GetState() == TReplication::EState::Ready
            && replication.GetDesiredState() == TReplication::EState::Ready
            && target.GetDstState() == TReplication::EDstState::Ready
            && target.GetStreamState() == TReplication::EStreamState::Ready;
    }

    static bool NeedsTableDescribe(TReplication::ETargetKind kind) {
        return EqualToOneOf(kind, TReplication::ETargetKind::Table, TReplication::ETargetKind::IndexTable);
    }

    static std::optional<TInitialScanProgress> GetScanProgress(
            const TReplication& replication,
            TReplication::ITarget& target,
            const TDescribeResult::TResult* result,
            ui64 revision)
    {
        if (const auto* cached = target.GetFinalScanProgress(replication.GetCredentialsRevision())) {
            if (!*cached) {
                return std::nullopt;
            }
            return TInitialScanProgress((*cached)->first, (*cached)->second);
        }

        const auto* stats = result ? result->FindPtr(target.GetId()) : nullptr;
        const auto* table = stats ? std::get_if<TDescribeResult::TTableResult>(stats) : nullptr;
        if (!table || !*table) {
            return std::nullopt;
        }

        const auto& changefeeds = (*table)->GetTableDescription().GetChangefeedDescriptions();
        const auto* cf = FindIfPtr(changefeeds, [&target](const NYdb::NTable::TChangefeedDescription& cf) {
            return cf.GetName() == target.GetStreamName();
        });
        if (!cf) {
            return std::nullopt;
        }

        const auto& progress = cf->GetInitialScanProgress();
        // A changefeed out of the initial scan state never scans again: stop describing it.
        if (target.GetStreamState() == TReplication::EStreamState::Ready
            && EqualToOneOf(cf->GetState(), NYdb::NTable::EChangefeedState::Enabled, NYdb::NTable::EChangefeedState::Disabled)
            && (!progress || progress->GetPartsCompleted() >= progress->GetPartsTotal()))
        {
            // Keyed by the describer's revision: a reply from a replaced source is never used.
            target.SetFinalScanProgress(revision, progress
                ? std::make_optional(std::make_pair(progress->GetPartsTotal(), progress->GetPartsCompleted()))
                : std::nullopt);
        }

        return progress;
    }

public:
    explicit TTxDescribeReplication(TController* self, TEvController::TEvDescribeReplication::TPtr& ev,
            std::optional<TDescribeStatsCarry> carry)
        : TTxBase("TxDescribeReplication", self)
        , Sender(ev->Sender)
        , PubEv(ev)
        , Carry(std::move(carry))
    {
    }

    explicit TTxDescribeReplication(TController* self, TEvPrivate::TEvDescribeTargetsResult::TPtr& ev)
        : TTxBase("TxDescribeReplication", self)
        , Sender(ev->Get()->Sender)
        , PrivEv(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_DESCRIBE_REPLICATION;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (PubEv) {
            return ExecutePub(txc, ctx);
        } else if (PrivEv) {
            return ExecutePriv(txc, ctx);
        } else {
            Y_ABORT("unreachable");
        }
    }

    bool ExecutePub(TTransactionContext&, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", PubEv->Get()->ToString()});

        const auto& record = PubEv->Get()->Record;
        const auto pathId = TPathId::FromProto(record.GetPathId());

        Replication = Self->Find(pathId);
        if (!Replication) {
            Result = MakeHolder<TEvController::TEvDescribeReplicationResult>();
            Result->Record.SetStatus(NKikimrReplication::TEvDescribeReplicationResult::NOT_FOUND);
            return true;
        }

        if (record.GetIncludeStats()
            && !Replication->GetConfig().HasTransferSpecific()
            && Replication->GetState() != TReplication::EState::Done
            && Replication->GetDesiredState() != TReplication::EState::Done
            && Replication->GetYdbProxy())
        {
            for (ui64 tid = 0; tid < Replication->GetNextTargetId(); ++tid) {
                auto* target = Replication->FindTarget(tid);
                if (!target) {
                    continue;
                }

                if (CanDescribeMirror(*Replication, *target)) {
                    TargetsToDescribe.emplace(tid, TTopicToDescribe{target->GetSrcPath(), target->GetStreamConsumerName()});
                } else if (NeedsTableDescribe(target->GetKind())
                    && !target->GetFinalScanProgress(Replication->GetCredentialsRevision()))
                {
                    TargetsToDescribe.emplace(tid, TTableToDescribe{target->GetSrcPath()});
                }
            }

            if (TargetsToDescribe) {
                return true;
            }

            return DescribeReplication(Replication, true, true);
        }

        return DescribeReplication(Replication, record.GetIncludeStats(), false);
    }

    bool ExecutePriv(TTransactionContext&, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX(ctx, "Execute",
            {"ev", PrivEv->Get()->ToString()});

        const auto rid = PrivEv->Get()->ReplicationId;

        Replication = Self->Find(rid);
        if (!Replication) {
            Result = MakeHolder<TEvController::TEvDescribeReplicationResult>();
            Result->Record.SetStatus(NKikimrReplication::TEvDescribeReplicationResult::NOT_FOUND);
            return true;
        }

        if (PrivEv->Get()->Partial) {
            return DescribeReplication(Replication, false, true);
        }

        Replication->RemoveTargetDescriber(PrivEv->Sender);
        if (const auto cursor = PrivEv->Get()->Cursor) {
            Replication->SetTargetDescriberCursor(*cursor);
        }
        return DescribeReplication(Replication, false, true);
    }

<<<<<<< HEAD
    bool DescribeReplication(TReplication::TPtr replication, bool includeDetailedStats) {
        Result = MakeHolder<TEvController::TEvDescribeReplicationResult>();
        Result->Record.SetStatus(NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        Result->Record.MutableConnectionParams()->CopyFrom(replication->GetConfig().GetSrcConnectionParams());
        Result->Record.MutableConsistencySettings()->CopyFrom(replication->GetConfig().GetConsistencySettings());
=======
    bool DescribeReplication(TReplication::TPtr replication, bool includeDetailedStats, bool includeScanProgress) {
        Result = BuildResult(replication, includeDetailedStats, includeScanProgress, PrivEv ? PrivEv->Get()->Result.get() : nullptr);
        return true;
    }

    THolder<TEvController::TEvDescribeReplicationResult> BuildResult(TReplication::TPtr replication,
            bool includeDetailedStats, bool includeScanProgress, const TDescribeResult::TResult* describeResult)
    {
        auto reply = MakeHolder<TEvController::TEvDescribeReplicationResult>();
        reply->Record.SetStatus(NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        auto& params = *reply->Record.MutableConnectionParams();
        params.CopyFrom(replication->GetConfig().GetSrcConnectionParams());
        if (params.HasIamCredentials() && params.GetIamCredentials().HasInitialToken()) {
            params.MutableIamCredentials()->MutableInitialToken()->ClearToken();
        } else if (params.HasOAuthToken()) {
            params.MutableOAuthToken()->ClearToken();
        } else if (params.HasStaticCredentials()) {
            params.MutableStaticCredentials()->ClearPassword();
        }
        reply->Record.MutableConsistencySettings()->CopyFrom(replication->GetConfig().GetConsistencySettings());
>>>>>>> 785c349f59c (fix: bound replication describe --stats fan-out to the source (#63131))
        if (replication->GetConfig().HasAvailabilityPeriod()) {
            reply->Record.MutableAvailabilityPeriod()->CopyFrom(replication->GetConfig().GetAvailabilityPeriod());
        } else if (!replication->GetConfig().HasTransferSpecific()) {
            reply->Record.MutableAvailabilityPeriod()->MutableDuration()->set_seconds(
                AppData()->ReplicationConfig.GetConsumerAvailabilityPeriodSeconds());
        }
        if (replication->GetConfig().GetConsistencySettings().HasGlobal() && Self->GetSingle() == replication) {
            auto* transactions = reply->Record.MutableTransactions();
            // CommittingTxId is already included in AssignedTxIds. Entries are
            // removed by TTxCommitChanges and restored from Schema::TxIds on restart.
            for (const auto& [range, txId] : Self->GlobalWriteTxs.GetAssignedTxIds()) {
                auto* item = transactions->add_assigned();
                item->mutable_upper_bound_barrier()->set_plan_step(range.To.Step);
                item->mutable_upper_bound_barrier()->set_tx_id(range.To.TxId);
                item->set_write_tx_id(txId);
            }
            for (const auto& [version, _] : Self->PendingTxId) {
                auto* item = transactions->add_pending();
                item->set_plan_step(version.Step);
                item->set_tx_id(version.TxId);
            }
        }

        THashMap<ui64, TString> topicIssues;
        if (IsSchemaSync(replication->GetConfig())) {
            auto& schemaSync = *reply->Record.MutableSchemaSync();
            schemaSync.SetEnabled(true);
            replication->GetSchemaSync().Serialize(schemaSync);
            topicIssues = replication->GetSchemaSync().CollectTopicIssues();
        }

        std::optional<TInitialScanProgress> totalScanProgress(std::in_place);
        bool hasTableTarget = false;

        bool isTransfer = replication->GetConfig().HasTransferSpecific();
        if (isTransfer) {
            auto& specific = replication->GetConfig().GetTransferSpecific();

            auto& transferSpecific = *reply->Record.MutableTransferSpecific();
            transferSpecific.MutableTarget()->SetSrcPath(specific.GetTarget().GetSrcPath());
            transferSpecific.MutableTarget()->SetDstPath(specific.GetTarget().GetDstPath());
            transferSpecific.MutableTarget()->SetTransformLambda(specific.GetTarget().GetTransformLambda());
            transferSpecific.MutableBatching()->CopyFrom(specific.GetBatching());
        }

        for (ui64 tid = 0; tid < replication->GetNextTargetId(); ++tid) {
            auto* target = replication->FindTarget(tid);
            if (!target) {
                continue;
            }

            if (isTransfer) {
                // transfer always has one target
                auto& specific = replication->GetConfig().GetTransferSpecific();

                auto& transferSpecific = *reply->Record.MutableTransferSpecific();
                transferSpecific.MutableTarget()->SetConsumerName(target->GetStreamConsumerName()
                    ? target->GetStreamConsumerName()
                    : specific.GetTarget().GetConsumerName());

                if (auto* stats = target->GetStats()) {
                    stats->Serialize(reply->Record, includeDetailedStats);
                }
            }

            auto& item = *reply->Record.AddTargets();
            item.SetId(target->GetId());
            item.SetSrcPath(target->GetSrcPath());
            item.SetDstPath(target->GetDstPath());
            if (auto it = Self->ChecksumStates.find(std::make_pair(replication->GetId(), target->GetId()));
                it != Self->ChecksumStates.end() && !it->second.CheckStateVersions.empty())
            {
                auto& status = *item.MutableChecksumStatus();
                const auto& checks = it->second;
                const auto& latest = checks.Checks.at(*checks.CheckStateVersions.rbegin());
                if (latest.GetFinishedAt()) {
                    status.set_status(latest.GetStatusCode());
                    *status.mutable_finished_at() = NProtoInterop::CastToProto(*latest.GetFinishedAt());
                }
                NYql::IssuesToMessage(latest.GetIssues(), status.mutable_issues());
                const auto& results = checks.Results;
                for (auto iter = results.rbegin(); iter != results.rend(); ++iter) {
                    const auto& result = checks.Checks.at(*iter);
                    auto& out = *status.add_last_results();
                    out.mutable_source()->set_row_count(result.GetSrcChecksum().RowCount);
                    out.mutable_source()->set_hash(result.GetSrcChecksum().Hash);
                    out.mutable_destination()->set_row_count(result.GetDstChecksum().RowCount);
                    out.mutable_destination()->set_hash(result.GetDstChecksum().Hash);
                    out.set_matches(result.GetVerdict() == EChecksumVerdict::Match);
                    *out.mutable_finished_at() = NProtoInterop::CastToProto(*result.GetFinishedAt());
                    out.mutable_source_snapshot()->set_plan_step(result.GetSrcVersion().Step);
                    out.mutable_source_snapshot()->set_tx_id(result.GetSrcVersion().TxId);
                    out.mutable_destination_snapshot()->set_plan_step(result.GetDstSnapshotVersion()->Step);
                    out.mutable_destination_snapshot()->set_tx_id(result.GetDstSnapshotVersion()->TxId);
                    out.set_algorithm(result.GetAlgorithm());
                }
            }

            if (target->GetStreamName()) {
                item.SetSrcStreamName(target->GetStreamName());
            }
            if (const auto lag = target->GetLag()) {
                item.SetLagMilliSeconds(lag->MilliSeconds());
            }
<<<<<<< HEAD
<<<<<<< HEAD
            for (const auto& index : target->GetNotReplicatedIndexes()) {
                auto& issue = *item.AddIssues();
                issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Warning));
                issue.set_message(TStringBuilder() << "Source index was left out of the destination: " << index);
=======
            if (target->GetIssue()) {
                auto& issue = *item.AddIssues();
                issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Error));
                issue.set_message(target->GetIssue());
<<<<<<< HEAD
>>>>>>> ad85e0130db (feat: report per-item issues in an async replication description (#60892))
=======
=======
            const auto addIssue = [&](const TString& message) {
                auto& issue = *item.AddIssues();
                issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Error));
                issue.set_message(message);
            };
            if (target->GetIssue()) {
                addIssue(target->GetIssue());
>>>>>>> 07e453ac778 (fix replication : isolate topic partition errors and prevent duplicate CDC registration (#63097))
            } else if (const auto* heldError = replication->GetHeldError(tid)) {
                auto& issue = *item.AddIssues();
                issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Warning));
                TString message = TStringBuilder() << "Worker stopped, waiting for a schema sync round: " << *heldError;
                issue.set_message(TruncatedIssue(message));
>>>>>>> 31a1b7e8741 (fix: show a held worker error in async replication describe (#63124))
            }
            if (const auto* issue = topicIssues.FindPtr(tid); issue && *issue != target->GetIssue()) {
                addIssue(*issue);
            }
            for (const auto& index : target->GetNotReplicatedIndexes()) {
                auto& issue = *item.AddIssues();
                issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Warning));
                issue.set_message(TStringBuilder() << "Source index was left out of the destination: " << index);
            }

            const auto* stats = describeResult ? describeResult->FindPtr(tid) : nullptr;
            if (stats && CanDescribeMirror(*replication, *target)) {
                const auto* lag = std::get_if<TDescribeResult::TTopicLagMs>(stats);
                if (lag && *lag) {
                    item.SetLagMilliSeconds(**lag);
                }
            } else if (includeScanProgress && NeedsTableDescribe(target->GetKind())) {
                hasTableTarget = true;
                const auto progress = GetScanProgress(*replication, *target, describeResult,
                    PrivEv ? PrivEv->Get()->Revision : 0);
                if (!progress) {
                    totalScanProgress.reset();
                    continue;
                }

                item.SetInitialScanProgress(progress->GetProgress());
                if (totalScanProgress) {
                    *totalScanProgress += *progress;
                }
            }
        }

        auto& state = *reply->Record.MutableState();
        switch (replication->GetState()) {
        case TReplication::EState::Ready:
        case TReplication::EState::Removing:
            state.MutableStandBy();
            if (const auto lag = replication->GetLag()) {
                state.MutableStandBy()->SetLagMilliSeconds(lag->MilliSeconds());
            }
            if (hasTableTarget && totalScanProgress) {
                state.MutableStandBy()->SetInitialScanProgress(totalScanProgress->GetProgress());
            }
            if (IsSchemaSync(replication->GetConfig())) {
                auto addWarning = [&](const TString& message) {
                    auto& issue = *state.MutableStandBy()->AddIssues();
                    issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Warning));
                    issue.set_message(message);
                };
                if (const auto failed = CountFailedTargets(*replication)) {
                    addWarning(TStringBuilder() << "Schema sync degraded: " << failed << " target(s) failed");
                }
                if (const auto& issue = replication->GetSchemaSync().RoundIssue) {
                    addWarning(TStringBuilder() << "Schema sync round failed: " << issue);
                }
            }
            break;
        case TReplication::EState::Done:
            state.MutableDone();
            break;
        case TReplication::EState::Paused:
            state.MutablePaused();
            break;
        case TReplication::EState::Error:
            if (auto issue = state.MutableError()->AddIssues()) {
                issue->set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Error));
                issue->set_message(replication->GetIssue());
            }
            break;
        }

        return reply;
    }

    // Answers with the round's fresh stats; the caller's own earlier stats fill the targets without them.
    // The last recipient takes the built response instead of a copy.
    void Answer(const TActorId& to, const TDescribeStatsCarry& carry, bool last, const TActorContext& ctx) {
        const auto& fresh = *PrivEv->Get()->Result;
        std::optional<TDescribeResult::TResult> merged;
        if (Replication && carry.Revision == PrivEv->Get()->Revision) {
            for (const auto& stats : carry.Stats) {
                for (const auto& [id, x] : *stats) {
                    const auto* y = (merged ? *merged : fresh).FindPtr(id);
                    if (HasStats(x) && (!y || !HasStats(*y))) {
                        if (!merged) {
                            merged = fresh;
                        }
                        merged->insert_or_assign(id, x);
                    }
                }
            }
        }
        if (merged) {
            ctx.Send(to, BuildResult(Replication, false, true, &*merged).Release());
        } else if (last) {
            ctx.Send(to, Result.Release());
        } else {
            auto result = MakeHolder<TEvController::TEvDescribeReplicationResult>();
            result->Record.CopyFrom(Result->Record);
            ctx.Send(to, result.Release());
        }
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Result && PrivEv && PrivEv->Get()->Partial) {
            // Answer only a caller still waiting: the round's final result may have answered it already.
            if (auto* info = Self->TargetDescriberInfos.FindPtr(PrivEv->Sender)) {
                if (auto it = FindIf(info->Waiters, [this](const auto& x) { return x.first == Sender; });
                    it != info->Waiters.end())
                {
                    const auto carry = std::move(it->second);
                    info->Waiters.erase(it);
                    Answer(Sender, carry, true, ctx);
                } else if (auto it = FindIf(info->Queued, [this](const auto& x) { return x.first->Sender == Sender; });
                    it != info->Queued.end())
                {
                    const auto carry = std::move(it->second);
                    info->Queued.erase(it);
                    Answer(Sender, carry, true, ctx);
                }
            }
        } else if (Result && PrivEv) {
            TDescribeStatsCarry own;
            TVector<std::pair<TActorId, TDescribeStatsCarry>> waiters;
            TVector<std::pair<TEvController::TEvDescribeReplication::TPtr, TDescribeStatsCarry>> queued;
            if (auto it = Self->TargetDescriberInfos.find(PrivEv->Sender); it != Self->TargetDescriberInfos.end()) {
                own = std::move(it->second.Carry);
                waiters = std::move(it->second.Waiters);
                queued = std::move(it->second.Queued);
                Self->TargetDescriberInfos.erase(it);
            }
            for (const auto& [waiter, carry] : waiters) {
                Answer(waiter, carry, false, ctx);
            }
            const auto revision = PrivEv->Get()->Revision;
            const auto& stats = PrivEv->Get()->Result;
            for (auto& [ev, carry] : queued) {
                if (carry.Deadline <= ctx.Now()) {
                    // Out of time: answer with this round's stats instead of starting another round.
                    Answer(ev->Sender, carry, false, ctx);
                    continue;
                }
                // Keep this round's stats for the replay: active scan progress is not cached.
                if (carry.Revision != revision) {
                    carry = TDescribeStatsCarry{.Deadline = carry.Deadline, .Revision = revision};
                }
                carry.Stats.insert(carry.Stats.begin(), stats);
                Self->RunTxDescribeReplication(ev, ctx, std::move(carry));
            }
            Answer(Sender, own, true, ctx);
        } else if (Result) {
            ctx.Send(Sender, Result.Release());
        } else if (TargetsToDescribe) {
            Y_ABORT_UNLESS(Replication);
            const auto revision = Replication->GetCredentialsRevision();
            auto carry = Carry.value_or(TDescribeStatsCarry{.Deadline = ctx.Now() + DescribeStatsTimeout});
            if (carry.Revision != revision) {
                carry = TDescribeStatsCarry{.Deadline = carry.Deadline, .Revision = revision};
            }
            // Concurrent stats requests share a running describer that covers their targets.
            for (const auto& describer : Replication->GetTargetDescribers()) {
                auto* info = Self->TargetDescriberInfos.FindPtr(describer);
                if (info && info->Revision == revision
                    && AllOf(TargetsToDescribe, [info](const auto& x) { return info->Targets.contains(x.first); }))
                {
                    // A replayed caller may have less time than the describer: it enforces the caller's deadline.
                    if (Carry) {
                        ctx.Send(describer, new TEvPrivate::TEvJoinTargetDescriber(Sender, carry.Deadline));
                    }
                    info->Waiters.emplace_back(Sender, std::move(carry));
                    return;
                }
            }
            // One describer per replication bounds its source requests: retry once the running one finishes.
            for (const auto& describer : Replication->GetTargetDescribers()) {
                if (auto* info = Self->TargetDescriberInfos.FindPtr(describer)) {
                    if (Carry) {
                        ctx.Send(describer, new TEvPrivate::TEvJoinTargetDescriber(Sender, carry.Deadline));
                    }
                    info->Queued.emplace_back(std::move(PubEv), std::move(carry));
                    return;
                }
            }

            TTargetDescriberInfo info{.Revision = revision};
            for (const auto& [tid, _] : TargetsToDescribe) {
                info.Targets.insert(tid);
            }
            const auto describer = ctx.Register(new TTargetDescriber(
                Sender,
                ctx.SelfID,
                Replication->GetId(),
                Replication->GetYdbProxy(),
                revision,
                Replication->GetTargetDescriberCursor(),
                carry.Deadline,
                std::move(TargetsToDescribe)));
            info.Carry = std::move(carry);
            Replication->AddTargetDescriber(describer);
            Self->TargetDescriberInfos.emplace(describer, std::move(info));
        }
    }

}; // TTxDescribeReplication

void TController::RunTxDescribeReplication(TEvController::TEvDescribeReplication::TPtr& ev, const TActorContext& ctx,
        std::optional<TDescribeStatsCarry> carry)
{
    Execute(new TTxDescribeReplication(this, ev, std::move(carry)), ctx);
}

void TController::RunTxDescribeReplication(TEvPrivate::TEvDescribeTargetsResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDescribeReplication(this, ev), ctx);
}

}
