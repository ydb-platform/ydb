#include "controller_impl.h"
#include "logging.h"
#include "private_events.h"
#include "target_base.h"

#include <ydb/core/tx/replication/ydb_proxy/ydb_proxy.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TTargetDescriber: public TActorBootstrapped<TTargetDescriber> {
    void DescribeTarget(ui64 id) {
        Y_ABORT_UNLESS(Targets.contains(id));
        Send(YdbProxy, new TEvYdbProxy::TEvDescribeTableRequest(Targets.at(id), {}), 0, id);
    }

    void Reply() {
        Send(Parent, new TEvPrivate::TEvDescribeTargetsResult(Sender, ReplicationId, std::move(Result)));
        PassAway();
    }

    void Handle(TEvYdbProxy::TEvDescribeTableResponse::TPtr& ev) {
        YDB_LOG_TRACE("Handle",
            {"ev", ev->Get()->ToString()});

        if (!Targets.contains(ev->Cookie)) {
            YDB_LOG_WARN("Unknown describe response",
                {"cookie", ev->Cookie});
            return;
        }

        const auto id = ev->Cookie;
        const auto& path = Targets.at(id);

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
        } else {
            YDB_LOG_ERROR("Describe failed",
                {"id", id},
                {"path", path},
                {"status", result.GetStatus()},
                {"issues", result.GetIssues().ToOneLineString()});
            Result.emplace(id, std::nullopt);
        }

        if (Result.size() == Targets.size()) {
            Reply();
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
            THashMap<ui64, TString>&& targets)
        : Sender(sender)
        , Parent(parent)
        , ReplicationId(rid)
        , YdbProxy(proxy)
        , Targets (std::move(targets))
        , LogPrefix(CreateActorLogPrefix("TargetDescriber", ReplicationId))
    {
    }

    void Bootstrap() {
        YDB_LOG_CREATE_CONTEXT(LogPrefix);
        if (!YdbProxy || Targets.empty()) {
            return Reply();
        }

        // Source statistics are optional: even a live proxy may never receive
        // a response from the source. Return the available results on timeout.
        Schedule(TDuration::Seconds(5), new TEvents::TEvWakeup());
        for (const auto& [id, _] : Targets) {
            DescribeTarget(id);
        }

        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        YDB_LOG_CREATE_CONTEXT(LogPrefix,
            {"actorState", "StateWork"});
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvYdbProxy::TEvDescribeTableResponse, Handle);
            sFunc(TEvents::TEvWakeup, Reply);
            sFunc(TEvents::TEvPoison, Reply);
        }
    }

private:
    const TActorId Sender;
    const TActorId Parent;
    const ui64 ReplicationId;
    const TActorId YdbProxy;
    const THashMap<ui64, TString> Targets;
    const NActors::NStructuredLog::TStructuredMessage LogPrefix;

    TEvPrivate::TEvDescribeTargetsResult::TResult Result;

}; // TTargetDescriber

class TController::TTxDescribeReplication: public TTxBase {
    const TActorId Sender;
    TEvController::TEvDescribeReplication::TPtr PubEv;
    TEvPrivate::TEvDescribeTargetsResult::TPtr PrivEv;
    TReplication::TPtr Replication;
    THolder<TEvController::TEvDescribeReplicationResult> Result;
    THashMap<ui64, TString> TargetsToDescribe;

public:
    explicit TTxDescribeReplication(TController* self, TEvController::TEvDescribeReplication::TPtr& ev)
        : TTxBase("TxDescribeReplication", self)
        , Sender(ev->Sender)
        , PubEv(ev)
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

                TargetsToDescribe.emplace(tid, target->GetSrcPath());
            }

            if (TargetsToDescribe) {
                return true;
            }
        }

        return DescribeReplication(Replication, record.GetIncludeStats());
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

        Replication->RemoveTargetDescriber(PrivEv->Sender);
        return DescribeReplication(Replication, false);
    }

    bool DescribeReplication(TReplication::TPtr replication, bool includeDetailedStats) {
        Result = MakeHolder<TEvController::TEvDescribeReplicationResult>();
        Result->Record.SetStatus(NKikimrReplication::TEvDescribeReplicationResult::SUCCESS);
        Result->Record.MutableConnectionParams()->CopyFrom(replication->GetConfig().GetSrcConnectionParams());
        Result->Record.MutableConsistencySettings()->CopyFrom(replication->GetConfig().GetConsistencySettings());
        if (const auto& bootstrap = replication->GetBootstrap();
            bootstrap.Phase != TReplication::EBootstrapPhase::None)
        {
            using TProto = NKikimrReplication::TBootstrapState;
            auto& out = *Result->Record.MutableBootstrapState();
            switch (bootstrap.Phase) {
            case TReplication::EBootstrapPhase::None:
                break;
            case TReplication::EBootstrapPhase::Preparing:
                out.SetPhase(TProto::PREPARING);
                break;
            case TReplication::EBootstrapPhase::Exporting:
                out.SetPhase(TProto::EXPORTING);
                break;
            case TReplication::EBootstrapPhase::Verifying:
                out.SetPhase(TProto::VERIFYING);
                break;
            case TReplication::EBootstrapPhase::Importing:
                out.SetPhase(TProto::IMPORTING);
                break;
            case TReplication::EBootstrapPhase::HandingOver:
                out.SetPhase(TProto::HANDING_OVER);
                break;
            case TReplication::EBootstrapPhase::Completed:
                out.SetPhase(TProto::COMPLETED);
                break;
            }
            out.SetBootstrapId(bootstrap.Id);
            out.SetAttempt(bootstrap.Attempt);
            if (bootstrap.Prefix) {
                out.SetPrefix(bootstrap.Prefix);
            }
            if (bootstrap.ExportId) {
                out.SetExportId(bootstrap.ExportId);
            }
            if (bootstrap.ImportId) {
                out.SetImportId(bootstrap.ImportId);
            }
        }

        if (replication->GetConfig().HasAvailabilityPeriod()) {
            Result->Record.MutableAvailabilityPeriod()->CopyFrom(replication->GetConfig().GetAvailabilityPeriod());
        } else if (!replication->GetConfig().HasTransferSpecific()) {
            Result->Record.MutableAvailabilityPeriod()->MutableDuration()->set_seconds(
                AppData()->ReplicationConfig.GetConsumerAvailabilityPeriodSeconds());
        }
        if (replication->GetConfig().GetConsistencySettings().HasGlobal() && Self->GetSingle() == replication) {
            auto* transactions = Result->Record.MutableTransactions();
            // CommittingTxId is already included in AssignedTxIds. Entries are
            // removed by TTxCommitChanges and restored from Schema::TxIds on restart.
            for (const auto& [version, txId] : Self->GlobalWriteTxs.GetAssignedTxIds()) {
                auto* item = transactions->add_assigned();
                item->mutable_upper_bound_barrier()->set_plan_step(version.Step);
                item->mutable_upper_bound_barrier()->set_tx_id(version.TxId);
                item->set_write_tx_id(txId);
            }
            for (const auto& [version, _] : Self->PendingTxId) {
                auto* item = transactions->add_pending();
                item->set_plan_step(version.Step);
                item->set_tx_id(version.TxId);
            }
        }

        using TInitialScanProgress = NYdb::NTable::TChangefeedDescription::TInitialScanProgress;
        std::optional<TInitialScanProgress> totalScanProgress;

        if (PrivEv) {
            totalScanProgress = std::make_optional<TInitialScanProgress>();
        }

        bool isTransfer = replication->GetConfig().HasTransferSpecific();
        if (isTransfer) {
            auto& specific = replication->GetConfig().GetTransferSpecific();

            auto& transferSpecific = *Result->Record.MutableTransferSpecific();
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

                auto& transferSpecific = *Result->Record.MutableTransferSpecific();
                transferSpecific.MutableTarget()->SetConsumerName(target->GetStreamConsumerName()
                    ? target->GetStreamConsumerName()
                    : specific.GetTarget().GetConsumerName());

                if (auto* stats = target->GetStats()) {
                    stats->Serialize(Result->Record, includeDetailedStats);
                }
            }

            auto& item = *Result->Record.AddTargets();
            item.SetId(target->GetId());
            item.SetSrcPath(target->GetSrcPath());
            item.SetDstPath(target->GetDstPath());

            if (target->GetStreamName()) {
                item.SetSrcStreamName(target->GetStreamName());
            }
            if (const auto lag = target->GetLag()) {
                item.SetLagMilliSeconds(lag->MilliSeconds());
            }
            if (target->GetIssue()) {
                auto& issue = *item.AddIssues();
                issue.set_severity(static_cast<uint32_t>(NYdb::NIssue::ESeverity::Error));
                issue.set_message(target->GetIssue());
            }

            if (PrivEv) {
                const auto& result = PrivEv->Get()->Result;

                auto it = result.find(tid);
                if (it == result.end() || !it->second) {
                    totalScanProgress.reset();
                    continue;
                }

                const auto& changefeeds = it->second->GetTableDescription().GetChangefeedDescriptions();
                auto* cfPtr = FindIfPtr(changefeeds, [target](const NYdb::NTable::TChangefeedDescription& cf) {
                    return cf.GetName() == target->GetStreamName();
                });

                if (!cfPtr || !cfPtr->GetInitialScanProgress()) {
                    totalScanProgress.reset();
                    continue;
                }

                item.SetInitialScanProgress(cfPtr->GetInitialScanProgress()->GetProgress());
                if (totalScanProgress) {
                    *totalScanProgress += *cfPtr->GetInitialScanProgress();
                }
            }
        }

        auto& state = *Result->Record.MutableState();
        switch (replication->GetState()) {
        case TReplication::EState::Ready:
        case TReplication::EState::Removing:
            state.MutableStandBy();
            if (const auto lag = replication->GetLag()) {
                state.MutableStandBy()->SetLagMilliSeconds(lag->MilliSeconds());
            }
            if (totalScanProgress) {
                state.MutableStandBy()->SetInitialScanProgress(totalScanProgress->GetProgress());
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

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        if (Result) {
            ctx.Send(Sender, Result.Release());
        } else if (TargetsToDescribe) {
            Y_ABORT_UNLESS(Replication);
            Replication->AddTargetDescriber(ctx.Register(new TTargetDescriber(
                Sender,
                ctx.SelfID,
                Replication->GetId(),
                Replication->GetYdbProxy(),
                std::move(TargetsToDescribe))));
        }
    }

}; // TTxDescribeReplication

void TController::RunTxDescribeReplication(TEvController::TEvDescribeReplication::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDescribeReplication(this, ev), ctx);
}

void TController::RunTxDescribeReplication(TEvPrivate::TEvDescribeTargetsResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxDescribeReplication(this, ev), ctx);
}

}
