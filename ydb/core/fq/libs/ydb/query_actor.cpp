#include <ydb/core/fq/libs/ydb/query_actor.h>

#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/query_actor/query_actor.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <library/cpp/threading/future/core/future.h>
#include <yql/essentials/public/issue/yql_issue.h>

#define YDB_LOG_THIS_FILE_COMPONENT LogComponent

namespace NFq {

namespace {

class TQuerySession final: public NKikimr::TQueryBase {
    using TBase = NKikimr::TQueryBase;

    struct TDataQuery {
        TString Sql;
        std::shared_ptr<NYdb::TParamsBuilder> Params;
        TEvQuerySession::TTxControl TxControl;
        NThreading::TPromise<NYdb::NTable::TDataQueryResult> Promise;
        TDuration OperationTimeout;
    };

public:
    TQuerySession()
        : NKikimr::TQueryBase(NKikimrServices::STREAMS_STORAGE_SERVICE, {}, {}, /* isSystemUser */ true, /* isStreamingMode */ true) {
    }

private:
    TString LogPrefix() const {
        return "TQuerySession: ";
    }

    TAutoPtr<NActors::IEventHandle> AfterRegister(const NActors::TActorId& self, const NActors::TActorId& parentId) override {
        Y_UNUSED(parentId);
        Become(&TQuerySession::StateWork);
        return NActors::IEventHandle::Create(self, self, NActors::NewEvent<NActors::TEvents::TEvBootstrap>());
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(NActors::TEvents::TEvBootstrap::EventType, DoBootstrap);
            hFunc(TEvQuerySession::TEvExecuteDataQuery, Handle);
            hFunc(TEvQuerySession::TEvRollbackTransaction, Handle);
            sFunc(NActors::TEvents::TEvPoison, DoPassAway);
            default:
                TBase::StateFunc(ev);
        }
    }

    void DoBootstrap() {
        TBase::Bootstrap();
        Become(&TQuerySession::StateWork);
    }

    void Handle(TEvQuerySession::TEvExecuteDataQuery::TPtr& ev) {
        Y_ABORT_UNLESS(!IsExecuting);
        Y_ABORT_UNLESS(!DataQuery);

        const auto& settings = ev->Get()->ExecDataQuerySettings;
        auto operationTimeout = settings.OperationTimeout_;
        if (!operationTimeout && settings.ClientTimeout_ && settings.ClientTimeout_ != TDuration::Max() &&
            settings.UseClientTimeoutForOperation_) {
            operationTimeout = settings.ClientTimeout_;
        }

        DataQuery = TDataQuery{ ev->Get()->Sql, ev->Get()->Params, ev->Get()->TxControl, ev->Get()->Promise, operationTimeout };
        ProcessQueries();
    }

    void Handle(TEvQuerySession::TEvRollbackTransaction::TPtr& /*ev*/) {
        Y_ABORT_UNLESS(!DataQuery);
        Finish(Ydb::StatusIds::INTERNAL_ERROR, "Rollback transaction", true);
    }

    void OnRunQuery() final {
        ReadyToExecute = true;
        ProcessQueries();
    }

    void OnQueryResult() final {
        Y_ABORT_UNLESS(IsExecuting);
        auto promise = DataQuery->Promise;
        DataQuery = std::nullopt;
        auto status = NYdb::TStatus(NYdb::EStatus::SUCCESS, NYdb::NIssue::TIssues());

        IsExecuting = false;
        promise.SetValue(
            NYdb::NTable::TDataQueryResult(std::move(status), std::move(ResultSets), std::nullopt, std::nullopt, false, std::nullopt));
        if (IsFinishing) {
            Finish();
        }
    }

    void OnFinish(Ydb::StatusIds::StatusCode statusCode, NYql::TIssues&& issues) final {
        if (DataQuery) {
            NYdb::TStatus status(static_cast<NYdb::EStatus>(statusCode), NYdb::NAdapters::ToSdkIssues(issues));
            DataQuery->Promise.SetValue(
                NYdb::NTable::TDataQueryResult(std::move(status), std::move(ResultSets), std::nullopt, std::nullopt, false, std::nullopt));
        }
        DataQuery = std::nullopt;
    }

    void ProcessQueries() {
        if (IsExecuting || !ReadyToExecute || !DataQuery) {
            return;
        }
        IsExecuting = true;

        TQueryBase::TTxControl tx;
        if (DataQuery->TxControl.Begin) {
            tx.Begin(true);
        }
        if (DataQuery->TxControl.Commit) {
            tx.Commit(true);
        }
        if (DataQuery->TxControl.Continue) {
            tx.Continue(true);
        }
        if (DataQuery->TxControl.SnapshotRead) {
            tx.SnapshotRead(true);
        }
        YDB_LOG_TRACE("Run query",
            {"logPrefix", LogPrefix()},
            {"sql", DataQuery->Sql},
            {"commit", tx.Commit_});
        RunDataQuery(DataQuery->Sql, DataQuery->Params.get(), tx, DataQuery->OperationTimeout);
    }

    void DoPassAway() {
        if (DataQuery) {
            IsFinishing = true;
            return;
        }
        Finish();
    }

private:
    std::optional<TDataQuery> DataQuery;
    bool IsExecuting = false;
    bool ReadyToExecute = false;
    bool IsFinishing = false;
};

}   // namespace

std::unique_ptr<NActors::IActor> MakeQuerySession() {
    return std::unique_ptr<NActors::IActor>(new TQuerySession());
}

}   // namespace NFq
