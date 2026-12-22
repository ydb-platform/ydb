#include "checksum_impl.h"

#include <ydb/core/base/path.h>
#include <ydb/core/base/request_types.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/scheme/scheme_type_info.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/library/query_actor/query_actor.h>
#include <ydb/library/table_digest/aggregate.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/result/result.h>

#include <util/string/escape.h>
#include <util/string/subst.h>

namespace NKikimr::NReplication::NChecksum {

TEvResult::TEvResult() = default;
TEvResult::~TEvResult() = default;

void TEvResult::ReadChecksumRow(const Ydb::ResultSet* rows, TStringBuf algorithm) {
    auto fail = [&](const TString& message) {
        Status = Ydb::StatusIds::INTERNAL_ERROR;
        Issues.AddIssue(message);
    };
    if (!rows || rows->rows_size() != 1 || rows->columns_size() != 4) {
        return fail("Unexpected checksum result shape");
    }

    try {
        NYdb::TResultSet resultSet(*rows);
        NYdb::TResultSetParser parser(resultSet);
        parser.TryNextRow();
        if (parser.ColumnParser("version").GetUint32() != 1 || algorithm != parser.ColumnParser("algorithm").GetUtf8()) {
            return fail("Unsupported checksum result format");
        }
        const auto count = parser.ColumnParser("count").GetUint64();
        const auto& hash = parser.ColumnParser("hash").GetString();
        if (!NYql::NDigest::IsValidHexDigest(NYql::NDigest::ParseAlgorithm(algorithm), hash)) {
            return fail("Unexpected checksum hash format");
        }
        Checksum.RowCount = count;
        Checksum.Hash = hash;
    } catch (const std::exception& e) {
        fail(e.what());
    }
}

namespace {

class TChecksumQueryActor: public TQueryBase {
public:
    TChecksumQueryActor(TActorId parent, const TSettings& settings, TString sql)
        : TQueryBase(NKikimrServices::REPLICATION_CONTROLLER, {}, settings.Database, !settings.UserToken, false, settings.UserToken)
        , Parent(parent)
        , Sql(std::move(sql))
        , Algorithm(settings.Algorithm)
        , Deadline(settings.Deadline)
    {
        RequestType = TString(NRequestTypes::ChecksumTable);
        MvccVersion = settings.Snapshot;
    }

private:
    void OnRunQuery() override {
        if (Cancelled) {
            return Finish(Ydb::StatusIds::CANCELLED, "Checksum cancelled");
        }
        const auto now = TActivationContext::Now();
        if (now >= Deadline) {
            return Finish(Ydb::StatusIds::TIMEOUT, "Checksum deadline expired");
        }
        RunDataQuery(std::move(Sql), nullptr, TTxControl::BeginAndCommitTx(true), Deadline - now);
    }

    void OnQueryResult() override {
        if (Finished) {
            return;
        }
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        if (Reported) {
            return;
        }
        Reported = true;

        auto result = THolder<TEvResult>(NActors::NewEvent<TEvResult>());
        result->Status = status;
        result->Issues = std::move(issues);
        if (status == Ydb::StatusIds::SUCCESS) {
            result->ReadChecksumRow(ResultSets.size() == 1 ? &NYdb::TProtoAccessor::GetProto(ResultSets.front()) : nullptr, Algorithm);
        }
        Send(Parent, result.Release());
    }

    void StateFunc(TAutoPtr<IEventHandle>& ev) override {
        if (ev->GetTypeRewrite() == TEvents::TEvPoison::EventType) {
            Cancelled = true;
            // If CreateSession is still in flight, OnRunQuery will close it as
            // soon as it arrives instead of leaving an orphan KQP session.
            if (SessionId && !Finished) {
                Finish(Ydb::StatusIds::CANCELLED, "Checksum cancelled", false);
            }
        } else {
            TQueryBase::StateFunc(ev);
        }
    }

    const TActorId Parent;
    TString Sql;
    const TString Algorithm;
    const TInstant Deadline;
    bool Cancelled = false;
    bool Reported = false;
};

// Verify identity and schema before and after the read. Snapshots retain data,
// not a promise that a path still denotes the same table or column layout.
class TVerifiedChecksum: public TActorBootstrapped<TVerifiedChecksum> {
    using TNavigate = NSchemeCache::TSchemeCacheNavigate;

    const TActorId Parent;
    TSettings Settings;
    TActorId Query;
    THolder<TEvResult> Result;

    void Navigate() {
        auto request = MakeHolder<TNavigate>();
        request->DatabaseName = Settings.Database;
        if (Settings.UserToken) {
            request->UserToken = MakeIntrusive<NACLib::TUserToken>(*Settings.UserToken);
        }

        auto& entry = request->ResultSet.emplace_back();
        entry.Path = SplitPath(Settings.Path);
        entry.Operation = TNavigate::OpTable;
        entry.Access = NACLib::DescribeSchema | NACLib::SelectRow;
        entry.SyncVersion = true;
        entry.ShowPrivatePath = Settings.ShowPrivatePath;

        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(request.Release()));
    }

    void Fail(Ydb::StatusIds::StatusCode status, const TString& error) {
        if (Query && Result) {
            return; // Already stopping the scan.
        }
        if (!Result) {
            Result = THolder<TEvResult>(NActors::NewEvent<TEvResult>());
        }
        Result->Status = status;
        Result->Issues.AddIssue(error);
        if (Query && Settings.CreateScan) {
            // Its completed response may already be on the way. Collect it before replying.
            Send(Query, new TEvents::TEvPoison());
            return;
        }
        Send(Parent, Result.Release());
        PassAway();
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        if (ev->Get()->Request->ResultSet.size() != 1) {
            return Fail(Ydb::StatusIds::INTERNAL_ERROR, "Invalid checksum schema response");
        }

        const auto& entry = ev->Get()->Request->ResultSet.front();
        if (entry.Status != TNavigate::EStatus::Ok) {
            return Fail(
                entry.Status == TNavigate::EStatus::AccessDenied
                    ? Ydb::StatusIds::UNAUTHORIZED
                    : Ydb::StatusIds::SCHEME_ERROR,
                "Cannot resolve checksum table");
        }

        if (entry.Kind != TNavigate::KindTable || !Settings.TableId.HasSamePath(entry.TableId)) {
            return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Checksum table was replaced");
        }
        auto schema = GetChecksumSchema(entry);
        if (!schema || (Settings.Schema && *Settings.Schema != *schema)) {
            return Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Checksum table schema changed");
        }

        if (Result) {
            Send(Parent, Result.Release());
            return PassAway();
        }

        Settings.Schema = std::move(schema);
        if (!NYql::NDigest::TryParseAlgorithm(Settings.Algorithm)) {
            return Fail(Ydb::StatusIds::UNSUPPORTED, "Unsupported checksum algorithm");
        }
        auto path = EscapeC(Settings.Path);
        SubstGlobal(path, "`", "\\`");
        TString sql = TStringBuilder() << "CHECKSUM TABLE `" << path << "` WITH (ALGORITHM = \"" << Settings.Algorithm << "\");";
        Query = Register(Settings.CreateScan ? Settings.CreateScan(SelfId(), Settings, std::move(sql))
                                             : new TChecksumQueryActor(SelfId(), Settings, std::move(sql)));
    }

    void Handle(TEvResult::TPtr& ev) {
        Query = {};
        if (Result) {
            Result->ScanStats = std::move(ev->Get()->ScanStats);
        } else {
            Result.Reset(ev->Release().Release());
        }
        if (Result->Status != Ydb::StatusIds::SUCCESS) {
            Send(Parent, Result.Release());
            return PassAway();
        }

        Navigate();
    }

    void PassAway() override {
        if (Query) {
            Send(Query, new TEvents::TEvPoison());
        }
        TActorBootstrapped::PassAway();
    }

public:
    TVerifiedChecksum(const TActorId& parent, TSettings settings)
        : Parent(parent), Settings(std::move(settings))
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        const auto now = TActivationContext::Now();
        if (now >= Settings.Deadline) {
            return Fail(Ydb::StatusIds::TIMEOUT, "Checksum deadline expired");
        }

        Schedule(Settings.Deadline - now, NActors::NewEvent<TEvents::TEvWakeup>());
        Navigate();
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvResult, Handle);
            case TEvents::TEvPoison::EventType:
                return Fail(Ydb::StatusIds::CANCELLED, "Checksum cancelled");
            cFunc(TEvents::TEvWakeup::EventType, Timeout);
        }
    }

    void Timeout() {
        Fail(Ydb::StatusIds::TIMEOUT, "Checksum deadline expired");
    }
};

class TProposalActor: public TActorBootstrapped<TProposalActor> {
    const TActorId Parent;
    const TString Database;
    const TInstant Deadline;
    const TMaybe<TString> UserToken;
    NKikimrTxUserProxy::TTransaction Proposal;

    void Handle(TEvTxUserProxy::TEvProposeTransactionStatus::TPtr& ev) {
        using EStatus = TEvTxUserProxy::TEvProposeTransactionStatus::EStatus;
        const auto& record = ev->Get()->Record;
        const auto status = static_cast<EStatus>(record.GetStatus());

        if (status == EStatus::ExecComplete) {
            auto result = THolder<TEvSnapshot>(NActors::NewEvent<TEvSnapshot>());
            result->Status = record.GetStatusCode() == NKikimrIssues::TStatusIds::SUCCESS
                ? Ydb::StatusIds::SUCCESS
                : Ydb::StatusIds::PRECONDITION_FAILED;
            result->Snapshot = TRowVersion(record.GetStep(), record.GetTxId());

            Send(Parent, result.Release());
            PassAway();
        } else if (status != EStatus::ExecInProgress && status != EStatus::ProxyAccepted &&
                   status != EStatus::ProxyResolved && status != EStatus::ProxyPrepared &&
                   status != EStatus::CoordinatorPlanned) {
            auto result = THolder<TEvSnapshot>(NActors::NewEvent<TEvSnapshot>());
            if (record.GetStatusCode() == NKikimrIssues::TStatusIds::TIMEOUT) {
                result->Status = Ydb::StatusIds::TIMEOUT;
            } else {
                switch (status) {
                    case EStatus::WrongRequest:
                        result->Status = Ydb::StatusIds::PRECONDITION_FAILED;
                        break;
                    case EStatus::AccessDenied:
                        result->Status = Ydb::StatusIds::UNAUTHORIZED;
                        break;
                    case EStatus::ResolveError:
                        result->Status = Ydb::StatusIds::SCHEME_ERROR;
                        break;
                    case EStatus::ProxyShardOverloaded:
                        result->Status = Ydb::StatusIds::OVERLOADED;
                        break;
                    case EStatus::ProxyShardNotAvailable:
                    case EStatus::ProxyShardUnknown:
                    case EStatus::ProxyShardTryLater:
                        result->Status = Ydb::StatusIds::UNAVAILABLE;
                        break;
                    case EStatus::ExecAborted:
                        result->Status = Ydb::StatusIds::ABORTED;
                        break;
                    case EStatus::ExecCancelled:
                        result->Status = Ydb::StatusIds::CANCELLED;
                        break;
                    default:
                        result->Status = Ydb::StatusIds::GENERIC_ERROR;
                        break;
                }
            }

            Send(Parent, result.Release());
            PassAway();
        }
    }

    void Timeout() {
        auto result = THolder<TEvSnapshot>(NActors::NewEvent<TEvSnapshot>());
        result->Status = Ydb::StatusIds::TIMEOUT;
        Send(Parent, result.Release());
        PassAway();
    }

public:
    TProposalActor(const TActorId& parent, TString database, TInstant deadline, TMaybe<TString> token, NKikimrTxUserProxy::TTransaction proposal)
        : Parent(parent)
        , Database(std::move(database))
        , Deadline(deadline)
        , UserToken(std::move(token))
        , Proposal(std::move(proposal))
    {
    }

    void Bootstrap() {
        const auto now = TActivationContext::Now();
        if (now >= Deadline) {
            return Timeout();
        }

        auto timeout = Deadline - now;
        auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
        request->Record.SetDatabaseName(Database);

        if (Proposal.HasCreateVolatileSnapshot()) {
            auto* snapshot = Proposal.MutableCreateVolatileSnapshot();
            if (snapshot->HasChecksumCheckpoint()) {
                // A submitted checkpoint may commit before its reply arrives. Wait for its version
                // through the retention deadline so publication can enqueue a terminal result.
                timeout = TInstant::MicroSeconds(snapshot->GetChecksumCheckpoint().GetDeadlineUs()) - now;
            }
            snapshot->SetTimeoutMs(timeout.MilliSeconds());
        }

        request->Record.SetExecTimeoutPeriod(timeout.MilliSeconds());
        *request->Record.MutableTransaction() = std::move(Proposal);
        if (UserToken) {
            request->Record.SetUserToken(*UserToken);
        }

        Send(MakeTxProxyID(), request.Release());
        Schedule(timeout, NActors::NewEvent<TEvents::TEvWakeup>());
        Become(&TThis::StateWork);
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxUserProxy::TEvProposeTransactionStatus, Handle);
            cFunc(TEvents::TEvWakeup::EventType, Timeout);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }
};

} // anonymous namespace

TMaybe<TChecksumSchema> GetChecksumSchema(const NSchemeCache::TSchemeCacheNavigate::TEntry& entry) {
    TChecksumSchema columns;
    for (const auto& [tag, column] : entry.Columns) {
        if (column.IsBuildInProgress || column.SetNotNullInProgress) {
            return Nothing();
        }
        columns.emplace(tag, TChecksumColumn{ column.Name, NScheme::TypeName(column.PType, column.PTypeMod), column.IsNotNullColumn });
    }
    return columns;
}

IActor* CreateChecksum(const TActorId& parent, TSettings settings) {
    return new TVerifiedChecksum(parent, std::move(settings));
}

IActor* ProposeChecksum(const TActorId& parent, const TSettings& settings, TInstant deadline, NKikimrTxUserProxy::TTransaction proposal) {
    return new TProposalActor(parent, settings.Database, deadline, settings.UserToken, std::move(proposal));
}

IActor* CreateSnapshot(const TActorId& parent, TString database, TString path, TInstant deadline) {
    NKikimrTxUserProxy::TTransaction proposal;
    proposal.MutableCreateVolatileSnapshot()->AddTables()->SetTablePath(std::move(path));
    return new TProposalActor(parent, std::move(database), deadline, {}, std::move(proposal));
}

void DiscardSnapshot(const TActorContext& ctx, const TString& database, const TString& path, TRowVersion version) {
    auto request = MakeHolder<TEvTxUserProxy::TEvProposeTransaction>();
    request->Record.SetDatabaseName(database);

    auto* snapshot = request->Record.MutableTransaction()->MutableDiscardVolatileSnapshot();
    snapshot->AddTables()->SetTablePath(path);
    snapshot->SetSnapshotStep(version.Step);
    snapshot->SetSnapshotTxId(version.TxId);

    // Acknowledgment is unnecessary: the snapshot also has a bounded lifetime.
    ctx.Send(IEventHandle::Create(MakeTxProxyID(), TActorId(), request.Release()));
}

} // namespace NKikimr::NReplication::NChecksum
