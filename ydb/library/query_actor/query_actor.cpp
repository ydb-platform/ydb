#include "query_actor.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/grpc_services/service_table.h>
#include <ydb/core/kqp/common/simple/mvcc_version.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/log.h>

#include <google/protobuf/util/time_util.h>
#include <library/cpp/protobuf/interop/cast.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT LogComponent

namespace NKikimr {

using namespace NGRpcService;
using namespace NRpcService;
using namespace NYql;
using namespace Ydb;

namespace {

template <class TProto>
TIssues IssuesFromProtoMessage(const TProto& message) {
    TIssues issues;
    IssuesFromMessage(message.issues(), issues);
    return issues;
}

NYql::TIssues AddRootIssue(const TString& message, const NYql::TIssues& issues) {
    NYql::TIssue rootIssue(message);
    for (const auto& issue : issues) {
        rootIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(issue));
    }
    return { rootIssue };
}

}   // anonymous namespace

//// TTxControl

TQueryBase::TTxControl TQueryBase::TTxControl::CommitTx() {
    return TTxControl().Commit(true);
}

TQueryBase::TTxControl TQueryBase::TTxControl::BeginTx(bool snapshotRead) {
    return TTxControl().Begin(true).SnapshotRead(snapshotRead);
}

TQueryBase::TTxControl TQueryBase::TTxControl::BeginAndCommitTx(bool snapshotRead) {
    return BeginTx(snapshotRead).Commit(true);
}

TQueryBase::TTxControl TQueryBase::TTxControl::ContinueTx() {
    return TTxControl().Continue(true);
}

TQueryBase::TTxControl TQueryBase::TTxControl::ContinueAndCommitTx() {
    return ContinueTx().Commit(true);
}

//// Private events

TQueryBase::TEvQueryBasePrivate::TEvDataQueryResult::TEvDataQueryResult(Table::ExecuteDataQueryResponse&& response)
    : Status(response.operation().status())
    , Issues(IssuesFromProtoMessage(response.operation()))
{
    response.operation().result().UnpackTo(&Result);
}

TQueryBase::TEvQueryBasePrivate::TEvStreamQueryResultPart::TEvStreamQueryResultPart(Table::ExecuteScanQueryPartialResponse&& response)
    : Status(response.status())
    , Issues(IssuesFromProtoMessage(response))
    , ResultSet(std::move(*response.mutable_result()->mutable_result_set()))
{
}

TQueryBase::TEvQueryBasePrivate::TEvCreateSessionResult::TEvCreateSessionResult(Table::CreateSessionResponse&& response)
    : Status(response.operation().status())
    , Issues(IssuesFromProtoMessage(response.operation()))
{
    Table::CreateSessionResult result;
    response.operation().result().UnpackTo(&result);
    SessionId = std::move(*result.mutable_session_id());
}

TQueryBase::TEvQueryBasePrivate::TEvDeleteSessionResponse::TEvDeleteSessionResponse(Table::DeleteSessionResponse&& response)
    : Status(response.operation().status())
    , Issues(IssuesFromProtoMessage(response.operation()))
{
}

TQueryBase::TEvQueryBasePrivate::TEvRollbackTransactionResponse::TEvRollbackTransactionResponse(Table::RollbackTransactionResponse&& response)
    : Status(response.operation().status())
    , Issues(IssuesFromProtoMessage(response.operation()))
{
}

TQueryBase::TEvQueryBasePrivate::TEvCommitTransactionResponse::TEvCommitTransactionResponse(Table::CommitTransactionResponse&& response)
    : Status(response.operation().status())
    , Issues(IssuesFromProtoMessage(response.operation()))
{
}

//// TQueryBase

TQueryBase::TQueryBase(
    ui64 logComponent, TString sessionId, TString database, bool isSystemUser, bool isStreamingMode, TMaybe<TString> userToken)
    : LogComponent(logComponent)
    , Database(std::move(database))
    , SessionId(std::move(sessionId))
    , IsSystemUser(isSystemUser)
    , IsStreamingMode(isStreamingMode)
    , UserToken(std::move(userToken))
{
}

void TQueryBase::Registered(NActors::TActorSystem* sys, const NActors::TActorId& owner) {
    TBase::Registered(sys, owner);
    Owner = owner;
}

STRICT_STFUNC(TQueryBase::StateFunc,
    hFunc(TEvQueryBasePrivate::TEvDataQueryResult, Handle);
    hFunc(TEvQueryBasePrivate::TEvStreamQueryResultPart, Handle);
    hFunc(TEvQueryBasePrivate::TEvCreateSessionResult, Handle);
    hFunc(TEvQueryBasePrivate::TEvDeleteSessionResponse, Handle);
    hFunc(TEvQueryBasePrivate::TEvRollbackTransactionResponse, Handle);
    hFunc(TEvQueryBasePrivate::TEvCommitTransactionResponse, Handle);
);

void TQueryBase::Bootstrap() {
    Become(&TQueryBase::StateFunc);

    if (!Database) {
        Database = GetDefaultDatabase();
    }

    if (SessionId) {
        YDB_LOG_DEBUG("Bootstrap. Run query",
            {"logPrefix", LogPrefix()},
            {"database", Database},
            {"sessionId", SessionId},
            {"isSystemUser", IsSystemUser});
        RunQuery();
    } else {
        YDB_LOG_DEBUG("Bootstrap. Run create session",
            {"logPrefix", LogPrefix()},
            {"database", Database},
            {"isSystemUser", IsSystemUser});
        RunCreateSession();
    }
}

TString TQueryBase::GetDefaultDatabase() {
    return CanonizePath(AppData()->TenantName);
}

//// TQueryBase session operations

void TQueryBase::RunCreateSession() const {
    using TCreateSessionRequest = TGrpcRequestOperationCall<Table::CreateSessionRequest, Table::CreateSessionResponse>;

    Table::CreateSessionRequest request;
    Subscribe<Table::CreateSessionResponse, TEvQueryBasePrivate::TEvCreateSessionResult>(
        DoLocalRpc<TCreateSessionRequest>(std::move(request), Database, UserToken, TActivationContext::ActorSystem(), true));
}

void TQueryBase::Handle(TEvQueryBasePrivate::TEvCreateSessionResult::TPtr& ev) {
    if (ev->Get()->Status == StatusIds::SUCCESS) {
        SessionId = ev->Get()->SessionId;
        YDB_LOG_TRACE("Successfully created session. Run query",
            {"logPrefix", LogPrefix()},
            {"session", SessionId});

        DeleteSession = true;
        RunQuery();
        Y_ABORT_UNLESS(Finished || RunningQuery || IsStreamingMode);
    } else {
        YDB_LOG_WARN("Failed to create session",
            {"logPrefix", LogPrefix()},
            {"sessionId", ev->Get()->SessionId},
            {"status", ev->Get()->Status},
            {"issues", ev->Get()->Issues.ToOneLineString()});
        Finish(ev->Get()->Status, AddRootIssue("Failed to create new session", ev->Get()->Issues));
    }
}

void TQueryBase::RunDeleteSession() const {
    using TDeleteSessionRequest = TGrpcRequestOperationCall<Table::DeleteSessionRequest, Table::DeleteSessionResponse>;

    Y_ABORT_UNLESS(SessionId);
    YDB_LOG_TRACE("Delete session",
        {"logPrefix", LogPrefix()},
        {"session", SessionId});

    Table::DeleteSessionRequest request;
    request.set_session_id(SessionId);
    Subscribe<Table::DeleteSessionResponse, TEvQueryBasePrivate::TEvDeleteSessionResponse>(
        DoLocalRpc<TDeleteSessionRequest>(std::move(request), Database, UserToken, TActivationContext::ActorSystem(), true));
}

void TQueryBase::Handle(TEvQueryBasePrivate::TEvDeleteSessionResponse::TPtr& ev) {
    if (ev->Get()->Status != StatusIds::SUCCESS) {
        YDB_LOG_WARN("Failed to delete session",
            {"logPrefix", LogPrefix()},
            {"status", ev->Get()->Status},
            {"issues", ev->Get()->Issues.ToOneLineString()});
    }
    PassAway();
}

//// TQueryBase data query operations

void TQueryBase::RunQuery() {
    try {
        OnRunQuery();
    } catch (const std::exception& ex) {
        Finish(StatusIds::INTERNAL_ERROR, AddRootIssue("Failed to run query", NYql::TIssues{ NYql::TIssue{ ex.what() } }));
    }
}

void TQueryBase::RunDataQuery(TString sql, NYdb::TParamsBuilder* params, TTxControl txControl, TDuration operationTimeout) {
    using TExecuteDataQueryRequest = TGrpcRequestOperationCall<Table::ExecuteDataQueryRequest, Table::ExecuteDataQueryResponse>;

    Y_ABORT_UNLESS(!RunningQuery);
    RequestStartTime = TInstant::Now();
    RunningQuery = true;
    YDB_LOG_DEBUG("RunDataQuery",
        {"logPrefix", LogPrefix()},
        {"sessionId", SessionId},
        {"txId", TxId},
        {"text", sql});

    Table::ExecuteDataQueryRequest request;
    request.set_session_id(SessionId);
    *request.mutable_query()->mutable_yql_text() = std::move(sql);
    request.mutable_query_cache_policy()->set_keep_in_cache(true);
    if (CollectDataQueryStats) {
        request.set_collect_stats(Table::QueryStatsCollection::STATS_COLLECTION_BASIC);
    }

    if (operationTimeout) {
        const auto maxTimeout = TDuration::Seconds(google::protobuf::util::TimeUtil::kDurationMaxSeconds);
        *request.mutable_operation_params()->mutable_operation_timeout() = NProtoInterop::CastToProto(std::min(operationTimeout, maxTimeout));
    }

    if (params) {
        *request.mutable_parameters() = NYdb::TProtoAccessor::GetProtoMap(params->Build());
    }

    auto txControlProto = request.mutable_tx_control();
    if (txControl.Begin_) {
        auto& beginTx = *txControlProto->mutable_begin_tx();
        if (txControl.SnapshotRead_) {
            beginTx.mutable_snapshot_read_only();
        } else {
            beginTx.mutable_serializable_read_write();
        }
    } else if (txControl.Continue_) {
        Y_ABORT_UNLESS(TxId);
        txControlProto->set_tx_id(TxId);
    }
    if (txControl.Commit_) {
        CommitRequested = true;
        txControlProto->set_commit_tx(true);
    }

    TMaybe<TString> token = UserToken;
    if (IsSystemUser) {
        token = NACLib::TSystemUsers::Metadata().SerializeAsString();
    }

    TMap<TString, TString> peerMeta;
    if (MvccVersion) {
        peerMeta.emplace(NKqp::YDB_MVCC_VERSION_HEADER, NKqp::FormatMvccVersion(*MvccVersion));
    }
    Subscribe<Table::ExecuteDataQueryResponse, TEvQueryBasePrivate::TEvDataQueryResult>(DoLocalRpc<TExecuteDataQueryRequest>(
        std::move(request), Database, token, RequestType, TActivationContext::ActorSystem(), peerMeta, true));
}

void TQueryBase::Handle(TEvQueryBasePrivate::TEvDataQueryResult::TPtr& ev) {
    Y_ABORT_UNLESS(RunningQuery);
    NumberRequests++;
    AmountRequestsTime += TInstant::Now() - RequestStartTime;
    RunningQuery = false;
    DataQueryStats.reset(ev->Get()->Result.release_query_stats());
    TxId = ev->Get()->Result.tx_meta().id();
    YDB_LOG_DEBUG("Data query finished",
        {"logPrefix", LogPrefix()},
        {"dataQuery", NumberRequests},
        {"status", ev->Get()->Status},
        {"issues", ev->Get()->Issues.ToOneLineString()},
        {"sessionId", SessionId},
        {"txId", TxId});

    if (ev->Get()->Status == StatusIds::SUCCESS) {
        ResultSets.clear();
        ResultSets.reserve(ev->Get()->Result.result_sets_size());
        for (auto& resultSet : *ev->Get()->Result.mutable_result_sets()) {
            ResultSets.emplace_back(std::move(resultSet));
        }
        try {
            (this->*QueryResultHandler)();
        } catch (const std::exception& ex) {
            Finish(StatusIds::INTERNAL_ERROR, AddRootIssue("Failed to process query result", NYql::TIssues{ NYql::TIssue{ ex.what() } }));
        }
        Y_ABORT_UNLESS(Finished || RunningQuery || RunningCommit || IsStreamingMode);
    } else {
        Finish(ev->Get()->Status, std::move(ev->Get()->Issues));
    }
}

void TQueryBase::CallOnQueryResult() {
    OnQueryResult();
}

//// TQueryBase stream query operations

void TQueryBase::RunStreamQuery(TString sql, NYdb::TParamsBuilder* params, ui64 channelBufferSize) {
    using TExecuteStreamQueryRequest = TGrpcRequestNoOperationCall<Table::ExecuteScanQueryRequest, Table::ExecuteScanQueryPartialResponse>;

    Y_ABORT_UNLESS(!RunningQuery);
    if (MvccVersion) {
        Finish(StatusIds::BAD_REQUEST, "RunStreamQuery does not support an explicit MVCC snapshot version");
        return;
    }
    YDB_LOG_DEBUG("RunStreamQuery",
        {"logPrefix", LogPrefix()},
        {"text", sql});

    Table::ExecuteScanQueryRequest request;
    request.set_mode(Table::ExecuteScanQueryRequest::MODE_EXEC);
    *request.mutable_query()->mutable_yql_text() = std::move(sql);

    if (params) {
        *request.mutable_parameters() = NYdb::TProtoAccessor::GetProtoMap(params->Build());
    }

    TMaybe<TString> token = UserToken;
    if (IsSystemUser) {
        token = NACLib::TSystemUsers::Metadata().SerializeAsString();
    }

    StreamQueryProcessor = DoLocalRpcStreamSameMailbox<TExecuteStreamQueryRequest>(
        std::move(request), Database, token, RequestType, ActorContext(), true, channelBufferSize);
    ReadNextStreamPart();
}

void TQueryBase::ReadNextStreamPart() {
    Y_ABORT_UNLESS(!RunningQuery);
    Y_ABORT_UNLESS(StreamQueryProcessor && StreamQueryProcessor->HasData());
    RequestStartTime = TInstant::Now();
    RunningQuery = true;
    YDB_LOG_DEBUG("Start read next stream part",
        {"logPrefix", LogPrefix()});

    StreamQueryProcessor->Read(GetOperationCallback<Table::ExecuteScanQueryPartialResponse, TEvQueryBasePrivate::TEvStreamQueryResultPart>());
}

void TQueryBase::Handle(TEvQueryBasePrivate::TEvStreamQueryResultPart::TPtr& ev) {
    if (Finished) {
        // Next TEvStreamQueryResultPart can be already in the mailbox (added by
        // the StreamQueryProcessor callback) after we called Finish() to cancel the query.
        // In this case we are not interested in processing it anymore.
        return;
    }

    Y_ABORT_UNLESS(RunningQuery);
    Y_ABORT_UNLESS(StreamQueryProcessor);
    NumberRequests++;
    AmountRequestsTime += TInstant::Now() - RequestStartTime;
    RunningQuery = false;
    auto resultSet = std::move(ev->Get()->ResultSet);
    YDB_LOG_DEBUG("Streaming query result part fetched",
        {"logPrefix", LogPrefix()},
        {"hasData", (StreamQueryProcessor ? ToString(StreamQueryProcessor->HasData()) : "<null>")},
        {"streamQueryResultPart", NumberRequests},
        {"rowsCount", resultSet.rows_size()},
        {"previouslyFetchedRows", NumberOfFetchedRows},
        {"status", ev->Get()->Status},
        {"issues", ev->Get()->Issues.ToOneLineString()});

    if (ev->Get()->Status != StatusIds::SUCCESS) {
        Finish(ev->Get()->Status, std::move(ev->Get()->Issues));
        return;
    }

    if (ForwardStreamIssuesOnSuccess && !ev->Get()->Issues.Empty()) {
        AccumulatedStreamIssues.AddIssues(ev->Get()->Issues);
    }

    if (resultSet.rows_size()) {
        NumberOfFetchedRows += resultSet.rows_size();

        try {
            (this->*StreamResultHandler)(std::move(resultSet));
        } catch (const std::exception& ex) {
            Finish(StatusIds::INTERNAL_ERROR,
                AddRootIssue("Failed to process stream query result part", NYql::TIssues{ NYql::TIssue{ ex.what() } }));
            return;
        }
    }

    if (StreamQueryProcessor) {
        if (StreamQueryProcessor->HasData()) {
            YDB_LOG_DEBUG("Read next stream part",
                {"logPrefix", LogPrefix()});
            ReadNextStreamPart();
        } else {
            YDB_LOG_DEBUG("Stream query finished",
                {"logPrefix", LogPrefix()});
            FinishStreamRequest();
        }
    }
}

void TQueryBase::CallOnStreamResult(NYdb::TResultSet&& resultSet) {
    OnStreamResult(std::move(resultSet));
}

void TQueryBase::CancelStreamQuery() {
    YDB_LOG_DEBUG("Cancel stream request",
        {"logPrefix", LogPrefix()});
    Y_ABORT_UNLESS(StreamQueryProcessor);

    if (!StreamQueryProcessor->IsFinished()) {
        StreamQueryProcessor->Cancel();
    }
    FinishStreamRequest();
}

void TQueryBase::FinishStreamRequest() {
    Y_ABORT_UNLESS(StreamQueryProcessor && StreamQueryProcessor->IsFinished());

    StreamQueryProcessor = nullptr;
    try {
        (this->*QueryResultHandler)();
    } catch (const std::exception& ex) {
        Finish(StatusIds::INTERNAL_ERROR, AddRootIssue("Failed to process stream query result", NYql::TIssues{ NYql::TIssue{ ex.what() } }));
    }
    Y_ABORT_UNLESS(Finished || RunningQuery || RunningCommit);
}

//// TQueryBase finish operations

void TQueryBase::Finish() {
    if (ForwardStreamIssuesOnSuccess) {
        Finish(StatusIds::SUCCESS, std::move(AccumulatedStreamIssues));
    } else {
        Finish(StatusIds::SUCCESS, TIssues());
    }
}

void TQueryBase::Finish(StatusIds::StatusCode status, const TString& message, bool rollbackOnError) {
    Finish(status, { TIssue(message) }, rollbackOnError);
}

void TQueryBase::Finish(StatusIds::StatusCode status, TIssues&& issues, bool rollbackOnError) {
    if (status == StatusIds::SUCCESS) {
        if (FinishOk) {
            FinishOk->Inc();
        }
        YDB_LOG_DEBUG("Finish with SUCCESS",
            {"logPrefix", LogPrefix()},
            {"sessionId", SessionId},
            {"txId", TxId});
    } else {
        if (FinishError) {
            FinishError->Inc();
        }
        YDB_LOG_WARN("Finish with error",
            {"logPrefix", LogPrefix()},
            {"status", status},
            {"issues", issues.ToOneLineString()},
            {"sessionId", SessionId},
            {"txId", TxId});
    }

    Finished = true;
    OnFinish(status, std::move(issues));

    if (StreamQueryProcessor) {
        if (!StreamQueryProcessor->IsFinished()) {
            StreamQueryProcessor->Cancel();
        }
        StreamQueryProcessor = nullptr;
    }

    if (rollbackOnError && !CommitRequested && TxId && status != StatusIds::SUCCESS) {
        RollbackTransaction();
    } else if (DeleteSession) {
        RunDeleteSession();
    } else {
        PassAway();
    }
}

//// TQueryBase transactions operations

void TQueryBase::CommitTransaction() {
    using TCommitTransactionRequest = TGrpcRequestOperationCall<Table::CommitTransactionRequest, Table::CommitTransactionResponse>;

    Y_ABORT_UNLESS(SessionId);
    Y_ABORT_UNLESS(TxId);
    RunningCommit = true;
    YDB_LOG_DEBUG("Commit transaction",
        {"logPrefix", LogPrefix()},
        {"transaction", TxId},
        {"inSession", SessionId});

    Table::CommitTransactionRequest request;
    request.set_session_id(SessionId);
    request.set_tx_id(TxId);
    Subscribe<Table::CommitTransactionResponse, TEvQueryBasePrivate::TEvCommitTransactionResponse>(
        DoLocalRpc<TCommitTransactionRequest>(std::move(request), Database, UserToken, TActivationContext::ActorSystem(), true));
}

void TQueryBase::Handle(TEvQueryBasePrivate::TEvCommitTransactionResponse::TPtr& ev) {
    YDB_LOG_DEBUG("Transaction committed",
        {"logPrefix", LogPrefix()},
        {"status", ev->Get()->Status},
        {"issues", ev->Get()->Issues.ToOneLineString()});

    OnFinish(ev->Get()->Status, std::move(ev->Get()->Issues));

    // Continue finish
    if (DeleteSession) {
        RunDeleteSession();
    } else {
        PassAway();
    }
}

void TQueryBase::RollbackTransaction() const {
    using TRollbackTransactionRequest = TGrpcRequestOperationCall<Table::RollbackTransactionRequest, Table::RollbackTransactionResponse>;

    Y_ABORT_UNLESS(SessionId);
    Y_ABORT_UNLESS(TxId);
    YDB_LOG_DEBUG("Rollback transaction",
        {"logPrefix", LogPrefix()},
        {"transaction", TxId},
        {"inSession", SessionId});

    Table::RollbackTransactionRequest request;
    request.set_session_id(SessionId);
    request.set_tx_id(TxId);
    Subscribe<Table::RollbackTransactionResponse, TEvQueryBasePrivate::TEvRollbackTransactionResponse>(
        DoLocalRpc<TRollbackTransactionRequest>(std::move(request), Database, UserToken, TActivationContext::ActorSystem(), true));
}

void TQueryBase::Handle(TEvQueryBasePrivate::TEvRollbackTransactionResponse::TPtr& ev) {
    YDB_LOG_DEBUG("Transaction rolled back",
        {"logPrefix", LogPrefix()},
        {"status", ev->Get()->Status},
        {"issues", ev->Get()->Issues.ToOneLineString()});

    // Continue finish
    if (DeleteSession) {
        RunDeleteSession();
    } else {
        PassAway();
    }
}

//// TQueryBase log methods

void TQueryBase::SetOperationInfo(const TString& operationName, const TString& traceId, NMonitoring::TDynamicCounterPtr counters) {
    OperationName = operationName;
    TraceId = traceId;

    if (counters) {
        auto subgroup = counters->GetSubgroup("operation", OperationName);
        FinishOk = subgroup->GetCounter("FinishOk", true);
        FinishError = subgroup->GetCounter("FinishError", true);
    }
}

TString TQueryBase::LogPrefix() const {
    TStringBuilder result = TStringBuilder() << "[TQueryBase] ";
    if (Y_LIKELY(OperationName)) {
        result << "[" << OperationName << "] ";
    }
    result << "OwnerId: " << Owner << ", ActorId: " << SelfId() << ", ";
    if (Y_LIKELY(TraceId)) {
        result << "TraceId: " << TraceId << ", ";
    }
    if (StateDescription) {
        result << "State: " << StateDescription << ", ";
    }
    return result;
}

TQueryBase::TLogInfo TQueryBase::GetLogInfo() const {
    return { .LogComponent = LogComponent, .OperationName = OperationName, .TraceId = TraceId };
}

void TQueryBase::ClearTimeInfo() {
    AmountRequestsTime = TDuration::Zero();
    NumberRequests = 0;
    NumberOfFetchedRows = 0;
}

TDuration TQueryBase::GetAverageTime() const {
    Y_ABORT_UNLESS(NumberRequests);
    return AmountRequestsTime / NumberRequests;
}

//// TQueryRetryActorBase

void TQueryRetryActorBase::UpdateLogInfo(const TQueryBase::TLogInfo& logInfo, const TActorId& ownerId, const TActorId& selfId) {
    LogComponent = logInfo.LogComponent;
    OperationName = logInfo.OperationName;
    TraceId = logInfo.TraceId;
    OwnerId = ownerId;
    SelfId = selfId;
}

TString TQueryRetryActorBase::LogPrefix() const {
    TStringBuilder result = TStringBuilder() << "[TQueryRetryActor] ";
    if (Y_LIKELY(OperationName)) {
        result << "[" << OperationName << "] ";
    }
    result << "OwnerId: " << OwnerId << ", ActorId: " << SelfId << ", ";
    if (Y_LIKELY(TraceId)) {
        result << "TraceId: " << TraceId << ", ";
    }
    return result;
}

ERetryErrorClass TQueryRetryActorBase::Retryable(Ydb::StatusIds::StatusCode status) {
    if (status == Ydb::StatusIds::SUCCESS) {
        return ERetryErrorClass::NoRetry;
    }

    if (status == Ydb::StatusIds::INTERNAL_ERROR || status == Ydb::StatusIds::UNAVAILABLE || status == Ydb::StatusIds::BAD_SESSION ||
        status == Ydb::StatusIds::SESSION_EXPIRED || status == Ydb::StatusIds::SESSION_BUSY || status == Ydb::StatusIds::ABORTED) {
        return ERetryErrorClass::ShortRetry;
    }

    if (status == Ydb::StatusIds::OVERLOADED || status == Ydb::StatusIds::UNDETERMINED) {
        return ERetryErrorClass::LongRetry;
    }

    return ERetryErrorClass::NoRetry;
}

}   // namespace NKikimr
