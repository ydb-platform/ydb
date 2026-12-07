#include "impl/client_session.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/query/client.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry_async.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry_settings.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/retry/retry_sync.h>
#include <ydb/public/sdk/cpp/src/client/impl/session/session_client.h>
#include <ydb/public/sdk/cpp/src/client/impl/session/session_pool.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>
#include <ydb/public/sdk/cpp/src/client/common_client/impl/client.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/observation.h>
#include <ydb/public/sdk/cpp/src/client/query/impl/exec_query.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/retry/retry.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/trace/trace.h>

#include <ydb/public/api/grpc/ydb_query_v1.grpc.pb.h>

#include <library/cpp/threading/future/core/coroutine_traits.h>

namespace NYdb::inline Dev::NQuery {

using TQueryObservation = NObservability::TRequestObservation;

NYdb::NRetry::TRetryOperationSettings GetRetrySettings(TDuration timeout, bool isIdempotent) {
    return NYdb::NRetry::TRetryOperationSettings()
        .Idempotent(isIdempotent)
        .GetSessionClientTimeout(timeout)
        .MaxTimeout(timeout);
}

static void SetTxSettings(const TTxSettings& txSettings, Ydb::Query::TransactionSettings* proto)
{
    switch (txSettings.GetMode()) {
        case TTxSettings::TS_SERIALIZABLE_RW:
            proto->mutable_serializable_read_write();
            break;
        case TTxSettings::TS_ONLINE_RO:
            proto->mutable_online_read_only()->set_allow_inconsistent_reads(
                txSettings.OnlineSettings_.AllowInconsistentReads_);
            break;
        case TTxSettings::TS_STALE_RO:
            proto->mutable_stale_read_only();
            break;
        case TTxSettings::TS_SNAPSHOT_RO:
            proto->mutable_snapshot_read_only();
            break;
        case TTxSettings::TS_SNAPSHOT_RW:
            proto->mutable_snapshot_read_write();
            break;
        case TTxSettings::TS_READ_COMMITTED_RW:
            proto->mutable_read_committed_read_write();
            break;
        case TTxSettings::TS_STRICT_SERIALIZABLE_RW:
            proto->mutable_strict_serializable_read_write();
            break;
        default:
            throw TContractViolation("Unexpected transaction mode.");
    }
}

class TQueryClient::TImpl: public TClientImplCommon<TQueryClient::TImpl>, public ISessionClient {
    friend class ::NYdb::NQuery::TSession;
public:
    TImpl(std::shared_ptr<TGRpcConnectionsImpl>&& connections, const TClientSettings& settings)
        : TClientImplCommon(std::move(connections), settings)
        , Settings_(settings)
        , SessionPool_(
            Settings_.SessionPoolSettings_.MaxActiveSessions_,
            Settings_.SessionPoolSettings_.MinPoolSize_
        )
    {
        if (DbDriverState_->DiscoveryMode != EDiscoveryMode::Off) {
            SessionPool_.BindSessionOwners(DbDriverState_->EndpointPool.GetElector());
        }
        SetStatCollector(DbDriverState_->StatCollector.GetClientStatCollector("Query"));
        SessionPool_.SetStatCollector(
            DbDriverState_->StatCollector.GetSessionPoolStatCollector(
                "Query",
                Settings_.PoolName_
            )
        );

        if (auto traceProvider = Connections_->GetTraceProvider()) {
            Tracer_ = traceProvider->GetTracer("ydb-cpp-sdk-query");
        }
    }

    ~TImpl() {
        auto sessions = SessionPool_.GetCurrentPoolSize();
        while (sessions-- > 0) {
            SessionPool_.RecordSessionClosed(NSessionPool::NSessionCloseCommands::PoolGracefulShutdown.Reason);
        }
    }

    void SetStatCollector(const NSdkStats::TStatCollector::TClientStatCollector& collector) {
        QuerySizeHistogram_.Set(collector.QuerySize);
        ParamsSizeHistogram_.Set(collector.ParamsSize);
        RetryOperationStatCollector_ = collector.RetryOperationStatCollector;
        OperationStatCollector_ = collector.OperationStatCollector;
    }

    TAsyncExecuteQueryIterator StreamExecuteQuery(const std::string& query, const TTxControl& txControl,
        const std::optional<TParams>& params, const TExecuteQuerySettings& settings, const std::optional<TSession>& session = {})
    {
        CollectQuerySize(query);
        CollectParamsSize(params ? &params->GetProtoMap() : nullptr);
        return TExecQueryImpl::StreamExecuteQuery(
            Connections_, DbDriverState_, query, txControl, params, settings, session);
    }

    TAsyncExecuteQueryResult ExecuteQuery(const std::string& query, const TTxControl& txControl,
        const std::optional<TParams>& params, const TExecuteQuerySettings& settings,
        const std::optional<TSession>& session = {})
    {
        CollectQuerySize(query);
        CollectParamsSize(params ? &params->GetProtoMap() : nullptr);

        auto obs = MakeObservation("ExecuteQuery");
        std::string sessionEndpoint = session.has_value() ? session->SessionImpl_->GetEndpoint() : std::string{};

        return TExecQueryImpl::ExecuteQuery(
            Connections_, DbDriverState_, query, txControl, params, settings, session)
            .Apply([obs, sessionEndpoint = std::move(sessionEndpoint)](TAsyncExecuteQueryResult future) {
                try {
                    auto result = future.GetValue();
                    const auto& resultEndpoint = result.GetEndpoint();
                    obs->End(result.GetStatus(), !resultEndpoint.empty() ? resultEndpoint : sessionEndpoint);
                    return result;
                } catch (...) {
                    obs->EndWithClientInternalError();
                    throw;
                }
            });
    }

    NThreading::TFuture<TScriptExecutionOperation> ExecuteScript(const std::string& script, const std::optional<TParams>& params, const TExecuteScriptSettings& settings) {
        auto rpcSettings = TRpcRequestSettings::Make(settings);

        auto request = MakeOperationRequest<Ydb::Query::ExecuteScriptRequest>(settings);
        request.set_exec_mode(::Ydb::Query::ExecMode(settings.ExecMode_));
        request.set_stats_mode(::Ydb::Query::StatsMode(settings.StatsMode_));
        request.set_pool_id(TStringType{settings.ResourcePool_});
        request.mutable_script_content()->set_syntax(::Ydb::Query::Syntax(settings.Syntax_));
        request.mutable_script_content()->set_text(TStringType{script});
        SetDuration(settings.ResultsTtl_, *request.mutable_results_ttl());
    
        if (params) {
            *request.mutable_parameters() = params->GetProtoMap();
        }

        auto promise = NThreading::NewPromise<TScriptExecutionOperation>();

        auto responseCb = [promise]
            (Ydb::Operations::Operation* response, TPlainStatus status) mutable {
                try {
                    if (response) {
                        NYdb::NIssue::TIssues opIssues;
                        NYdb::NIssue::IssuesFromMessage(response->issues(), opIssues);
                        TStatus executeScriptStatus(TPlainStatus{static_cast<EStatus>(response->status()), std::move(opIssues),
                            status.Endpoint, std::move(status.Metadata)});
                        promise.SetValue(TScriptExecutionOperation(TStatus(std::move(executeScriptStatus)), std::move(*response)));
                    } else {
                        promise.SetValue(TScriptExecutionOperation(TStatus(std::move(status))));
                    }
                } catch (...) {
                    promise.SetException(std::current_exception());
                }
            };

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::ExecuteScriptRequest, Ydb::Operations::Operation>(
            std::move(request),
            responseCb,
            &Ydb::Query::V1::QueryService::Stub::AsyncExecuteScript,
            DbDriverState_,
            rpcSettings);

        return promise.GetFuture();
    }

    TAsyncFetchScriptResultsResult FetchScriptResults(const NKikimr::NOperationId::TOperationId& operationId, int64_t resultSetIndex, const TFetchScriptResultsSettings& settings) {
        auto request = MakeRequest<Ydb::Query::FetchScriptResultsRequest>();
        request.set_operation_id(TStringType{operationId.ToString()});
        request.set_result_set_index(resultSetIndex);
        return FetchScriptResultsImpl(std::move(request), settings);
    }

    TAsyncStatus RollbackTransaction(const std::string& txId,
                                     const NYdb::NQuery::TRollbackTxSettings& settings,
                                     const TSession& session)
    {
        auto rpcSettings = TRpcRequestSettings::Make(settings, session.SessionImpl_->GetEndpointKey())
            .TryUpdateDeadline(session.GetPropagatedDeadline());

        auto request = MakeRequest<Ydb::Query::RollbackTransactionRequest>();
        request.set_session_id(TStringType{session.GetId()});
        request.set_tx_id(TStringType{txId});

        auto promise = NThreading::NewPromise<TStatus>();

        auto obs = MakeObservation("Rollback");

        auto responseCb = [promise, session, obs]
            (Ydb::Query::RollbackTransactionResponse* response, TPlainStatus status) mutable {
                try {
                    if (response) {
                        NYdb::NIssue::TIssues opIssues;
                        NYdb::NIssue::IssuesFromMessage(response->issues(), opIssues);
                        TStatus rollbackTxStatus(TPlainStatus{static_cast<EStatus>(response->status()), std::move(opIssues),
                            status.Endpoint, std::move(status.Metadata)});

                        obs->End(rollbackTxStatus.GetStatus(), rollbackTxStatus.GetEndpoint());

                        promise.SetValue(std::move(rollbackTxStatus));
                    } else {
                        obs->End(status.Status, status.Endpoint);
                        promise.SetValue(TStatus(std::move(status)));
                    }
                } catch (...) {
                    obs->EndWithClientInternalError();
                    promise.SetException(std::current_exception());
                }
            };

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::RollbackTransactionRequest, Ydb::Query::RollbackTransactionResponse>(
            std::move(request),
            responseCb,
            &Ydb::Query::V1::QueryService::Stub::AsyncRollbackTransaction,
            DbDriverState_,
            rpcSettings);

        return NSessionPool::InjectSessionStatusInterception(
            session.SessionImpl_, promise.GetFuture(), true, Settings_.SessionPoolSettings_.CloseIdleThreshold_);
    }

    TAsyncCommitTransactionResult CommitTransaction(const std::string& txId,
                                                    const NYdb::NQuery::TCommitTxSettings& settings,
                                                    const TSession& session)
    {
        auto rpcSettings = TRpcRequestSettings::Make(settings, session.SessionImpl_->GetEndpointKey())
            .TryUpdateDeadline(session.GetPropagatedDeadline());

        auto request = MakeRequest<Ydb::Query::CommitTransactionRequest>();
        request.set_session_id(TStringType{session.GetId()});
        request.set_tx_id(TStringType{txId});

        auto promise = NThreading::NewPromise<TCommitTransactionResult>();

        auto obs = MakeObservation("Commit");

        auto responseCb = [promise, session, obs]
            (Ydb::Query::CommitTransactionResponse* response, TPlainStatus status) mutable {
                try {
                    if (response) {
                        NYdb::NIssue::TIssues opIssues;
                        NYdb::NIssue::IssuesFromMessage(response->issues(), opIssues);
                        TStatus commitTxStatus(TPlainStatus{static_cast<EStatus>(response->status()), std::move(opIssues),
                            status.Endpoint, std::move(status.Metadata)});

                        obs->End(commitTxStatus.GetStatus(), commitTxStatus.GetEndpoint());

                        std::optional<NScheme::TVirtualTimestamp> commitTimestamp;
                        if (response->has_commit_timestamp()) {
                            commitTimestamp = NScheme::TVirtualTimestamp(response->commit_timestamp());
                        }

                        TCommitTransactionResult commitTxResult(std::move(commitTxStatus), std::move(commitTimestamp));
                        promise.SetValue(std::move(commitTxResult));
                    } else {
                        obs->End(status.Status, status.Endpoint);
                        promise.SetValue(TCommitTransactionResult(TStatus(std::move(status))));
                    }
                } catch (...) {
                    obs->EndWithClientInternalError();
                    promise.SetException(std::current_exception());
                }
            };

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::CommitTransactionRequest, Ydb::Query::CommitTransactionResponse>(
            std::move(request),
            responseCb,
            &Ydb::Query::V1::QueryService::Stub::AsyncCommitTransaction,
            DbDriverState_,
            rpcSettings);

        return NSessionPool::InjectSessionStatusInterception(
            session.SessionImpl_, promise.GetFuture(), true, Settings_.SessionPoolSettings_.CloseIdleThreshold_);
    }

    TAsyncBeginTransactionResult BeginTransaction(const TTxSettings& txSettings,
                                                  const TBeginTxSettings& settings,
                                                  const TSession& session)
    {
        auto rpcSettings = TRpcRequestSettings::Make(settings, session.SessionImpl_->GetEndpointKey())
            .TryUpdateDeadline(session.GetPropagatedDeadline());

        auto request = MakeRequest<Ydb::Query::BeginTransactionRequest>();
        request.set_session_id(TStringType{session.GetId()});
        SetTxSettings(txSettings, request.mutable_tx_settings());

        auto promise = NThreading::NewPromise<TBeginTransactionResult>();

        auto obs = MakeObservation("BeginTransaction");

        auto responseCb = [promise, session, obs]
            (Ydb::Query::BeginTransactionResponse* response, TPlainStatus status) mutable {
                try {
                    if (response) {
                        NYdb::NIssue::TIssues opIssues;
                        NYdb::NIssue::IssuesFromMessage(response->issues(), opIssues);
                        TStatus beginTxStatus(TPlainStatus{static_cast<EStatus>(response->status()), std::move(opIssues),
                            status.Endpoint, std::move(status.Metadata)});

                        obs->End(beginTxStatus.GetStatus(), beginTxStatus.GetEndpoint());

                        TBeginTransactionResult beginTxResult(std::move(beginTxStatus),
                            TTransaction(session, response->tx_meta().id()));
                        promise.SetValue(std::move(beginTxResult));
                    } else {
                        obs->End(status.Status, status.Endpoint);
                        promise.SetValue(TBeginTransactionResult(
                            TStatus(std::move(status)), TTransaction(session, "")));
                    }
                } catch (...) {
                    obs->EndWithClientInternalError();
                    promise.SetException(std::current_exception());
                }
            };

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::BeginTransactionRequest, Ydb::Query::BeginTransactionResponse>(
            std::move(request),
            responseCb,
            &Ydb::Query::V1::QueryService::Stub::AsyncBeginTransaction,
            DbDriverState_,
            rpcSettings);

        return promise.GetFuture();
    }

    TAsyncFetchScriptResultsResult FetchScriptResultsImpl(Ydb::Query::FetchScriptResultsRequest&& request, const TFetchScriptResultsSettings& settings) {
        auto rpcSettings = TRpcRequestSettings::Make(settings);

        if (!settings.FetchToken_.empty()) {
            request.set_fetch_token(TStringType{settings.FetchToken_});
        }
        request.set_rows_limit(settings.RowsLimit_);

        auto promise = NThreading::NewPromise<TFetchScriptResultsResult>();

        auto extractor = [promise]
            (Ydb::Query::FetchScriptResultsResponse* response, TPlainStatus status) mutable {
                if (response) {
                    NYdb::NIssue::TIssues opIssues;
                    NYdb::NIssue::IssuesFromMessage(response->issues(), opIssues);
                    TStatus st(static_cast<EStatus>(response->status()), std::move(opIssues));

                    if (st.IsSuccess()) {
                        promise.SetValue(
                            TFetchScriptResultsResult(
                                std::move(st),
                                TResultSet(std::move(*response->mutable_result_set())),
                                response->result_set_index(),
                                response->next_fetch_token()
                            )
                        );
                    } else {
                        promise.SetValue(TFetchScriptResultsResult(std::move(st)));
                    }
                } else {
                    TStatus st(std::move(status));
                    promise.SetValue(TFetchScriptResultsResult(std::move(st)));
                }
            };

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::FetchScriptResultsRequest, Ydb::Query::FetchScriptResultsResponse>(
            std::move(request),
            extractor,
            &Ydb::Query::V1::QueryService::Stub::AsyncFetchScriptResults,
            DbDriverState_,
            rpcSettings);

        return promise.GetFuture();
    }

    TAsyncStatus DeleteSession(const std::string& sessionId, const TDeleteSessionSettings& settings,
        TRpcRequestSettings::TEndpointPolicy endpointPolicy = TRpcRequestSettings::TEndpointPolicy::UsePreferredEndpointOptionally) {
        auto request = MakeRequest<Ydb::Query::DeleteSessionRequest>();
        request.set_session_id(TStringType{sessionId});

        auto promise = NThreading::NewPromise<TStatus>();

        auto obs = MakeObservation("DeleteSession");

        auto responseCb = [promise, obs]
            (Ydb::Query::DeleteSessionResponse* response, TPlainStatus status) mutable {
                try {
                    if (response) {
                        NYdb::NIssue::TIssues opIssues;
                        NYdb::NIssue::IssuesFromMessage(response->issues(), opIssues);
                        TStatus deleteSessionStatus(TPlainStatus{static_cast<EStatus>(response->status()), std::move(opIssues),
                            status.Endpoint, std::move(status.Metadata)});

                        obs->End(deleteSessionStatus.GetStatus(), deleteSessionStatus.GetEndpoint());

                        promise.SetValue(std::move(deleteSessionStatus));
                    } else {
                        obs->End(status.Status, status.Endpoint);
                        promise.SetValue(TStatus(std::move(status)));
                    }
                } catch (...) {
                    obs->EndWithClientInternalError();
                    promise.SetException(std::current_exception());
                }
            };

        auto rpcSettings = TRpcRequestSettings::Make(settings, TEndpointKey(GetNodeIdFromSession(sessionId)), endpointPolicy);

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::DeleteSessionRequest, Ydb::Query::DeleteSessionResponse>(
            std::move(request),
            responseCb,
            &Ydb::Query::V1::QueryService::Stub::AsyncDeleteSession,
            DbDriverState_,
            rpcSettings);

        return promise.GetFuture();
    }

    void DeleteUnattachedSession(const std::string& sessionId) noexcept {
        try {
            DeleteSession(sessionId, TDeleteSessionSettings().ClientTimeout(TDuration::Seconds(2)),
                TRpcRequestSettings::TEndpointPolicy::UseAvailableEndpoint)
                .Subscribe([client = shared_from_this()](const TAsyncStatus&) {});
        } catch (...) {
            // A metadata provider can throw before the best-effort request is submitted.
        }
    }

    void DeleteSession(TKqpSessionCommon* sessionImpl) override {
        SessionPool_.OnSessionDeleted(*sessionImpl);
        delete sessionImpl;
    }

    bool ReturnSession(TKqpSessionCommon* sessionImpl) override {
        const auto state = sessionImpl->GetState();
        if (state != TSession::TImpl::S_ACTIVE && state != TSession::TImpl::S_IDLE) {
            return false;
        }

        //TODO: Remove this copy-paste from table client
        bool needUpdateCounter = sessionImpl->NeedUpdateActiveCounter();
        // Also removes NeedUpdateActiveCounter flag
        if (!sessionImpl->MarkIdle()) {
            return false;
        }
        if (!SessionPool_.ReturnSession(sessionImpl, needUpdateCounter)) {
            sessionImpl->SetNeedUpdateActiveCounter(needUpdateCounter);
            return false;
        }
        return true;
    }

    void PessimizeNode(std::uint64_t nodeId) override {
        DbDriverState_->EndpointPool.BanNodeId(nodeId);
    }

    void RecordSessionClosed(std::string_view reason) override {
        SessionPool_.RecordSessionClosed(reason);
    }

    void DoAttachSession(Ydb::Query::CreateSessionResponse* resp
        , NThreading::TPromise<TCreateSessionResult> promise
        , const std::string& endpoint
        , std::shared_ptr<TQueryClient::TImpl> client
        , std::chrono::steady_clock::time_point createStartTime
    ) {
        Ydb::Query::AttachSessionRequest request;
        const auto sessionId = resp->session_id();
        request.set_session_id(sessionId);

        // Do not pass client timeout here. Session must be alive
        TRpcRequestSettings rpcSettings;
        rpcSettings.PreferredEndpoint = TEndpointKey(endpoint, GetNodeIdFromSession(sessionId));
        if (!SessionPool_.IsOwnerPresent(rpcSettings.PreferredEndpoint, resp->node_id())) {
            SessionPool_.DecrementActiveCounter();
            promise.SetValue(TCreateSessionResult(TStatus(SessionPool_.MissingOwnerStatus), TSession{}));
            DeleteUnattachedSession(sessionId);
            return;
        }

        auto args = std::make_shared<TSession::TImpl::TAttachSessionArgs>(promise, sessionId, endpoint, client, client);
        args->OwnerNodeId = resp->node_id();
        Connections_->StartReadStream<
            Ydb::Query::V1::QueryService,
            Ydb::Query::AttachSessionRequest,
            Ydb::Query::SessionState>
        (
            std::move(request),
            [args, client, createStartTime] (TPlainStatus status, TSession::TImpl::TStreamProcessorPtr processor,
                                           const TEndpointKey& attachEndpoint = {}) mutable {
            if (processor) {
                if (attachEndpoint.Channel && attachEndpoint.Channel->Calls.stop_possible()) {
                    args->AttachChannel = attachEndpoint.Channel;
                }
                const double elapsedSec = std::chrono::duration<double>(std::chrono::steady_clock::now() - createStartTime).count();
                client->SessionPool_.RecordConnectionCreateTime(elapsedSec);
                TSession::TImpl::MakeImplAsync(processor, args);
            } else {
                const bool removed = (attachEndpoint.Channel && attachEndpoint.Channel->Retired.load()) ||
                    !client->SessionPool_.IsOwnerPresent({args->Endpoint, GetNodeIdFromSession(args->SessionId)}, args->OwnerNodeId);
                TStatus st(std::move(status));
                args->Promise.SetValue(TCreateSessionResult(std::move(st), TSession(args->Client)));
                if (removed) {
                    client->DeleteUnattachedSession(args->SessionId);
                }
            }
        },
        &Ydb::Query::V1::QueryService::Stub::AsyncAttachSession,
        DbDriverState_,
        rpcSettings);
    }

    TAsyncCreateSessionResult CreateAttachedSession(const TRpcRequestSettings& rpcSettings) {
        Ydb::Query::CreateSessionRequest request;

        auto promise = NThreading::NewPromise<TCreateSessionResult>();

        auto self = shared_from_this();
        const auto createStartTime = std::chrono::steady_clock::now();

        auto extractor = [promise, self, createStartTime] (Ydb::Query::CreateSessionResponse* resp, TPlainStatus status) mutable {
            if (resp) {
                if (resp->status() != Ydb::StatusIds::SUCCESS) {
                    NYdb::NIssue::TIssues opIssues;
                    NYdb::NIssue::IssuesFromMessage(resp->issues(), opIssues);
                    TStatus st(static_cast<EStatus>(resp->status()), std::move(opIssues));
                    promise.SetValue(TCreateSessionResult(std::move(st), TSession(self)));
                } else {
                    self->DoAttachSession(resp, promise, status.Endpoint, self, createStartTime);
                }
            } else {
                TStatus st(std::move(status));
                promise.SetValue(TCreateSessionResult(std::move(st), TSession(self)));
            }
        };

        Connections_->Run<Ydb::Query::V1::QueryService, Ydb::Query::CreateSessionRequest, Ydb::Query::CreateSessionResponse>(
            std::move(request),
            extractor,
            &Ydb::Query::V1::QueryService::Stub::AsyncCreateSession,
            DbDriverState_,
            rpcSettings);

        return promise.GetFuture();
    }

    TAsyncCreateSessionResult GetSession(const TCreateSessionSettings& settings) {
        class TQueryClientGetSessionCtx : public NSessionPool::IGetSessionCtx {
        public:
            TQueryClientGetSessionCtx(std::shared_ptr<TQueryClient::TImpl> client, const TCreateSessionSettings& settings)
                : Promise(NThreading::NewPromise<TCreateSessionResult>())
                , Client(client)
                , RpcSettings(TRpcRequestSettings::Make(settings))
            {}

            TAsyncCreateSessionResult GetFuture() {
                return Promise.GetFuture();
            }

            void ReplyError(TStatus status) override {
                TSession session;
                ScheduleReply(TCreateSessionResult(std::move(status), std::move(session)));
            }

            void ReplySessionToUser(TKqpSessionCommon* session) override {
                TCreateSessionResult val(
                    TStatus(TPlainStatus()),
                    TSession(
                        Client,
                        static_cast<TSession::TImpl*>(session)
                    )
                );

                ScheduleReply(std::move(val));
            }

            void ReplyNewSession() override {
                auto obs = Client->MakeObservation("CreateSession");
                TRpcRequestSettings deferredRpcSettings = RpcSettings;
                deferredRpcSettings.Deadline = TDeadline::Max();
                Client->CreateAttachedSession(
                    this->Client->Settings_.SessionPoolSettings_.UseDeferredSessionCreation_ ? 
                    deferredRpcSettings :
                    RpcSettings).Subscribe(
                    [promise = Promise, obs, client = Client](TAsyncCreateSessionResult future) mutable
                {
                    auto val = future.ExtractValue();
                    client->SessionPool_.ValidateCheckout<TSession::TImpl>(val);
                    if (obs) {
                        obs->End(val.GetStatus(), val.GetEndpoint());
                    }
                    promise.TrySetValue(std::move(val));
                });
                if (Client->Settings_.SessionPoolSettings_.UseDeferredSessionCreation_) {
                    Client->Connections_->ScheduleDelayedTask(
                        [promise = Promise, obs, client = Client]() mutable {
                            TSession session;
                            promise.TrySetValue(TCreateSessionResult(TStatus(TPlainStatus(EStatus::CLIENT_DEADLINE_EXCEEDED, "GetSession deadline exceeded")), std::move(session)));
                            if (obs) {
                                obs->End(EStatus::CLIENT_DEADLINE_EXCEEDED, "GetSession deadline exceeded");
                            }
                        },
                        GetDeadline()
                    );
                }
            }

            void ScheduleOnDeadlineWaiterCleanup() override {
                Client->Connections_->ScheduleDelayedTask(
                    [client = Client]() {
                        client->SessionPool_.ClearOldWaiters();
                    },
                    GetDeadline()
                );
            }

            TDeadline GetDeadline() const override {
                return std::min(RpcSettings.Deadline, TDeadline::AfterDuration(NSessionPool::MAX_WAIT_SESSION_TIMEOUT));
            }

        private:
            void ScheduleReply(TCreateSessionResult val) {
                Client->SessionPool_.ValidateCheckout<TSession::TImpl>(val);
                Promise.SetValue(std::move(val));
            }

            NThreading::TPromise<TCreateSessionResult> Promise;
            std::shared_ptr<TQueryClient::TImpl> Client;
            const TRpcRequestSettings RpcSettings;
        };

        auto ctx = std::make_unique<TQueryClientGetSessionCtx>(shared_from_this(), settings);
        auto future = ctx->GetFuture();
        SessionPool_.GetSession(std::move(ctx));

        return future;
    }

    int64_t GetActiveSessionCount() const {
        return SessionPool_.GetActiveSessions();
    }

    int64_t GetActiveSessionsLimit() const {
        return SessionPool_.GetActiveSessionsLimit();
    }

    int64_t GetCurrentPoolSize() const {
        return SessionPool_.GetCurrentPoolSize();
    }

    void StartPeriodicSessionPoolTask() {
        // Session pool guarantees than client is alive during call callbacks
        auto deletePredicate = [this](TKqpSessionCommon* s, size_t sessionsCount) {

            const auto& sessionPoolSettings = Settings_.SessionPoolSettings_;
            const auto spentTime = s->GetTimeToTouchFast() - s->GetTimeInPastFast();

            if (spentTime >= sessionPoolSettings.CloseIdleThreshold_) {
                if (sessionsCount > sessionPoolSettings.MinPoolSize_) {
                    return true;
                }
            }

            return false;
        };

        std::weak_ptr<TQueryClient::TImpl> weak = shared_from_this();
        Connections_->AddPeriodicTask(
            SessionPool_.CreatePeriodicTask(
                weak,
                NSessionPool::TSessionPool::TKeepAliveCmd(), // no keep-alive cmd for query service
                std::move(deletePredicate)
            ), NSessionPool::PERIODIC_ACTION_INTERVAL);
    }

    void CollectRetryStatAsync(EStatus status) {
        RetryOperationStatCollector_.IncAsyncRetryOperation(status);
    }

    void CollectRetryStatSync(EStatus status) {
        RetryOperationStatCollector_.IncSyncRetryOperation(status);
    }

    void CollectQuerySize(const std::string& query) {
        if (QuerySizeHistogram_.IsCollecting()) {
            QuerySizeHistogram_.Record(query.size());
        }
    }

    void CollectParamsSize(const ::google::protobuf::Map<TStringType, Ydb::TypedValue>* params) {
        if (params && ParamsSizeHistogram_.IsCollecting()) {
            size_t size = 0;
            for (auto& keyvalue: *params) {
                size += keyvalue.second.ByteSizeLong();
            }
            ParamsSizeHistogram_.Record(size);
        }
    }

    std::shared_ptr<NObservability::TRequestSpan> CreateRetryRootSpan() {
        return NObservability::TRequestSpan::CreateForClientRetry(
            "Query",
            Tracer_,
            DbDriverState_
        );
    }

    std::shared_ptr<NObservability::TRequestSpan> CreateRetryAttemptSpan(
        std::uint32_t attempt,
        std::int64_t backoffMs,
        const std::shared_ptr<NObservability::TRequestSpan>& parent = nullptr)
    {
        return NObservability::TRequestSpan::CreateForRetryAttempt(
            "Query",
            Tracer_,
            DbDriverState_,
            attempt,
            backoffMs,
            parent
        );
    }

    TClientSettings Settings_;

private:
    std::shared_ptr<TQueryObservation> MakeObservation(const std::string& operationName) {
        return std::make_shared<TQueryObservation>(
            "Query",
            &OperationStatCollector_,
            Tracer_,
            operationName,
            DbDriverState_
        );
    }

    std::shared_ptr<NTrace::ITracer> Tracer_;
    NSdkStats::TStatCollector::TClientOperationStatCollector OperationStatCollector_;
    NSdkStats::TStatCollector::TClientRetryOperationStatCollector RetryOperationStatCollector_;
    NSdkStats::TAtomicHistogram<::NMonitoring::THistogram> QuerySizeHistogram_;
    NSdkStats::TAtomicHistogram<::NMonitoring::THistogram> ParamsSizeHistogram_;

    NSessionPool::TSessionPool SessionPool_;
};

TQueryClient::TQueryClient(const TDriver& driver, const TClientSettings& settings)
    : Impl_(new TQueryClient::TImpl(CreateInternalInterface(driver), settings))
{
    Impl_->StartPeriodicSessionPoolTask();
}

TAsyncExecuteQueryResult TQueryClient::ExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TExecuteQuerySettings& settings)
{
    const auto retrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::False);

    return NRetry::RunUnaryWithRetry(*this, retrySettings,
                                     [impl = Impl_, query, txControl, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->ExecuteQuery(query, txControl, {}, opSettings);
                                     });
}

TAsyncExecuteQueryResult TQueryClient::ExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TParams& params, const TExecuteQuerySettings& settings)
{
    const auto retrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::False);

    return NRetry::RunUnaryWithRetry(*this, retrySettings,
                                     [impl = Impl_, query, txControl, params, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->ExecuteQuery(query, txControl, params, opSettings);
                                     });
}

TAsyncExecuteQueryIterator TQueryClient::StreamExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TExecuteQuerySettings& settings)
{
    return Impl_->StreamExecuteQuery(query, txControl, {}, settings);
}

TAsyncExecuteQueryIterator TQueryClient::StreamExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TParams& params, const TExecuteQuerySettings& settings)
{
    return Impl_->StreamExecuteQuery(query, txControl, params, settings);
}

NThreading::TFuture<TScriptExecutionOperation> TQueryClient::ExecuteScript(const std::string& script,
    const TExecuteScriptSettings& settings,
    const std::optional<TRetryOperationSettings>& retrySettings)
{
    const auto resolvedRetrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        retrySettings,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::False);

    return NRetry::RunUnaryWithRetry(*this, resolvedRetrySettings,
                                     [impl = Impl_, script, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->ExecuteScript(script, {}, opSettings);
                                     });
}

NThreading::TFuture<TScriptExecutionOperation> TQueryClient::ExecuteScript(const std::string& script,
    const TParams& params, const TExecuteScriptSettings& settings,
    const std::optional<TRetryOperationSettings>& retrySettings)
{
    const auto resolvedRetrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        retrySettings,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::False);

    return NRetry::RunUnaryWithRetry(*this, resolvedRetrySettings,
                                     [impl = Impl_, script, params, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->ExecuteScript(script, params, opSettings);
                                     });
}

TAsyncFetchScriptResultsResult TQueryClient::FetchScriptResults(const NKikimr::NOperationId::TOperationId& operationId, int64_t resultSetIndex,
    const TFetchScriptResultsSettings& settings,
    const std::optional<TRetryOperationSettings>& retrySettings)
{
    const auto resolvedRetrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        retrySettings,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::True);

    return NRetry::RunUnaryWithRetry(*this, resolvedRetrySettings,
                                     [impl = Impl_, operationId, resultSetIndex, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->FetchScriptResults(operationId, resultSetIndex, opSettings);
                                     });
}

TAsyncCreateSessionResult TQueryClient::GetSession(const TCreateSessionSettings& settings)
{
    return Impl_->GetSession(settings);
}

TAsyncStatus TQueryClient::DeleteSession(const std::string& sessionId, const TDeleteSessionSettings& settings)
{
    const auto resolvedRetrySettings = NRetry::ResolveRetrySettings(
        Impl_->Settings_.RetrySettings_,
        settings.RetrySettings_,
        settings.ClientTimeout_,
        NRetry::ERetryIdempotentDefault::True);

    return NRetry::RunUnaryWithRetry(*this, resolvedRetrySettings,
                                     [impl = Impl_, sessionId, settings](TDuration timeout) {
                                         auto opSettings = settings;
                                         if (timeout != TDuration::Max()) {
                                             opSettings.ClientTimeout(timeout);
                                         }
                                         return impl->DeleteSession(sessionId, opSettings);
                                     });
}

int64_t TQueryClient::GetActiveSessionCount() const {
    return Impl_->GetActiveSessionCount();
}

int64_t TQueryClient::GetActiveSessionsLimit() const {
    return Impl_->GetActiveSessionsLimit();
}

int64_t TQueryClient::GetCurrentPoolSize() const {
    return Impl_->GetCurrentPoolSize();
}

namespace {
thread_local bool QueryClientInRetryOperationContext = false;
} // namespace

bool TQueryClient::GetInRetryOperationContext() const {
    return QueryClientInRetryOperationContext;
}

void TQueryClient::SetInRetryOperationContext(bool value) {
    QueryClientInRetryOperationContext = value;
}

TAsyncExecuteQueryResult TQueryClient::RetryQuery(TQueryResultFunc&& queryFunc, TRetryOperationSettings settings)
{
    return NRetry::Async::Retry<true>(*this, std::move(queryFunc), settings);
}

TAsyncStatus TQueryClient::RetryQuery(TQueryFunc&& queryFunc, TRetryOperationSettings settings) {
    return NRetry::Async::Retry<true>(*this, std::move(queryFunc), settings);
}

TAsyncStatus TQueryClient::RetryQuery(TQueryWithoutSessionFunc&& queryFunc, TRetryOperationSettings settings) {
    return NRetry::Async::Retry<false>(*this, std::move(queryFunc), settings);
}

TStatus TQueryClient::RetryQuerySync(const TQuerySyncFunc& queryFunc, TRetryOperationSettings settings) {
    return NRetry::Sync::Retry<true>(*this, queryFunc, settings);
}

TStatus TQueryClient::RetryQuerySync(const TQueryWithoutSessionSyncFunc& queryFunc, TRetryOperationSettings settings) {
    return NRetry::Sync::Retry<false>(*this, queryFunc, settings);
}

TAsyncExecuteQueryResult TQueryClient::RetryQuery(const std::string& query, const TTxControl& txControl,
    TDuration timeout, bool isIdempotent)
{
    auto settings = GetRetrySettings(timeout, isIdempotent);
    auto queryFunc = [query, txControl](TSession session, TDuration duration) -> TAsyncExecuteQueryResult {
        return session.ExecuteQuery(query, txControl, TExecuteQuerySettings().ClientTimeout(duration));
    };
    return NRetry::Async::Retry<true>(*this, std::move(queryFunc), settings);
}

////////////////////////////////////////////////////////////////////////////////

TCreateSessionResult::TCreateSessionResult(TStatus&& status, TSession&& session)
    : TStatus(std::move(status))
    , Session_(std::move(session))
{}

TSession TCreateSessionResult::GetSession() const {
    CheckStatusOk("TCreateSessionResult::GetSession");
    return Session_;
}

////////////////////////////////////////////////////////////////////////////////

TSession::TSession()
{}

TSession::TSession(std::shared_ptr<TQueryClient::TImpl> client)
    : Client_(client)
    , SessionImpl_(
        new TSession::TImpl(nullptr, "", "", client),
        TKqpSessionCommon::GetSmartDeleter(client)
    )
{}

TSession::TSession(std::shared_ptr<TQueryClient::TImpl> client, TSession::TImpl* session)
    : Client_(client)
    , SessionImpl_(session, TKqpSessionCommon::GetSmartDeleter(client))
{}

const std::optional<TDeadline>& TSession::GetPropagatedDeadline() const {
    return SessionImpl_->PropagatedDeadline_;
}

void TSession::SetPropagatedDeadline(const TDeadline& deadline) {
    SessionImpl_->PropagatedDeadline_ = deadline;
}

const std::string& TSession::GetId() const {
    return SessionImpl_->GetId();
}

TAsyncExecuteQueryResult TSession::ExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TExecuteQuerySettings& settings)
{
    return NSessionPool::InjectSessionStatusInterception(
        SessionImpl_,
        Client_->ExecuteQuery(query, txControl, {}, settings, *this),
        true,
        Client_->Settings_.SessionPoolSettings_.CloseIdleThreshold_);
}

TAsyncExecuteQueryResult TSession::ExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TParams& params, const TExecuteQuerySettings& settings)
{
    return NSessionPool::InjectSessionStatusInterception(
        SessionImpl_,
        Client_->ExecuteQuery(query, txControl, params, settings, *this),
        true,
        Client_->Settings_.SessionPoolSettings_.CloseIdleThreshold_);
}

TAsyncExecuteQueryIterator TSession::StreamExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TExecuteQuerySettings& settings)
{
    return NSessionPool::InjectSessionStatusInterception(
        SessionImpl_,
        Client_->StreamExecuteQuery(query, txControl, {}, settings, *this),
        true,
        Client_->Settings_.SessionPoolSettings_.CloseIdleThreshold_);
}

TAsyncExecuteQueryIterator TSession::StreamExecuteQuery(const std::string& query, const TTxControl& txControl,
    const TParams& params, const TExecuteQuerySettings& settings)
{
    return NSessionPool::InjectSessionStatusInterception(
        SessionImpl_,
        Client_->StreamExecuteQuery(query, txControl, params, settings, *this),
        true,
        Client_->Settings_.SessionPoolSettings_.CloseIdleThreshold_);
}

TAsyncBeginTransactionResult TSession::BeginTransaction(const TTxSettings& txSettings,
        const TBeginTxSettings& settings)
{
    return NSessionPool::InjectSessionStatusInterception(
        SessionImpl_,
        Client_->BeginTransaction(txSettings, settings, *this),
        true,
        Client_->Settings_.SessionPoolSettings_.CloseIdleThreshold_);
}

class TTransaction::TImpl : public std::enable_shared_from_this<TImpl> {
public:
    TImpl(const TSession& session, const std::string& txId)
        : Session_(session)
        , TxId_(txId)
    {}

    const std::string& GetId() const {
        return TxId_;
    }

    const std::string& GetSessionId() const {
        return Session_.GetId();
    }

    bool IsActive() const {
        return !TxId_.empty();
    }

    TAsyncStatus Precommit() const {
        auto self = shared_from_this();

        TStatus status(EStatus::SUCCESS, {});

        for (auto& callback : self->PrecommitCallbacks) {
            if (!callback) {
                continue;
            }

            // If you send multiple requests in parallel, the `KQP` service can respond with `SESSION_BUSY`.
            // Therefore, precommit operations are performed sequentially. Here we move the callback to a local variable,
            // because otherwise it may be called twice.
            auto localCallback = std::move(callback);

            if (!status.IsSuccess()) {
                co_return status;
            }

            status = co_await localCallback();
        }

        co_return status;
    }

    NThreading::TFuture<void> ProcessFailure() const {
        auto self = shared_from_this();

        for (auto& callback : self->OnFailureCallbacks) {
            if (!callback) {
                continue;
            }

            // If you send multiple requests in parallel, the `KQP` service can respond with `SESSION_BUSY`.
            // Therefore, precommit operations are performed sequentially. Here we move the callback to a local variable,
            // because otherwise it may be called twice.
            auto localCallback = std::move(callback);

            co_await localCallback();
        }

        co_return;
    }

    TAsyncCommitTransactionResult Commit(const TCommitTxSettings& settings = TCommitTxSettings()) {
        auto self = shared_from_this();

        self->ChangesAreAccepted = false;
        auto settingsCopy = settings;

        auto precommitResult = co_await self->Precommit();

        if (!precommitResult.IsSuccess()) {
            co_return TCommitTransactionResult(TStatus(precommitResult));
        }

        self->PrecommitCallbacks.clear();

        auto commitResult = co_await self->Session_.Client_->CommitTransaction(self->TxId_, settingsCopy, self->Session_);

        if (!commitResult.IsSuccess()) {
            co_await self->ProcessFailure();
        }

        co_return commitResult;
    }

    TAsyncStatus Rollback(const TRollbackTxSettings& settings = TRollbackTxSettings()) {
        auto self = shared_from_this();

        self->ChangesAreAccepted = false;

        auto rollbackResult = co_await self->Session_.Client_->RollbackTransaction(self->TxId_, settings, self->Session_);

        co_await self->ProcessFailure();
        co_return rollbackResult;
    }

    TSession GetSession() const {
        return Session_;
    }

    void AddPrecommitCallback(TPrecommitTransactionCallback cb) {
        std::lock_guard lock(PrecommitCallbacksMutex);

        if (!ChangesAreAccepted) {
            ythrow TContractViolation("Changes are no longer accepted");
        }

        PrecommitCallbacks.push_back(std::move(cb));
    }

    void AddOnFailureCallback(TOnFailureTransactionCallback cb) {
        std::lock_guard lock(OnFailureCallbacksMutex);

        if (!ChangesAreAccepted) {
            ythrow TContractViolation("Changes are no longer accepted");
        }

        OnFailureCallbacks.push_back(std::move(cb));
    }

    TSession Session_;
    std::string TxId_;

private:
    bool ChangesAreAccepted = true; // haven't called Commit or Rollback yet
    mutable std::vector<TPrecommitTransactionCallback> PrecommitCallbacks;
    mutable std::vector<TOnFailureTransactionCallback> OnFailureCallbacks;

    std::mutex PrecommitCallbacksMutex;
    std::mutex OnFailureCallbacksMutex;
};

TTransaction::TTransaction(const TSession& session, const std::string& txId)
    : TransactionImpl_(std::make_shared<TTransaction::TImpl>(session, txId))
{
    SessionId_ = &TransactionImpl_->Session_.GetId();
    TxId_ = &TransactionImpl_->TxId_;
}

bool TTransaction::IsActive() const {
    return TransactionImpl_->IsActive();
}

TAsyncStatus TTransaction::Precommit() const {
    return TransactionImpl_->Precommit();
}

NThreading::TFuture<void> TTransaction::ProcessFailure() const {
    return TransactionImpl_->ProcessFailure();
}

TAsyncCommitTransactionResult TTransaction::Commit(const TCommitTxSettings& settings) {
    return TransactionImpl_->Commit(settings);
}

TAsyncStatus TTransaction::Rollback(const TRollbackTxSettings& settings) {
    return TransactionImpl_->Rollback(settings);
}

TSession TTransaction::GetSession() const {
    return TransactionImpl_->GetSession();
}

void TTransaction::AddPrecommitCallback(TPrecommitTransactionCallback cb) {
    TransactionImpl_->AddPrecommitCallback(std::move(cb));
}

void TTransaction::AddOnFailureCallback(TOnFailureTransactionCallback cb) {
    TransactionImpl_->AddOnFailureCallback(std::move(cb));
}

TBeginTransactionResult::TBeginTransactionResult(TStatus&& status, TTransaction transaction)
    : TStatus(std::move(status))
    , Transaction_(transaction)
{}

const TTransaction& TBeginTransactionResult::GetTransaction() const {
    CheckStatusOk("TBeginTransactionResult::GetTransaction");
    return Transaction_;
}

const std::vector<TResultSet>& TExecuteQueryResult::GetResultSets() const {
    return ResultSets_;
}

TResultSet TExecuteQueryResult::GetResultSet(size_t resultIndex) const {
    if (resultIndex >= ResultSets_.size()) {
        RaiseError(std::string("Requested index out of range\n"));
    }

    return ResultSets_[resultIndex];
}

TResultSetParser TExecuteQueryResult::GetResultSetParser(size_t resultIndex) const {
    return TResultSetParser(GetResultSet(resultIndex));
}

} // namespace NYdb::NQuery
