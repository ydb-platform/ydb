#include "partition_end_watcher.h"
#include "ydb_proxy.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/iam/iam.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/iam_private/iam.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/hash_set.h>
#include <util/string/join.h>

#include <memory>
#include <mutex>
#include <optional>

namespace NKikimr::NReplication {

using namespace NKikimrReplication;
using namespace NYdb;
using namespace NYdb::NScheme;
using namespace NYdb::NTable;
using namespace NYdb::NTopic;
using namespace NYdb::NExport;
using namespace NYdb::NOperation;

EAuthFailurePolicy GetAuthFailurePolicy(const NKikimrReplication::TConnectionParams& params) {
    if (!params.GetEndpoint().empty() && params.HasStaticCredentials()) {
        return EAuthFailurePolicy::StaticLoginInitialization;
    }
    return EAuthFailurePolicy::SourceRejectionOnly;
}

void TEvYdbProxy::TReadTopicResult::Out(IOutputStream& out) const {
    out << "{"
        << " PartitionId: " << PartitionId
        << " Messages [" << JoinSeq(",", Messages) << "]"
    << " }";
}

void TEvYdbProxy::TEndTopicPartitionResult::Out(IOutputStream& out) const {
    out << "{"
        << " PartitionId: " << PartitionId
        << " AdjacentPartitionsIds [" << JoinSeq(",", AdjacentPartitionsIds) << "]"
        << " ChildPartitionsIds [" << JoinSeq(",", ChildPartitionsIds) << "]"
    << " }";
}

void TEvYdbProxy::TStartTopicReadingSessionResult::Out(IOutputStream& out) const {
    out << "{"
        << " ReadSessionId: " << ReadSessionId
        << " CommittedOffset: " << CommittedOffset
        << " ReadOffset: " << ReadOffset;
    if (RetainedStartOffset) {
        out << " RetainedStartOffset: " << *RetainedStartOffset;
    }
    out << " }";
}

template <typename TDerived>
class TBaseProxyActor: public TActor<TDerived> {
    class TRequest;
    using TRequestPtr = std::shared_ptr<TRequest>;

protected:
    struct TEvPrivate {
        enum EEv {
            EvComplete = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvTopicEventReady,

            EvEnd,
        };

        static_assert(EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE), "expect EvEnd < EventSpaceEnd(TKikimrEvents::ES_PRIVATE)");

        struct TEvComplete: public TEventLocal<TEvComplete, EvComplete> {
            const TRequestPtr Request;

            explicit TEvComplete(const TRequestPtr& request)
                : Request(request)
            {
            }
        };

        struct TEvTopicEventReady: public TEventLocal<TEvTopicEventReady, EvTopicEventReady> {};

    }; // TEvPrivate

private:
    class TRequest: public std::enable_shared_from_this<TRequest> {
        friend class TBaseProxyActor<TDerived>;

    public:
        explicit TRequest(const TActorSystem* sys, const TActorId& self, const TActorId& sender, ui64 cookie)
            : ActorSystem(sys)
            , Self(self)
            , Sender(sender)
            , Cookie(cookie)
        {
        }

        void Complete(IEventBase* ev) {
            Send(Sender, ev, Cookie);
            Send(Self, new typename TEvPrivate::TEvComplete(this->shared_from_this()));
        }

    private:
        void Send(const TActorId& recipient, IEventBase* ev, ui64 cookie = 0) {
            std::lock_guard<std::mutex> lock(RWActorSystem);

            if (ActorSystem) {
                ActorSystem->Send(IEventHandle::New(recipient, Self, ev, 0, cookie));
            }
        }

        void ClearActorSystem() {
            std::lock_guard<std::mutex> lock(RWActorSystem);
            ActorSystem = nullptr;
        }

    private:
        const TActorSystem* ActorSystem;
        const TActorId Self;
        const TActorId Sender;
        const ui64 Cookie;

        std::mutex RWActorSystem;

    }; // TRequest

    struct TRequestPtrHash {
        Y_FORCE_INLINE size_t operator()(const TRequestPtr& ptr) const {
            return THash<TRequest*>()(ptr.get());
        }
    };

    void Handle(typename TEvPrivate::TEvComplete::TPtr& ev) {
        Requests.erase(ev->Get()->Request);
    }

protected:
    using TActor<TDerived>::TActor;

    virtual ~TBaseProxyActor() {
        for (auto& request : Requests) {
            request->ClearActorSystem();
        }
    }

    void PassAway() override {
        Requests.clear();
        IActor::PassAway();
    }

    std::weak_ptr<TRequest> MakeRequest(const TActorId& sender, ui64 cookie = 0) {
        auto request = std::make_shared<TRequest>(TlsActivationContext->ActorSystem(), this->SelfId(), sender, cookie);
        Requests.emplace(request);
        return request;
    }

    template <typename TEvResponse>
    static void Complete(std::weak_ptr<TRequest> request, const typename TEvResponse::TResult& result) {
        if (auto r = request.lock()) {
            r->Complete(NActors::NewEvent<TEvResponse>(result));
        }
    }

    template <typename TEvResponse>
    static auto CreateCallback(std::weak_ptr<TRequest> request) {
        return [request](const typename TEvResponse::TAsyncResult& result) {
            Complete<TEvResponse>(request, result.GetValueSync());
        };
    }

    STATEFN(StateBase) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvPrivate::TEvComplete, Handle);
            sFunc(TEvents::TEvPoison, PassAway);
        }
    }

private:
    THashSet<TRequestPtr, TRequestPtrHash> Requests;

}; // TBaseProxyActor

class TTopicReader: public TBaseProxyActor<TTopicReader> {
    void Handle(TEvYdbProxy::TEvReadTopicRequest::TPtr& ev) {
        auto args = std::move(ev->Get()->GetArgs());
        const auto& settings = std::get<TEvYdbProxy::TReadTopicSettings>(args);
        if (AutoCommit && !settings.SkipCommit_) {
            DeferredCommit.Commit();
        }

        Y_ABORT_UNLESS(!ReadRequest);
        ReadRequest.emplace(ev->Sender, ev->Cookie);
        if (!WaitingEvent) {
            WaitEvent();
        }
    }

    void ScheduleStatusRequest() {
        if (CheckStatusForDataLoss && PartitionSession && !StatusRequestScheduled) {
            StatusRequestScheduled = true;
            Schedule(StatusInterval, NActors::NewEvent<TEvents::TEvWakeup>());
        }
    }

    void Handle(TEvents::TEvWakeup::TPtr&) {
        StatusRequestScheduled = false;
        if (CheckStatusForDataLoss && PartitionSession && !StatusRequestPending) {
            StatusRequestPending = true;
            // Keep events in the SDK until the client requests the next batch.
            PartitionSession->RequestStatus();
        }
    }

    void Handle(TEvYdbProxy::TEvCommitOffsetRequest::TPtr& ev) {
        auto [path, partitionId, consumerName, offset, settings]  = std::move(ev->Get()->GetArgs());

        Y_UNUSED(path);
        Y_UNUSED(partitionId);
        Y_UNUSED(consumerName);
        Y_UNUSED(settings);

        PartitionEndWatcher.SetCommittedOffset(offset, Client);
    }

    void WaitEvent() {
        Y_ABORT_UNLESS(!WaitingEvent);
        WaitingEvent = true;

        auto request = MakeRequest(SelfId());
        auto cb = [request](const NThreading::TFuture<void>&) {
            if (auto r = request.lock()) {
                r->Complete(NActors::NewEvent<TEvPrivate::TEvTopicEventReady>());
            }
        };

        Session->WaitEvent().Subscribe(std::move(cb));
    }

    void ContinueWaiting() {
        if (!WaitingEvent && (!SessionStarted || ReadRequest)) {
            WaitEvent();
        }
    }

    void Handle(TEvPrivate::TEvTopicEventReady::TPtr&) {
        WaitingEvent = false;
        auto event = Session->GetEvent(false);
        if (!event) {
            return ContinueWaiting();
        }

        if (auto* x = std::get_if<TReadSessionEvent::TStartPartitionSessionEvent>(&*event)) {
            PartitionEndWatcher.Clear(x->GetCommittedOffset());
            x->Confirm();
            PartitionSession = x->GetPartitionSession();
            Send(Client, NActors::NewEvent<TEvYdbProxy::TEvStartTopicReadingSession>(*x));
            SessionStarted = true;
            ScheduleStatusRequest();
            return ContinueWaiting();
        } else if (auto* x = std::get_if<TReadSessionEvent::TStopPartitionSessionEvent>(&*event)) {
            x->Confirm();
            SessionStarted = false;
            PartitionSession.Reset();
            StatusRequestPending = false;
            return ContinueWaiting();
        } else if (auto* x = std::get_if<TReadSessionEvent::TEndPartitionSessionEvent>(&*event)) {
            PartitionEndWatcher.SetEvent(std::move(*x), Client);
            return ContinueWaiting();
        } else if (auto* x = std::get_if<TReadSessionEvent::TDataReceivedEvent>(&*event)) {
            THolder<TEvYdbProxy::TEvReadTopicResponse> response;
            try {
                response = THolder(NActors::NewEvent<TEvYdbProxy::TEvReadTopicResponse>(*x));
            } catch (...) {
                // Locate the SDK decompression failure only on the error path, before
                // updating pending offsets or adding this batch to DeferredCommit.
                if (!x->HasCompressedMessages()) {
                    for (const auto& msg : x->GetMessages()) {
                        if (!msg.HasException()) {
                            continue;
                        }
                        try {
                            msg.GetData();
                        } catch (...) {
                            const auto& partition = x->GetPartitionSession();
                            auto issue = MakeDecompressionIssue(TString(partition->GetTopicPath()),
                                partition->GetPartitionId(), msg.GetOffset(), CurrentExceptionMessage());
                            return Leave(Client, TStatus(EStatus::EXTERNAL_ERROR,
                                NYdb::NIssue::TIssues{NYdb::NIssue::TIssue(issue)}),
                                TEvYdbProxy::TEvTopicReaderGone::EFailureKind::DataError);
                        }
                    }
                }
                auto status = TStatus(EStatus::EXTERNAL_ERROR, NYdb::NIssue::TIssues{NYdb::NIssue::TIssue(TStringBuilder() << "Unexpected exception: " << CurrentExceptionMessage())});
                return Leave(Client, std::move(status));
            }
            PartitionEndWatcher.UpdatePendingCommittedOffset(response->Result.Messages);
            if (AutoCommit) {
                DeferredCommit.Add(*x);
            }
            Y_ABORT_UNLESS(ReadRequest);
            const auto [sender, cookie] = *ReadRequest;
            ReadRequest.reset();
            return (void)Send(sender, response.Release(), 0, cookie);
        } else if (auto* x = std::get_if<TReadSessionEvent::TCommitOffsetAcknowledgementEvent>(&*event)) {
            PartitionEndWatcher.SetCommittedOffset(x->GetCommittedOffset(), Client);
            return ContinueWaiting();
        } else if (auto* x = std::get_if<TReadSessionEvent::TPartitionSessionStatusEvent>(&*event)) {
            if (StatusRequestPending && PartitionSession == x->GetPartitionSession()) {
                Send(Client, NActors::NewEvent<TEvYdbProxy::TEvTopicReaderStatus>(TEvYdbProxy::TTopicReaderStatusResult{
                    TString(PartitionSession->GetReadSessionId()), x->GetReadOffset()}));
                StatusRequestPending = false;
                ScheduleStatusRequest();
            }
            return ContinueWaiting();
        } else if (auto* x = std::get_if<TReadSessionEvent::TPartitionSessionClosedEvent>(&*event)) {
            auto status = TStatus(EStatus::UNAVAILABLE, NYdb::NIssue::TIssues{NYdb::NIssue::TIssue(x->DebugString())});
            return Leave(Client, std::move(status));
        } else if (auto* x = std::get_if<TSessionClosedEvent>(&*event)) {
            return Leave(Client, std::move(*x));
        } else {
            Y_ABORT("Unexpected event");
        }
    }

    void Leave(const TActorId& client, TStatus&& status,
        TEvYdbProxy::TEvTopicReaderGone::EFailureKind kind = TEvYdbProxy::TEvTopicReaderGone::EFailureKind::Unspecified)
    {
        Send(client, NActors::NewEvent<TEvYdbProxy::TEvTopicReaderGone>(std::move(status), kind));
        PassAway();
    }

    void PassAway() override {
        Session->Close(TDuration::Zero());
        TBaseProxyActor<TTopicReader>::PassAway();
    }

public:
    TTopicReader(const TActorId& client, const std::shared_ptr<IReadSession>& session, bool autoCommit, bool checkStatusForDataLoss)
        : TBaseProxyActor(&TThis::StateWork)
        , Client(client)
        , Session(session)
        , AutoCommit(autoCommit)
        , CheckStatusForDataLoss(checkStatusForDataLoss)
        , PartitionEndWatcher(this)
    {
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvBootstrap, WaitEvent);
            hFunc(TEvYdbProxy::TEvReadTopicRequest, Handle);
            hFunc(TEvPrivate::TEvTopicEventReady, Handle);
            hFunc(TEvYdbProxy::TEvCommitOffsetRequest, Handle);
            hFunc(TEvents::TEvWakeup, Handle);

        default:
            return StateBase(ev);
        }
    }

private:
    const TActorId Client;
    std::shared_ptr<IReadSession> Session;
    const bool AutoCommit;
    const bool CheckStatusForDataLoss;
    const TDuration StatusInterval = TDuration::Seconds(10);

    TDeferredCommit DeferredCommit;
    TPartitionEndWatcher PartitionEndWatcher;
    TPartitionSession::TPtr PartitionSession;
    std::optional<std::pair<TActorId, ui64>> ReadRequest;
    bool WaitingEvent = false;
    bool SessionStarted = false;
    bool StatusRequestScheduled = false;
    bool StatusRequestPending = false;

}; // TTopicReader

class TYdbProxy: public TBaseProxyActor<TYdbProxy> {
    template <typename TEvResponse, typename TClient, typename... Args>
    using TFunc = typename TEvResponse::TAsyncResult(TClient::*)(Args...);

    template <typename TSettings>
    static TSettings ClientSettings(const TCommonClientSettings& base) {
        auto derived = TSettings();

        if (base.DiscoveryEndpoint_) {
            derived.DiscoveryEndpoint(*base.DiscoveryEndpoint_);
        }
        if (base.DiscoveryMode_) {
            derived.DiscoveryMode(*base.DiscoveryMode_);
        }
        if (base.Database_) {
            derived.Database(*base.Database_);
        }
        if (base.CredentialsProviderFactory_) {
            derived.CredentialsProviderFactory(*base.CredentialsProviderFactory_);
        }
        if (base.SslCredentials_) {
            derived.SslCredentials_ = base.SslCredentials_;
        }

        return derived;
    }

    template <typename TClient, typename TSettings>
    TClient* EnsureClient(THolder<TClient>& client) {
        if (!client) {
            Y_ABORT_UNLESS(AppData()->YdbDriver);
            client.Reset(new TClient(*AppData()->YdbDriver, ClientSettings<TSettings>(CommonSettings)));
        }

        return client.Get();
    }

    template <typename TClient>
    TClient* EnsureClient() {
        if constexpr (std::is_same_v<TClient, TSchemeClient>) {
            return EnsureClient<TClient, TCommonClientSettings>(SchemeClient);
        } else if constexpr (std::is_same_v<TClient, NYdb::NSecret::TSecretClient>) {
            return EnsureClient<TClient, TCommonClientSettings>(SecretClient);
        } else if constexpr (std::is_same_v<TClient, TTableClient>) {
            return EnsureClient<TClient, TClientSettings>(TableClient);
        } else if constexpr (std::is_same_v<TClient, TTopicClient>) {
            return EnsureClient<TClient, TTopicClientSettings>(TopicClient);
        } else if constexpr (std::is_same_v<TClient, TExportClient>) {
            return EnsureClient<TClient, TCommonClientSettings>(ExportClient);
        } else if constexpr (std::is_same_v<TClient, TOperationClient>) {
            return EnsureClient<TClient, TCommonClientSettings>(OperationClient);
        } else {
            Y_ABORT("unreachable");
        }
    }

    template <typename TEvResponse, typename TEvRequestPtr, typename TClient, typename... Args>
    void Call(TEvRequestPtr& ev, TFunc<TEvResponse, TClient, Args...> func) {
        auto* client = EnsureClient<TClient>();
        auto request = MakeRequest(ev->Sender, ev->Cookie);
        auto args = std::move(ev->Get()->GetArgs());
        auto cb = CreateCallback<TEvResponse>(request);

        std::apply(func, std::tuple_cat(std::tie(client), std::move(args))).Subscribe(std::move(cb));
    }

    template <typename TEvResponse, typename TEvRequestPtr, typename TSession, typename... Args>
    void CallSession(TEvRequestPtr& ev, TFunc<TEvResponse, TSession, Args...> func) {
        auto* client = EnsureClient<TTableClient>();
        auto request = MakeRequest(ev->Sender, ev->Cookie);
        auto args = std::move(ev->Get()->GetArgs());
        auto cb = [request, func, args = std::move(args)](const TAsyncCreateSessionResult& result) {
            auto sessionResult = result.GetValueSync();
            if (!sessionResult.IsSuccess()) {
                using TResult = typename TEvResponse::TResult;
                if constexpr (std::is_same_v<TResult, TStatus>) {
                    return Complete<TEvResponse>(request, TResult(sessionResult));
                } else {
                    static_assert(std::is_same_v<TResult, TDescribeTableResult>);
                    return Complete<TEvResponse>(request, TResult(TStatus(sessionResult),
                        Ydb::Table::DescribeTableResult{}, std::get<TDescribeTableSettings>(args)));
                }
            }

            auto session = sessionResult.GetSession();
            auto cb = CreateCallback<TEvResponse>(request);
            std::apply(func, std::tuple_cat(std::tie(session), std::move(args))).Subscribe(std::move(cb));
        };

        client->GetSession().Subscribe(std::move(cb));
    }

    void Handle(TEvYdbProxy::TEvMakeDirectoryRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvMakeDirectoryResponse>(ev, &TSchemeClient::MakeDirectory);
    }

    void Handle(TEvYdbProxy::TEvRemoveDirectoryRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvRemoveDirectoryResponse>(ev, &TSchemeClient::RemoveDirectory);
    }

    void Handle(TEvYdbProxy::TEvDescribePathRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvDescribePathResponse>(ev, &TSchemeClient::DescribePath);
    }

    void Handle(TEvYdbProxy::TEvListDirectoryRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvListDirectoryResponse>(ev, &TSchemeClient::ListDirectory);
    }

    void Handle(TEvYdbProxy::TEvModifyPermissionsRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvModifyPermissionsResponse>(ev, &TSchemeClient::ModifyPermissions);
    }

    void Handle(TEvYdbProxy::TEvDescribeSecretRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvDescribeSecretResponse>(ev, &NYdb::NSecret::TSecretClient::DescribeSecret);
    }

    void Handle(TEvYdbProxy::TEvReadSecretRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvReadSecretResponse>(ev, &NYdb::NSecret::TSecretClient::ReadSecret);
    }

    void Handle(TEvYdbProxy::TEvCreateTableRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvCreateTableResponse>(ev, &TSession::CreateTable);
    }

    void Handle(TEvYdbProxy::TEvDropTableRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvDropTableResponse>(ev, &TSession::DropTable);
    }

    void Handle(TEvYdbProxy::TEvAlterTableRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvAlterTableResponse>(ev, &TSession::AlterTable);
    }

    void Handle(TEvYdbProxy::TEvCopyTableRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvCopyTableResponse>(ev, &TSession::CopyTable);
    }

    void Handle(TEvYdbProxy::TEvCopyTablesRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvCopyTablesResponse>(ev, &TSession::CopyTables);
    }

    void Handle(TEvYdbProxy::TEvRenameTablesRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvRenameTablesResponse>(ev, &TSession::RenameTables);
    }

    void Handle(TEvYdbProxy::TEvDescribeTableRequest::TPtr& ev) {
        CallSession<TEvYdbProxy::TEvDescribeTableResponse>(ev, &TSession::DescribeTable);
    }

    void Handle(TEvYdbProxy::TEvCreateTopicRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvCreateTopicResponse>(ev, &TTopicClient::CreateTopic);
    }

    void Handle(TEvYdbProxy::TEvAlterTopicRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvAlterTopicResponse>(ev, &TTopicClient::AlterTopic);
    }

    void Handle(TEvYdbProxy::TEvDropTopicRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvDropTopicResponse>(ev, &TTopicClient::DropTopic);
    }

    void Handle(TEvYdbProxy::TEvDescribeTopicRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvDescribeTopicResponse>(ev, &TTopicClient::DescribeTopic);
    }

    void Handle(TEvYdbProxy::TEvDescribeConsumerRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvDescribeConsumerResponse>(ev, &TTopicClient::DescribeConsumer);
    }

    void Handle(TEvYdbProxy::TEvCreateTopicReaderRequest::TPtr& ev) {
        auto* client = EnsureClient<TTopicClient>();
        auto args = std::move(ev->Get()->GetArgs());
        const auto& settings = std::get<TEvYdbProxy::TTopicReaderSettings>(args);
        auto session = std::invoke(&TTopicClient::CreateReadSession, client, settings.GetBase());
        auto reader = RegisterWithSameMailbox(new TTopicReader(ev->Sender, session, settings.AutoCommit_,
            settings.FailOnDataLoss_ && settings.CheckStatusForDataLoss_));
        Send(reader, NActors::NewEvent<TEvents::TEvBootstrap>());
        Send(ev->Sender, NActors::NewEvent<TEvYdbProxy::TEvCreateTopicReaderResponse>(reader));
    }

    void Handle(TEvYdbProxy::TEvCommitOffsetRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvCommitOffsetResponse>(ev, &TTopicClient::CommitOffset);
    }

    void Handle(TEvYdbProxy::TEvExportToS3Request::TPtr& ev) {
        const auto& settings = std::get<NYdb::NExport::TExportToS3Settings>(ev->Get()->GetArgs());
        if (settings.EncryptionAlgorithm_.empty() != settings.SymmetricKey_.empty()) {
            // The SDK throws on a half-set pair instead of returning a future.
            auto status = TStatus(EStatus::BAD_REQUEST, NYdb::NIssue::TIssues{NYdb::NIssue::TIssue(
                "Encryption algorithm and symmetric key must be set together")});
            return (void)Send(ev->Sender, NActors::NewEvent<TEvYdbProxy::TEvExportToS3Response>(
                NYdb::NExport::TExportToS3Response(std::move(status))), 0, ev->Cookie);
        }
        Call<TEvYdbProxy::TEvExportToS3Response>(ev, &TExportClient::ExportToS3);
    }

    void Handle(TEvYdbProxy::TEvGetExportToS3OperationRequest::TPtr& ev) {
        // Get() is overloaded on settings, so the member pointer needs disambiguating.
        using TGet = NThreading::TFuture<TExportToS3Response> (TOperationClient::*)(
            const NYdb::TOperation::TOperationId&);
        Call<TEvYdbProxy::TEvGetExportToS3OperationResponse>(ev,
            static_cast<TGet>(&TOperationClient::Get<TExportToS3Response>));
    }

    void Handle(TEvYdbProxy::TEvCancelOperationRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvCancelOperationResponse>(ev, &TOperationClient::Cancel);
    }

    void Handle(TEvYdbProxy::TEvForgetOperationRequest::TPtr& ev) {
        Call<TEvYdbProxy::TEvForgetOperationResponse>(ev, &TOperationClient::Forget);
    }

    static TCommonClientSettings BaseSettings(const TString& endpoint, const TString& database, bool ssl, const TString& caCert) {
        return TCommonClientSettings()
            .DiscoveryEndpoint(endpoint)
            .DiscoveryMode(EDiscoveryMode::Async)
            .Database(database)
            .SslCredentials(TSslCredentials(ssl, caCert));
    }

    static TCommonClientSettings MakeSettings(TCommonClientSettings&& settings) {
        return settings;
    }

    static TCommonClientSettings MakeSettings(TCommonClientSettings&& settings, const TString& token) {
        return settings.AuthToken(token);
    }

    static TCommonClientSettings MakeSettings(TCommonClientSettings&& settings, const TStaticCredentials& credentials) {
        return settings.CredentialsProviderFactory(CreateLoginCredentialsProviderFactory({
                .User = credentials.GetUser(),
                .Password = credentials.GetPassword(),
            }));
    }

    static TCommonClientSettings MakeSettings(TCommonClientSettings&& settings, const TIamCredentials& credentials) {
        const auto& serviceControl = AppData()->ReplicationConfig.GetIamServiceControl();

        TIamServiceParams iamParams;
        iamParams.SystemServiceAccountCredentials = CreateIamCredentialsProviderFactory();
        iamParams.Endpoint = serviceControl.GetEndpoint();
        iamParams.ServiceId = serviceControl.GetServiceId();
        iamParams.MicroserviceId = serviceControl.GetMicroserviceId();
        iamParams.ResourceType = serviceControl.GetResourceType();
        iamParams.ResourceId = credentials.GetResourceId();
        iamParams.TargetServiceAccountId = credentials.GetServiceAccountId();

        return settings.CredentialsProviderFactory(CreateIamServiceCredentialsProviderFactory(iamParams));
    }

public:
    template <typename... Args>
    explicit TYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert, Args&&... args)
        : TBaseProxyActor(&TThis::StateWork)
        , CommonSettings(MakeSettings(BaseSettings(endpoint, database, ssl, caCert), std::forward<Args>(args)...))
    {
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            // Scheme
            hFunc(TEvYdbProxy::TEvMakeDirectoryRequest, Handle);
            hFunc(TEvYdbProxy::TEvRemoveDirectoryRequest, Handle);
            hFunc(TEvYdbProxy::TEvDescribePathRequest, Handle);
            hFunc(TEvYdbProxy::TEvListDirectoryRequest, Handle);
            hFunc(TEvYdbProxy::TEvModifyPermissionsRequest, Handle);
            // Secret
            hFunc(TEvYdbProxy::TEvDescribeSecretRequest, Handle);
            hFunc(TEvYdbProxy::TEvReadSecretRequest, Handle);
            // Table
            hFunc(TEvYdbProxy::TEvCreateTableRequest, Handle);
            hFunc(TEvYdbProxy::TEvDropTableRequest, Handle);
            hFunc(TEvYdbProxy::TEvAlterTableRequest, Handle);
            hFunc(TEvYdbProxy::TEvCopyTableRequest, Handle);
            hFunc(TEvYdbProxy::TEvCopyTablesRequest, Handle);
            hFunc(TEvYdbProxy::TEvRenameTablesRequest, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTableRequest, Handle);
            // Topic
            hFunc(TEvYdbProxy::TEvCreateTopicRequest, Handle);
            hFunc(TEvYdbProxy::TEvAlterTopicRequest, Handle);
            hFunc(TEvYdbProxy::TEvDropTopicRequest, Handle);
            hFunc(TEvYdbProxy::TEvDescribeTopicRequest, Handle);
            hFunc(TEvYdbProxy::TEvDescribeConsumerRequest, Handle);
            hFunc(TEvYdbProxy::TEvCreateTopicReaderRequest, Handle);
            hFunc(TEvYdbProxy::TEvCommitOffsetRequest, Handle);
            hFunc(TEvYdbProxy::TEvExportToS3Request, Handle);
            hFunc(TEvYdbProxy::TEvGetExportToS3OperationRequest, Handle);
            hFunc(TEvYdbProxy::TEvCancelOperationRequest, Handle);
            hFunc(TEvYdbProxy::TEvForgetOperationRequest, Handle);

        default:
            return StateBase(ev);
        }
    }

private:
    const TCommonClientSettings CommonSettings;
    THolder<TSchemeClient> SchemeClient;
    THolder<NYdb::NSecret::TSecretClient> SecretClient;
    THolder<TTableClient> TableClient;
    THolder<TTopicClient> TopicClient;
    THolder<TExportClient> ExportClient;
    THolder<TOperationClient> OperationClient;

}; // TYdbProxy

IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert) {
    return new TYdbProxy(endpoint, database, ssl, caCert);
}

IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert, const TString& token) {
    return new TYdbProxy(endpoint, database, ssl, caCert, token);
}

IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert, const TStaticCredentials& credentials) {
    return new TYdbProxy(endpoint, database, ssl, caCert, credentials);
}

IActor* CreateYdbProxy(const TString& endpoint, const TString& database, bool ssl, const TString& caCert, const TIamCredentials& credentials) {
    return new TYdbProxy(endpoint, database, ssl, caCert, credentials);
}

}

Y_DECLARE_OUT_SPEC(, NKikimr::NReplication::TEvYdbProxy::TReadTopicResult, o, x) {
    return x.Out(o);
}
