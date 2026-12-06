#include "client_session.h"
#include "session_state_handler.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/library/issue/yql_issue_message.h>

namespace NYdb::inline Dev::NQuery {

void TSession::TImpl::StartAsyncRead(TStreamProcessorPtr ptr, std::weak_ptr<ISessionClient> client,
    std::shared_ptr<TSafeTSessionImplHolder> holder)
{
    auto resp = std::make_shared<Ydb::Query::SessionState>();
    ptr->Read(resp.get(), [resp, ptr, client, holder](NYdbGrpc::TGrpcStatus grpcStatus) {
        auto action = HandleAttachSessionState(*resp, *holder, client.lock(), grpcStatus.GRpcStatusCode);
        if (action == EAttachStreamReadAction::Continue) {
            StartAsyncRead(ptr, client, holder);
        }
    });
}

TSession::TImpl::TImpl(TStreamProcessorPtr ptr, const std::string& sessionId, const std::string& endpoint,
                      std::weak_ptr<ISessionClient> client, std::shared_ptr<const TSessionNode> owner)
    : TKqpSessionCommon(sessionId, endpoint, true, std::move(owner))
    , StreamProcessor_(ptr)
    , SessionClient_(client)
    , SessionHolder(std::make_shared<TSafeTSessionImplHolder>(this))
{
    if (ptr) {
        MarkActive();
        SetNeedUpdateActiveCounter(true);
        StartAsyncRead(StreamProcessor_, SessionClient_, SessionHolder);
    } else {
        MarkBroken();
        SetNeedUpdateActiveCounter(true);
    }
}

std::shared_ptr<ISessionClient> TSession::TImpl::GetSessionClient() const {
    return SessionClient_.lock();
}

TSession::TImpl::~TImpl() {
    SessionHolder->Detach();
    if (StreamProcessor_) {
        StreamProcessor_->Cancel();
    }
}

void TSession::TImpl::MakeImplAsync(TStreamProcessorPtr ptr, std::shared_ptr<TAttachSessionArgs> args) {
    auto resp = std::make_shared<Ydb::Query::SessionState>();
    ptr->Read(resp.get(), [args, resp, ptr](NYdbGrpc::TGrpcStatus grpcStatus) mutable {
        if (grpcStatus.GRpcStatusCode != grpc::StatusCode::OK) {
            TStatus st(TPlainStatus(grpcStatus, args->Endpoint));
            args->Promise.SetValue(TCreateSessionResult(std::move(st), TSession(args->Client)));

        } else {
            if (resp->status() == Ydb::StatusIds::SUCCESS) {
                NYdb::TStatus st(TPlainStatus(grpcStatus, args->Endpoint));
                TSession::TImpl::NewSmartShared(ptr, std::move(args), st);

            } else {
                NYdb::NIssue::TIssues opIssues;
                NYdb::NIssue::IssuesFromMessage(resp->issues(), opIssues);
                TStatus st(static_cast<EStatus>(resp->status()), std::move(opIssues));
                args->Promise.SetValue(TCreateSessionResult(std::move(st), TSession(args->Client)));
            }
        }
    });
}

void TSession::TImpl::NewSmartShared(TStreamProcessorPtr ptr, std::shared_ptr<TAttachSessionArgs> args, NYdb::TStatus st) {
    auto* impl = new TSession::TImpl(ptr, args->SessionId, args->Endpoint, args->SessionClient, std::move(args->OwnerNode));
    TSession session(args->Client, impl);
    if (impl->IsOwnerRemoved()) {
        st = TStatus(TPlainStatus(EStatus::BAD_SESSION, "Session owner is absent from discovery"));
    }
    args->Promise.SetValue(TCreateSessionResult(std::move(st), std::move(session)));
}

}
