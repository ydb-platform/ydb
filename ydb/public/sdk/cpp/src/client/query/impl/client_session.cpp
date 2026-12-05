#include "client_session.h"
#include "session_state_handler.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/library/issue/yql_issue_message.h>
#include <mutex>

namespace NYdb::inline Dev::NQuery {

// A read callback can outlive the session. Pool eviction and callbacks run after this lock is released.
struct TSession::TImpl::TAttachReader {
    explicit TAttachReader(TImpl* session)
        : Session(session)
    {}

    std::mutex Mutex;
    TImpl* Session;
};

void TSession::TImpl::StartAsyncRead(TStreamProcessorPtr ptr, std::weak_ptr<ISessionClient> client,
    std::shared_ptr<TAttachReader> reader, bool shutdownReceived)
{
    auto resp = std::make_shared<Ydb::Query::SessionState>();
    ptr->Read(resp.get(), [resp, ptr, client, reader, shutdownReceived](NYdbGrpc::TGrpcStatus grpcStatus) {
        const bool reading = grpcStatus.GRpcStatusCode == grpc::StatusCode::OK;
        auto strongClient = client.lock();
        std::optional<TAttachSessionClose> close;
        {
            std::lock_guard guard(reader->Mutex);
            if (!reader->Session) {
                return;
            }
            if (!shutdownReceived || !reading) {
                close = PrepareAttachSessionClose(*resp, grpcStatus.GRpcStatusCode, reader->Session, strongClient.get());
            }
        }
        const bool keepReading = reading && !(close && close->IdleSession);
        if (close) {
            close->Complete(strongClient.get());
        }
        if (keepReading) {
            StartAsyncRead(ptr, client, reader, shutdownReceived || close.has_value());
        }
    });
}

TSession::TImpl::TImpl(TStreamProcessorPtr ptr, const std::string& sessionId, const std::string& endpoint,
                      std::weak_ptr<ISessionClient> client, std::shared_ptr<const TSessionNode> owner)
    : TKqpSessionCommon(sessionId, endpoint, true, std::move(owner))
    , StreamProcessor_(ptr)
    , SessionClient_(client)
    , AttachReader_(std::make_shared<TAttachReader>(this))
{
    if (ptr) {
        MarkActive();
        SetNeedUpdateActiveCounter(true);
        StartAsyncRead(StreamProcessor_, SessionClient_, AttachReader_);
    } else {
        MarkBroken();
        SetNeedUpdateActiveCounter(true);
    }
}

std::shared_ptr<ISessionClient> TSession::TImpl::GetSessionClient() const {
    return SessionClient_.lock();
}

TSession::TImpl::~TImpl() {
    {
        std::lock_guard guard(AttachReader_->Mutex);
        AttachReader_->Session = nullptr;
    }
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
    if (impl->IsAttachClosed()) {
        st = TStatus(TPlainStatus(EStatus::BAD_SESSION, "Session attach stream is closed"));
    } else if (impl->IsOwnerRemoved()) {
        st = TStatus(TPlainStatus(EStatus::BAD_SESSION, "Session node was removed from discovery"));
    }
    args->Promise.SetValue(TCreateSessionResult(std::move(st), std::move(session)));
}

}
