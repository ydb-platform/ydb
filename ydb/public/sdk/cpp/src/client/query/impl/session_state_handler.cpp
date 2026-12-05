#include "session_state_handler.h"

#include <ydb/public/sdk/cpp/src/client/impl/session/session_pool.h>

#include <grpcpp/support/status.h>

namespace NYdb::inline Dev::NQuery {

std::optional<TAttachSessionClose> PrepareAttachSessionClose(const Ydb::Query::SessionState& state,
    int grpcStatus, TKqpSessionCommon* session, ISessionClient* client)
{
    using namespace NSessionPool::NSessionCloseCommands;
    const bool attachClosed = grpcStatus != grpc::StatusCode::OK;
    TAttachSessionClose close;
    if (attachClosed) {
        close.Reason = grpcStatus == grpc::StatusCode::OUT_OF_RANGE ? AttachClosed.Reason : TransportError.Reason;
    } else if (state.has_node_shutdown()) {
        close.Reason = NodeShutdown.Reason;
        close.NodeToPessimize = session ? session->GetEndpointKey().GetNodeId() : 0;
    } else if (state.has_session_shutdown()) {
        close.Reason = SessionShutdown.Reason;
    } else {
        return {};
    }
    if (session) {
        close.RecordClose = session->RequestClose(attachClosed) && session->IsOwnedBySessionPool();
        if (client) {
            close.IdleSession = session->TakeFromPoolOnClose();
        }
    }
    return close;
}

void TAttachSessionClose::Complete(ISessionClient* client) {
    if (client) {
        if (NodeToPessimize) {
            client->PessimizeNode(NodeToPessimize);
        }
        if (IdleSession) {
            client->DeleteSession(IdleSession.release());
        }
        if (RecordClose) {
            client->RecordSessionClosed(Reason);
        }
    }
}

}
