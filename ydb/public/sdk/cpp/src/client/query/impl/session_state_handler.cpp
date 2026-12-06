#include "session_state_handler.h"

#include <ydb/public/sdk/cpp/src/client/impl/session/session_pool.h>

#include <grpcpp/support/status.h>

namespace NYdb::inline Dev::NQuery {

EAttachStreamReadAction HandleAttachSessionState(
    const Ydb::Query::SessionState& state,
    TKqpSessionCommon* session,
    const std::shared_ptr<ISessionClient>& client,
    int grpcStatus, std::unique_lock<std::mutex> sessionGuard)
{
    using namespace NSessionPool::NSessionCloseCommands;
    const bool attachClosed = grpcStatus != grpc::StatusCode::OK;
    const auto* closeCommand = &SessionShutdown;
    if (attachClosed) {
        closeCommand = grpcStatus == grpc::StatusCode::OUT_OF_RANGE ? &AttachClosed : &TransportError;
    } else if (state.has_node_shutdown()) {
        closeCommand = &NodeShutdown;
    } else if (!state.has_session_shutdown()) {
        return EAttachStreamReadAction::Continue;
    }
    if (!session) {
        return EAttachStreamReadAction::Stop;
    }

    const auto nodeId = closeCommand == &NodeShutdown ? session->GetEndpointKey().GetNodeId() : 0;
    const bool recordClose = session->RequestClose(attachClosed) && session->IsOwnedBySessionPool();
    auto idle = client ? session->TakeFromPoolOnClose() : nullptr;
    sessionGuard.unlock();

    const bool awaitClose = !attachClosed && !idle;
    if (nodeId && client) {
        client->PessimizeNode(nodeId);
    }
    if (idle) {
        client->DeleteSession(idle.release());
    }
    if (recordClose && client) {
        client->RecordSessionClosed(closeCommand->Reason);
    }
    return awaitClose ? EAttachStreamReadAction::AwaitClose : EAttachStreamReadAction::Stop;
}

}
