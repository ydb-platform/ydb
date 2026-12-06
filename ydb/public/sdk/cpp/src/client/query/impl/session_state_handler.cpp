#include "session_state_handler.h"

#include <ydb/public/sdk/cpp/src/client/impl/session/session_pool.h>

#include <grpcpp/support/status.h>

namespace NYdb::inline Dev::NQuery {

EAttachStreamReadAction HandleAttachSessionState(
    const Ydb::Query::SessionState& state,
    TSafeTSessionImplHolder& holder,
    const std::shared_ptr<ISessionClient>& client,
    int grpcStatus)
{
    using namespace NSessionPool::NSessionCloseCommands;
    std::unique_lock guard(holder.Mutex);
    auto* session = holder.Session;
    if (!session) {
        return EAttachStreamReadAction::Stop;
    }
    const bool terminal = grpcStatus != grpc::StatusCode::OK;
    if (terminal || state.has_session_shutdown() || state.has_node_shutdown()) {
        const auto& shutdown = state.has_node_shutdown() ? NodeShutdown : SessionShutdown;
        const auto& closeCommand = !terminal ? shutdown
            : grpcStatus == grpc::StatusCode::OUT_OF_RANGE ? AttachClosed : TransportError;
        const auto nodeId = &closeCommand == &NodeShutdown ? session->GetEndpointKey().GetNodeId() : 0;
        bool recordClose = !terminal && session->MarkAsClosing() && session->IsOwnedBySessionPool();
        auto idle = client ? session->TakeFromPoolOnClose() : nullptr;
        guard.unlock();

        if (nodeId != 0 && client) {
            client->PessimizeNode(nodeId);
        }
        if (idle) {
            recordClose |= terminal && idle->MarkBroken();
            client->DeleteSession(idle.release());
        }
        if (recordClose && client) {
            client->RecordSessionClosed(closeCommand.Reason);
        }
        return EAttachStreamReadAction::Stop;
    }

    return EAttachStreamReadAction::Continue;
}

}
