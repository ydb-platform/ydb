#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/session/kqp_session_common.h>

#include <ydb/public/api/protos/ydb_query.pb.h>

#include <memory>
#include <mutex>

namespace NYdb::inline Dev::NQuery {

enum class EAttachStreamReadAction {
    Continue,
    Stop,
};

// Shared with outstanding reads after the session is destroyed.
class TSafeTSessionImplHolder {
public:
    explicit TSafeTSessionImplHolder(TKqpSessionCommon* session) : Session(session) {}
    void Detach() {
        std::lock_guard guard(Mutex);
        Session = nullptr;
    }
    std::mutex Mutex;
    TKqpSessionCommon* Session;
};

EAttachStreamReadAction HandleAttachSessionState(
    const Ydb::Query::SessionState& state,
    TSafeTSessionImplHolder& holder,
    const std::shared_ptr<ISessionClient>& client,
    int grpcStatus);

}
