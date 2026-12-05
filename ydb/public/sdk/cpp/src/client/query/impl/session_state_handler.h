#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/session/kqp_session_common.h>

#include <ydb/public/api/protos/ydb_query.pb.h>

#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>

namespace NYdb::inline Dev::NQuery {

struct TAttachSessionClose {
    std::string_view Reason;
    std::uint64_t NodeToPessimize = 0;
    bool RecordClose = false;
    std::unique_ptr<TKqpSessionCommon> IdleSession;

    void Complete(ISessionClient* client);
};

std::optional<TAttachSessionClose> PrepareAttachSessionClose(const Ydb::Query::SessionState& state,
    int grpcStatus, TKqpSessionCommon* session, ISessionClient* client);

}
