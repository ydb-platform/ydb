#pragma once
#include <ydb/core/ymq/actor/cfg/defs.h>

#include <ydb/core/protos/msgbus.pb.h>
#include <ydb/library/actors/core/actor.h>

namespace NKikimr::NSQS {

class IReplyCallback {
public:
    virtual ~IReplyCallback() = default;

    virtual void DoSendReply(const NKikimrClient::TSqsResponse& resp) = 0;
    virtual void OnIamAuthSuccess() {}
};

class IPingReplyCallback {
public:
    virtual ~IPingReplyCallback() = default;

    virtual void DoSendReply() = 0;
};

// Create actor that would process request.
// Can be called outside of the actor system, so the constructors of the actors must not use the config.
IActor* CreateActionActor(const NKikimrClient::TSqsRequest& req, THolder<IReplyCallback> cb);

IActor* CreatePingActor(THolder<IPingReplyCallback> cb, const TString& requestId);

} // namespace NKikimr::NSQS
