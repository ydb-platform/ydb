#pragma once

#include "session_client.h"

#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>

#include <util/datetime/base.h>
#include <util/system/spinlock.h>

#include <functional>

namespace NYdb::inline Dev {

////////////////////////////////////////////////////////////////////////////////
std::uint64_t GetNodeIdFromSession(const std::string& sessionId);

class TKqpSessionCommon;

class IServerCloseHandler {
public:
    virtual ~IServerCloseHandler() = default;
    // called when session should be closed by server signal
    virtual std::unique_ptr<TKqpSessionCommon> TakeClosedSession(const TKqpSessionCommon*) = 0;
};

class TKqpSessionCommon : public TEndpointObj {
public:
    TKqpSessionCommon(const std::string& sessionId, const std::string& endpoint,
        bool isOwnedBySessionPool, std::shared_ptr<const TSessionNode> owner = {});

    enum EState {
        S_STANDALONE,
        S_IDLE,
        S_BROKEN,
        S_ACTIVE,
        S_CLOSING
    };

public:
    ~TKqpSessionCommon();

    const std::string& GetId() const;
    const std::string& GetEndpoint() const;
    const TEndpointKey& GetEndpointKey() const;
    void SetOwnerNode(std::shared_ptr<const TSessionNode> node) { OwnerNode_ = std::move(node); }
    const std::shared_ptr<const TSessionNode>& GetOwnerNode() const { return OwnerNode_; }
    bool IsOwnerRemoved() const { return OwnerNode_ && OwnerNode_->Removed.load(); }
    bool MarkBroken();
    // Returns true for the first close request; idle sessions keep S_IDLE until pool removal.
    bool MarkAsClosing();
    bool RequestClose(bool attachClosed);
    bool IsAttachClosed() const;
    bool MarkActive();
    bool TrySetPoolState(EState state);
    bool IsOwnedBySessionPool() const;
    EState GetState() const;
    void SetNeedUpdateActiveCounter(bool flag);
    bool NeedUpdateActiveCounter() const;
    virtual std::shared_ptr<ISessionClient> GetSessionClient() const { return {}; }
    void InvalidateQueryInCache(const std::string& key);
    void InvalidateQueryCache();
    void ScheduleTimeToTouch(TDuration interval, bool updateTimeInPast);
    void ScheduleTimeToTouchFast(TDuration interval, bool updateTimeInPast);
    TInstant GetTimeToTouchFast() const;
    TInstant GetTimeInPastFast() const;

    static std::function<void(TKqpSessionCommon*)> GetSmartDeleter(std::shared_ptr<ISessionClient> client);

    // Shoult be called under session pool lock
    void UpdateServerCloseHandler(IServerCloseHandler*);

    std::unique_ptr<TKqpSessionCommon> TakeFromPoolOnClose();

public:
    std::optional<TDeadline> PropagatedDeadline_;

protected:
    mutable TAdaptiveLock Lock_;

private:
    const std::string SessionId_;
    const TEndpointKey EndpointKey_;
    std::shared_ptr<const TSessionNode> OwnerNode_;
    const bool IsOwnedBySessionPool_;

    EState State_;
    enum class ECloseRequest : std::uint8_t { None, Graceful, AttachClosed };
    std::atomic<ECloseRequest> CloseRequest_ = ECloseRequest::None;
    // This time is used during async close session handling which does not lock the session
    // so we need to be able to read this value atomicaly
    std::atomic<TInstant> TimeToTouch_;
    TInstant TimeInPast_;

    std::atomic<IServerCloseHandler*> CloseHandler_;
    // Whether deletion releases an active slot. The pool and session locks synchronize handoffs.
    std::atomic<bool> NeedUpdateActiveCounter_;
};

} // namespace NYdb
