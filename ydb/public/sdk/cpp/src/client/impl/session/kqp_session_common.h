#pragma once

#include "session_client.h"

#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>

#include <util/datetime/base.h>
#include <util/generic/intrlist.h>
#include <util/system/spinlock.h>

#include <functional>
#include <map>
#include <memory>

namespace NYdb::inline Dev {

////////////////////////////////////////////////////////////////////////////////
std::uint64_t GetNodeIdFromSession(const std::string& sessionId);

class TKqpSessionCommon;
namespace NSessionPool {
class TSessionPool;
}

class IServerCloseHandler {
public:
    virtual ~IServerCloseHandler() = default;
    // called when session should be closed by server signal
    virtual void OnCloseSession(const TKqpSessionCommon*, std::shared_ptr<ISessionClient>,
        std::string_view) = 0;
};

class TKqpSessionCommon : public TEndpointObj {
public:
    TKqpSessionCommon(const std::string& sessionId, const std::string& endpoint,
        bool isOwnedBySessionPool, std::shared_ptr<const NYdbGrpc::TChannelLifetime> attachChannel = {});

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
    bool MarkBroken();
    // Returns true for the first close request; idle sessions keep S_IDLE until pool removal.
    bool MarkAsClosing();
    bool MarkActive();
    bool MarkIdle();
    bool CanReturnToPool() const;
    bool IsOwnedBySessionPool() const;
    bool DropIfOwnerMissing(const TEndpointElectorSafe* endpoints);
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

    // Called asynchronously from grpc thread.
    void CloseFromServer(std::weak_ptr<ISessionClient> client, std::string_view reason) noexcept;

public:
    std::optional<TDeadline> PropagatedDeadline_;

protected:
    mutable TAdaptiveLock Lock_;
    std::uint64_t PoolOwnerNodeId_ = 0; // Set before the session is handed to the pool.

private:
    friend class NSessionPool::TSessionPool;
    using TIdleSessions = std::multimap<TInstant, std::unique_ptr<TKqpSessionCommon>>;
    // Both the position and the list link are protected by the owning session pool's mutex.
    struct TIdleEntry : TIntrusiveListItem<TIdleEntry> {
        TIdleSessions::iterator Position;
    } IdleEntry_;

    const std::string SessionId_;
    const TEndpointKey EndpointKey_;
    std::atomic<bool> IsOwnedBySessionPool_;

    EState State_;
    bool CloseRequested_ = false;
    // The pool reads the scheduled touch time without taking the session lock.
    std::atomic<TInstant> TimeToTouch_;
    TInstant TimeInPast_;

    std::atomic<IServerCloseHandler*> CloseHandler_;
    // Indicate session was in active state, but state was changed
    // (need to decrement active session counter)
    // TODO: suboptimal because need lock for atomic change from interceptor
    // Rewrite with bit field
    std::atomic<bool> NeedUpdateActiveCounter_;
};

} // namespace NYdb
