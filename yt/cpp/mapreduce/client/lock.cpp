#include "lock.h"

#include "yt_poller.h"

#include <yt/cpp/mapreduce/common/retry_lib.h>

#include <yt/cpp/mapreduce/http/retry_request.h>

#include <yt/cpp/mapreduce/interface/raw_batch_request.h>

#include <util/string/builder.h>

namespace NYT {
namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

class TLockPollerItem
    : public IYtPollerItem
{
public:
    TLockPollerItem(const TLockId& lockId, ::NThreading::TPromise<void> acquired)
        : LockStateYPath_("#" + GetGuidAsString(lockId) + "/@state")
        , Acquired_(acquired)
    { }

    void PrepareRequest(IRawBatchRequest* batchRequest) override
    {
        LockState_ = batchRequest->Get(TTransactionId(), LockStateYPath_, TGetOptions());
    }

    EStatus OnRequestExecuted() override
    {
        try {
            const auto& state = LockState_.GetValue().AsString();
            if (state == "acquired") {
                Acquired_.SetValue();
                return PollBreak;
            }
        } catch (const TErrorResponse& e) {
            if (!IsRetriable(e)) {
                Acquired_.SetException(std::current_exception());
                return PollBreak;
            }
        } catch (const std::exception& e) {
            if (!IsRetriable(e)) {
                Acquired_.SetException(std::current_exception());
                return PollBreak;
            }
        }
        return PollContinue;
    }

    void OnItemDiscarded() override
    {
        Acquired_.SetException(std::make_exception_ptr(yexception() << "Operation cancelled"));
    }

private:
    const TString LockStateYPath_;
    ::NThreading::TPromise<void> Acquired_;

    ::NThreading::TFuture<TNode> LockState_;
};

////////////////////////////////////////////////////////////////////////////////

TLock::TLock(TRawLockResult lockResult, TClientPtr client, bool waitable)
    : LockResult_(std::move(lockResult))
    , Client_(std::move(client))
{
    if (!waitable) {
        Acquired_ = ::NThreading::MakeFuture();
    }
}

const TLockId& TLock::GetId() const
{
    return LockResult_.LockId;
}

TNodeId TLock::GetLockedNodeId() const
{
    if (LockResult_.NodeId) {
        return LockResult_.NodeId;
    }

    auto nodeIdNode = Client_->Get(
        ::TStringBuilder() << '#' << GetGuidAsString(LockResult_.LockId) << "/@node_id",
        TGetOptions());
    return GetGuid(nodeIdNode.AsString());
}

const ::NThreading::TFuture<void>& TLock::GetAcquiredFuture() const
{
    if (!Acquired_) {
        auto promise = ::NThreading::NewPromise<void>();
        Client_->GetYtPoller().Watch(::MakeIntrusive<TLockPollerItem>(LockResult_.LockId, promise));
        Acquired_ = promise.GetFuture();
    }
    return *Acquired_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail
} // namespace NYT
