#include "build_coro.h"

#include <ydb/core/scheme_object_events/events/events.h>
#include <ydb/core/scheme_object_events/external/coro/coro_context.h>

#include <ydb/library/actors/core/actor_coroutine.h>

#include <util/system/yassert.h>

namespace NKikimr::NSchemeObjectEvents {

namespace {

class TBuildEventCoroImpl final : public TCoroActorBase {
public:
    TBuildEventCoroImpl(
        const NActors::TActorId& replyTo,
        TSchemeTxCompletion completion,
        std::shared_ptr<const TPublishDispatcher> dispatcher,
        TRetryPolicy retryPolicy)
        : TCoroActorBase(retryPolicy)
        , ReplyTo(replyTo)
        , Completion(std::move(completion))
        , Dispatcher(std::move(dispatcher))
    {
        Y_ABORT_UNLESS(Dispatcher != nullptr);
    }

protected:
    void ExecuteCoro(TCoroContext& context) override {
        TBuildResult result = Dispatcher->BuildEvent(Completion, context);
        SendActorEvent(
            ReplyTo,
            MakeHolder<TEvSchemeObjectEvents::TEvBuildEventResult>(Completion.SeqNo, std::move(result)));
    }

private:
    NActors::TActorId ReplyTo;
    TSchemeTxCompletion Completion;
    std::shared_ptr<const TPublishDispatcher> Dispatcher;
};

}

NActors::IActor* CreateBuildEventActor(
    const NActors::TActorId& replyTo,
    TSchemeTxCompletion completion,
    std::shared_ptr<const TPublishDispatcher> dispatcher,
    TRetryPolicy retryPolicy)
{
    return new NActors::TActorCoro(
        MakeHolder<TBuildEventCoroImpl>(
            replyTo,
            std::move(completion),
            std::move(dispatcher),
            retryPolicy));
}

}
