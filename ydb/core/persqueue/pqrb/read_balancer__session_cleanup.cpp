#include "read_balancer__session_cleanup.h"
#include "read_balancer__mlp_balancing.h"

#include <library/cpp/time_provider/monotonic.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NPQ::NBalancing {

TSessionCleanup::TSessionCleanup(TConsumer& consumer, std::unique_ptr<TSession> session)
    : Consumer(consumer)
    , Session(std::move(session))
    , DiscardConsumer(consumer.Sessions.empty())
    , PartitionIt(Session->Partitions.begin())
    , FamilyIt(Session->Families.begin())
{
}

const TString& TSessionCleanup::GetConsumerName() const {
    return Consumer.ConsumerName;
}

bool TSessionCleanup::Continue(const TActorContext& ctx) {
    const auto deadline = TMonotonic::Now() + TDuration::MilliSeconds(1);
    for (size_t work = 0; work < BatchSize && Phase != EPhase::Done; ++work) {
        Step(ctx);
        if (TMonotonic::Now() >= deadline) {
            break;
        }
    }
    return Phase == EPhase::Done;
}

void TSessionCleanup::Step(const TActorContext& ctx) {
    switch (Phase) {
        case EPhase::PartitionIndex: {
            if (PartitionIt == Session->Partitions.end()) {
                Phase = EPhase::SpecialFamilies;
                break;
            }
            auto it = Consumer.SessionsByPartition.find(*PartitionIt++);
            if (it != Consumer.SessionsByPartition.end()) {
                it->second.erase(Session->Pipe);
                if (it->second.empty()) {
                    Consumer.SessionsByPartition.erase(it);
                }
            }
            break;
        }
        case EPhase::SpecialFamilies: {
            if (Session->SpecialFamilies.empty()) {
                if (DiscardConsumer) {
                    // Taken here, not in the constructor: an insert may rehash.
                    DestroyFamilyIt = Consumer.Families.begin();
                    Phase = EPhase::DestroyFamilies;
                } else {
                    Phase = EPhase::StopReading;
                }
                break;
            }
            auto* family = Session->SpecialFamilies.begin()->second;
            family->RemoveSpecialSession(*Session);
            break;
        }
        case EPhase::StopReading: {
            if (FamilyIt == Session->Families.end()) {
                Phase = EPhase::Descendants;
                break;
            }
            const auto& partitions = FamilyIt->second->Partitions;
            if (NextPartition == partitions.size()) {
                ++FamilyIt;
                NextPartition = 0;
                break;
            }
            const auto id = partitions[NextPartition++];
            auto* partition = Consumer.GetPartition(id);
            if (partition && partition->StopReading()) {
                const auto* node = Consumer.GetPartitionGraph().GetPartition(id);
                if (node && Visited.insert(id).second) {
                    // The parent itself belongs to the disconnected session;
                    // only descendants belonging to other sessions are released.
                    GraphQueue.push_back({node, 0, true});
                }
            }
            break;
        }
        case EPhase::Descendants:
            if (GraphQueue.empty()) {
                Phase = EPhase::ResetFamilies;
            } else {
                VisitDescendants(ctx);
            }
            break;
        case EPhase::ResetFamilies:
            if (Session->Families.empty()) {
                Phase = EPhase::Done;
            } else {
                ResetFamily(*Session->Families.begin()->second, ctx);
            }
            break;
        case EPhase::DestroyFamilies:
            if (DestroyFamilyIt == Consumer.Families.end()) {
                DestroyPartitionIt = Consumer.Partitions.begin();
                Phase = EPhase::DestroyPartitions;
            } else {
                auto* family = (DestroyFamilyIt++)->second.get();
                family->Destroy(ctx);
            }
            break;
        case EPhase::DestroyPartitions:
            if (DestroyPartitionIt == Consumer.Partitions.end()) {
                Phase = EPhase::Done;
            } else {
                Consumer.Partitions.erase(DestroyPartitionIt++);
            }
            break;
        case EPhase::Done:
            break;
    }
}

void TSessionCleanup::VisitDescendants(const TActorContext& ctx) {
    auto& cursor = GraphQueue.front();
    if (!cursor.Entered) {
        cursor.Entered = true;
        auto* family = Consumer.FindFamily(cursor.Node->Id);
        if (family && family->Session != Session.get()) {
            Consumer.DestroyFamily(family, ctx);
        }
    } else if (cursor.NextChild < cursor.Node->DirectChildren.size()) {
        auto* child = cursor.Node->DirectChildren[cursor.NextChild++];
        if (Visited.insert(child->Id).second) {
            GraphQueue.push_back({child});
        }
    } else {
        GraphQueue.pop_front();
    }
}

void TSessionCleanup::ResetFamily(TPartitionFamily& family, const TActorContext& ctx) {
    const auto id = family.Id;
    const auto roots = family.RootPartitions;
    auto targetStatus = family.TargetStatus;
    if (AnyOf(roots, [&](ui32 root) { return !Consumer.IsReadable(root); })
            || !family.CanAttach(family.WantedPartitions)) {
        targetStatus = TPartitionFamily::ETargetStatus::Destroy;
    }
    // Reset can merge and delete the family. Never dereference it afterwards.
    if (family.Reset(targetStatus, ctx)) {
        auto it = Consumer.Families.find(id);
        if (it != Consumer.Families.end()) {
            Consumer.UnreadableFamilies[id] = it->second.get();
            Consumer.FamiliesRequireBalancing.erase(id);
        }
    } else {
        for (auto root : roots) {
            if (Consumer.IsReadable(root) && !Consumer.FindFamily(root)) {
                Consumer.CreateFamily({root}, ctx);
            }
        }
    }
}

TBalancer::~TBalancer() = default;

bool TBalancer::DeferEvent(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) {
    if (!SessionCleanup && DeferredActions.empty()) {
        return false;
    }
    switch (ev->GetTypeRewrite()) {
        case TEvPQ::TEvReadingPartitionStatusRequest::EventType:
            // MLP state is unrelated to read sessions: apply it now, defer only balancing.
            TopicActor.MLPBalancer->Handle(
                *reinterpret_cast<TEvPQ::TEvReadingPartitionStatusRequest::TPtr*>(&ev), ctx);
            DeferredActions.emplace_back(std::move(ev));
            return true;
        case TEvPersQueue::TEvUpdateBalancerConfig::EventType:
        case TEvPersQueue::TEvRegisterReadSession::EventType:
        case TEvTabletPipe::TEvServerConnected::EventType:
        case TEvTabletPipe::TEvServerDisconnected::EventType:
        case TEvPersQueue::TEvPartitionReleased::EventType:
        case TEvPersQueue::TEvReadingPartitionStartedRequest::EventType:
        case TEvPersQueue::TEvReadingPartitionFinishedRequest::EventType:
        case TEvPQ::TEvWakeupReleasePartition::EventType:
        case TEvPQ::TEvBalanceConsumer::EventType:
            DeferredActions.emplace_back(std::move(ev));
            return true;
        default:
            return false;
    }
}

void TBalancer::ScheduleContinuation(const TActorContext& ctx) {
    if (!ContinuationScheduled) {
        ContinuationScheduled = true;
        ctx.Send(TopicActor.SelfId(), new TEvPQ::TEvContinueReadSessionCleanup());
    }
}

void TBalancer::ContinueSessionCleanup(const TActorContext& ctx) {
    ContinuationScheduled = false;
    if (SessionCleanup) {
        if (!SessionCleanup->Continue(ctx)) {
            ScheduleContinuation(ctx);
            return;
        }
        const auto consumerName = SessionCleanup->GetConsumerName();
        const bool discard = SessionCleanup->DiscardsConsumer();
        SessionCleanup.reset();
        auto* consumer = GetConsumer(consumerName);
        Y_ENSURE(consumer && consumer->Sessions.empty() == discard);
        if (discard) {
            Notify(consumerName, NKikimrPQ::TEvBalancingSubscribeNotify::FREE, ctx);
            Consumers.erase(consumerName);
        } else {
            consumer->ScheduleBalance(ctx);
        }
    }

    // Replay in arrival order under the same budget, until a replay starts a new cleanup.
    const auto deadline = TMonotonic::Now() + TDuration::MilliSeconds(1);
    for (size_t done = 0; !SessionCleanup && !DeferredActions.empty() && done < TSessionCleanup::BatchSize; ++done) {
        auto action = std::move(DeferredActions.front());
        DeferredActions.pop_front();
        if (auto* ev = std::get_if<TAutoPtr<IEventHandle>>(&action)) {
            if ((*ev)->GetTypeRewrite() == TEvPQ::TEvReadingPartitionStatusRequest::EventType) {
                Handle(*reinterpret_cast<TEvPQ::TEvReadingPartitionStatusRequest::TPtr*>(ev), ctx);
            } else {
                TopicActor.ProcessWorkEvent(*ev, ctx);
            }
        } else {
            ApplyPendingStats(std::get<TPendingUpdates>(action), ctx);
        }
        if (TMonotonic::Now() >= deadline) {
            break;
        }
    }
    if (SessionCleanup || !DeferredActions.empty()) {
        ScheduleContinuation(ctx);
    }
}

} // namespace NKikimr::NPQ::NBalancing
