#include "endpoints.h"

#include <library/cpp/monlib/metrics/metric_registry.h>
#include <util/random/random.h>

#include <algorithm>
#include <deque>
#include <limits>
#include <set>
#include <unordered_set>

namespace NYdb::inline Dev {

class TEndpointElectorSafe::TObjRegistry : public IObjRegistryHandle {
public:
    TObjRegistry(const std::uint64_t& nodeId)
        : NodeId_(nodeId)
    {}

    bool Add(TEndpointObj* obj) {
        std::unique_lock lock(Mutex_);
        return Objs_.insert(obj).second;
    }

    void Remove(TEndpointObj* obj) {
        std::unique_lock lock(Mutex_);
        Y_ABORT_UNLESS(Objs_.find(obj) != Objs_.end());
        Objs_.erase(obj);
    }

    void NotifyEndpointRemoved() {
        std::shared_lock lock(Mutex_);
        for (auto obj : Objs_) {
            obj->OnEndpointRemoved();
        }
    }

    size_t Size() const override {
        std::shared_lock lock(Mutex_);
        return Objs_.size();
    }

    std::uint64_t GetNodeId() const {
        return NodeId_;
    }

private:
    std::set<TEndpointObj*> Objs_;
    std::uint64_t NodeId_;

    mutable std::shared_mutex Mutex_;
};

////////////////////////////////////////////////////////////////////////////////

constexpr std::int32_t PessimizedPriority = std::numeric_limits<std::int32_t>::max();

static size_t SortByPriority(std::vector<TEndpointRecord*>& records) {
    std::ranges::sort(records, {}, &TEndpointRecord::Priority);
    if (records.empty()) {
        return 0;
    }
    return std::ranges::upper_bound(records, records.front()->Priority, {}, &TEndpointRecord::Priority) - records.begin();
}

struct TSessionNodeSnapshot::TNodes {
    using TOwner = std::shared_ptr<TSessionNode>;
    using TAddresses = std::unordered_map<std::string, TOwner>;

    struct TOriginalNode {
        TOwner Owner;
        bool Listed;
    };
    struct TChanges {
        std::weak_ptr<const TNodes> Snapshot;
        TAddresses Addresses;
        std::unordered_map<uint64_t, TOriginalNode> Nodes;
    };
    struct TState {
        struct TListed {
            TOwner Owner;
            size_t Addresses = 0;
        };
        std::shared_mutex Mutex;
        TAddresses Addresses;
        std::unordered_map<uint64_t, TListed> Listed;
        std::unordered_map<uint64_t, std::weak_ptr<TSessionNode>> Unlisted;
        std::deque<TChanges> Changes;
        uint64_t NextChange = 0;
    };

    std::shared_ptr<TState> State;
    uint64_t FirstChange;

    template<class TKey, class TValue>
    const TValue* FindChange(const TKey& key, std::unordered_map<TKey, TValue> TChanges::* field) const {
        const auto first = State->NextChange - State->Changes.size();
        for (auto index = FirstChange; index < State->NextChange; ++index) {
            const auto& values = State->Changes[index - first].*field;
            if (auto it = values.find(key); it != values.end()) {
                return &it->second;
            }
        }
        return nullptr;
    }

    TOwner Find(const TEndpointKey& key) const {
        const auto* original = key.NodeId ? FindChange(key.NodeId, &TChanges::Nodes) : nullptr;
        if (original && original->Listed) {
            return original->Owner;
        }
        if (!original) {
            if (auto it = State->Listed.find(key.NodeId); it != State->Listed.end()) {
                return it->second.Owner;
            }
        }
        const auto* address = FindChange(key.Endpoint, &TChanges::Addresses);
        if (!address) {
            if (auto it = State->Addresses.find(key.Endpoint); it != State->Addresses.end()) {
                address = &it->second;
            }
        }
        if (address && *address && (!key.NodeId || !(*address)->Id)) {
            return *address;
        }
        // A proxy may have selected an unlisted node that joined and left before its reply.
        return original ? original->Owner : nullptr;
    }
};

std::shared_ptr<const TSessionNode> TSessionNodeSnapshot::Find(const TEndpointKey& owner) const {
    if (!Nodes_) {
        return {};
    }
    auto& state = *Nodes_->State;
    {
        std::shared_lock guard(state.Mutex);
        if (auto node = Nodes_->Find(owner); node || !owner.NodeId) {
            return node;
        }
    }
    std::unique_lock guard(state.Mutex);
    if (auto node = Nodes_->Find(owner)) {
        return node;
    }
    auto& weak = state.Unlisted[owner.NodeId];
    auto node = weak.lock();
    if (!node) {
        weak = node = std::make_shared<TSessionNode>(owner.NodeId);
    }
    return node;
}

bool TSessionNodeSnapshot::Update(const std::vector<TEndpointRecord*>& records, bool topologyChanged,
                                  const std::vector<std::string>& removed) {
    auto state = Nodes_ ? Nodes_->State : std::make_shared<TNodes::TState>();
    std::unique_lock guard(state->Mutex);
    std::erase_if(state->Unlisted, [](const auto& entry) { return entry.second.expired(); });
    while (!state->Changes.empty() && state->Changes.front().Snapshot.expired()) {
        state->Changes.pop_front();
    }
    if (!topologyChanged) {
        return false;
    }
    if (Nodes_ && Nodes_.use_count() > 1) {
        state->Changes.push_back({Nodes_, {}, {}});
        ++state->NextChange;
    }
    // Consecutive refreshes can share a delta until another snapshot is captured.
    auto* changes = state->Changes.empty() ? nullptr : &state->Changes.back();

    bool retired = false;
    std::vector<uint64_t> lostAddresses;
    const auto replace = [&](const std::string& address, TNodes::TOwner& previous, TNodes::TOwner next) {
        if (changes) {
            changes->Addresses.try_emplace(address, previous);
        }
        if (previous && !previous->Id) {
            previous->Removed.store(true);
            retired = true;
        } else if (previous && !--state->Listed.at(previous->Id).Addresses) {
            lostAddresses.emplace_back(previous->Id);
        }
        previous = std::move(next);
    };
    for (const auto* record : records) {
        auto& current = state->Addresses[record->Endpoint];
        if (current && current->Id == record->NodeId) {
            continue;
        }
        if (!record->NodeId) {
            replace(record->Endpoint, current, std::make_shared<TSessionNode>(0));
            continue;
        }
        auto [it, added] = state->Listed.try_emplace(record->NodeId);
        auto& listed = it->second;
        if (added) {
            if (auto prior = state->Unlisted.extract(record->NodeId)) {
                listed.Owner = prior.mapped().lock();
            }
            if (!listed.Owner) {
                listed.Owner = std::make_shared<TSessionNode>(record->NodeId);
            }
            if (changes) {
                changes->Nodes.try_emplace(record->NodeId, listed.Owner, false);
            }
        }
        ++listed.Addresses;
        replace(record->Endpoint, current, listed.Owner);
    }
    for (const auto& address : removed) {
        auto entry = state->Addresses.extract(address);
        replace(address, entry.mapped(), {});
    }
    for (auto id : lostAddresses) {
        auto it = state->Listed.find(id);
        if (it != state->Listed.end() && !it->second.Addresses) {
            auto owner = std::move(it->second.Owner);
            owner->Removed.store(true);
            retired = true;
            if (changes) {
                changes->Nodes.try_emplace(id, std::move(owner), true);
            }
            state->Listed.erase(it);
        }
    }
    Nodes_ = std::make_shared<TNodes>(state, state->NextChange);
    return retired;
}

void TEndpointElectorSafe::ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer) {
    std::unique_lock guard(Mutex_);
    std::erase_if(NodeObservers_, [](const auto& weak) { return weak.expired(); });
    NodeObservers_.push_back(std::move(observer));
}

std::vector<std::string> TEndpointElectorSafe::SetNewState(std::vector<TEndpointRecord> records,
        std::function<void(const std::vector<std::string>&)> onRemoved) {
    decltype(KnownEndpoints_) addresses;
    std::vector<TEndpointRecord*> order;
    addresses.reserve(records.size());
    order.reserve(records.size());
    for (auto& record : records) {
        // Keep the first record for each address. Accepted slots stay in place for the indexes.
        auto& slot = records[order.size()];
        if (&slot != &record) {
            slot = std::move(record);
        }
        if (addresses.emplace(slot.Endpoint, &slot).second) {
            order.push_back(&slot);
        }
    }
    records.resize(order.size());
    const auto bestCount = SortByPriority(order);

    std::vector<std::string> removed;
    std::vector<std::shared_ptr<TObjRegistry>> notifyRemoved;
    std::vector<std::shared_ptr<INodeRemovalObserver>> observers;
    {
        std::unique_lock guard(Mutex_);
        std::unordered_set<uint64_t> lostNodes;
        for (const auto* old : PriorityOrder_) {
            auto it = addresses.find(old->Endpoint);
            if (it == addresses.end()) {
                removed.push_back(old->Endpoint);
            } else if (old->NodeId == it->second->NodeId) {
                continue;
            }
            lostNodes.insert(old->NodeId);
        }

        const bool topologyChanged = KnownEndpoints_.size() != addresses.size() || !lostNodes.empty();
        if (topologyChanged) {
            decltype(KnownEndpointsByNodeId_) added;
            for (const auto* record : order) {
                lostNodes.erase(record->NodeId);
                if (!KnownEndpointsByNodeId_.contains(record->NodeId)) {
                    added.try_emplace(record->NodeId);
                }
            }
            for (auto id : lostNodes) {
                for (const auto& [tag, registry] : KnownEndpointsByNodeId_.at(id).TaggedObjs) {
                    notifyRemoved.push_back(registry);
                }
            }
            // Allocate any new nodes before replacing pointers into the published record vector.
            if (!added.empty()) {
                KnownEndpointsByNodeId_.reserve(KnownEndpointsByNodeId_.size() + added.size());
                KnownEndpointsByNodeId_.merge(added);
            }
            for (auto id : lostNodes) {
                KnownEndpointsByNodeId_.erase(id);
            }
        }
        for (auto* record : order) {
            KnownEndpointsByNodeId_.at(record->NodeId).Record = record;
        }
        Records_.swap(records);
        KnownEndpoints_.swap(addresses);
        PriorityOrder_.swap(order);
        EndpointCountGauge_.SetValue(Records_.size());
        EndpointActiveGauge_.SetValue(Records_.size());
        BestCount_ = bestCount;
        PessimizedEndpointCount_ = 0;
        PessimizationRatio_.store(0);
        PessimizationRatioGauge_.SetValue(0);
        if (SessionNodes_.Nodes_ && SessionNodes_.Update(PriorityOrder_, topologyChanged, removed)) {
            for (const auto& weak : NodeObservers_) {
                if (auto observer = weak.lock()) {
                    observers.emplace_back(std::move(observer));
                }
            }
        }
    }

    if (onRemoved && !removed.empty()) {
        onRemoved(removed);
    }
    for (auto& obj : notifyRemoved) {
        obj->NotifyEndpointRemoved();
    }
    for (const auto& observer : observers) {
        observer->OnNodesRemoved();
    }

    return removed;
}

TEndpointRecord TEndpointElectorSafe::GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred,
                                                 TSessionNodeSnapshot* sessionNodes) const {
    std::shared_lock guard(Mutex_);
    if (sessionNodes) {
        std::call_once(InitSessionNodes_, [this] { SessionNodes_.Update(PriorityOrder_); });
        *sessionNodes = SessionNodes_;
    }

    if (preferredEndpoint.GetNodeId()) {
        auto it = KnownEndpointsByNodeId_.find(preferredEndpoint.GetNodeId());
        if (it != KnownEndpointsByNodeId_.end()) {
            return *it->second.Record;
        }
    }

    if (!preferredEndpoint.GetEndpoint().empty()) {
        auto it = KnownEndpoints_.find(preferredEndpoint.GetEndpoint());
        if (it != KnownEndpoints_.end()) {
            return *it->second;
        }
    }

    if (onlyPreferred || !BestCount_) {
        return {};
    }
    return *PriorityOrder_[RandomNumber<size_t>(BestCount_)];
}

bool TEndpointElectorSafe::PessimizeEndpointUnlocked(TEndpointRecord& record) {
    if (record.Priority == PessimizedPriority) {
        return false;
    }
    record.Priority = PessimizedPriority;
    ++PessimizedEndpointCount_;
    const auto newRatio = PessimizedEndpointCount_ * 100 / Records_.size();
    PessimizationRatio_.store(newRatio);
    PessimizationRatioGauge_.SetValue(newRatio);
    EndpointActiveGauge_.Dec();

    return true;
}

void TEndpointElectorSafe::PessimizeEndpoint(const std::string& endpoint) {
    std::unique_lock guard(Mutex_);
    auto it = KnownEndpoints_.find(endpoint);
    if (it != KnownEndpoints_.end() && PessimizeEndpointUnlocked(*it->second)) {
        BestCount_ = SortByPriority(PriorityOrder_);
    }
}

void TEndpointElectorSafe::PessimizeNode(const std::uint64_t nodeId) {
    if (nodeId == 0) {
        return;
    }
    std::unique_lock guard(Mutex_);
    bool changed = false;
    for (auto& record : Records_) {
        if (record.NodeId == nodeId) {
            changed |= PessimizeEndpointUnlocked(record);
        }
    }
    if (changed) {
        BestCount_ = SortByPriority(PriorityOrder_);
    }
}

// % of endpoints which was pessimized
int TEndpointElectorSafe::GetPessimizationRatio() const {
    return PessimizationRatio_.load();
}

void TEndpointElectorSafe::SetStatCollector(const NSdkStats::TStatCollector::TEndpointElectorStatCollector& endpointStatCollector) {
    EndpointCountGauge_.Set(endpointStatCollector.EndpointCount);
    PessimizationRatioGauge_.Set(endpointStatCollector.PessimizationRatio);
    EndpointActiveGauge_.Set(endpointStatCollector.EndpointActive);
}

bool TEndpointElectorSafe::LinkObjToEndpoint(const TEndpointKey& endpoint, TEndpointObj* obj, const void* tag) {
    {
        std::unique_lock guard(Mutex_);
        // Find obj registry for given endpoint
        // No endpoint - no registry, return false
        auto objIt = KnownEndpointsByNodeId_.find(endpoint.GetNodeId());
        if (objIt == KnownEndpointsByNodeId_.end()) {
            return false;
        }

        TTaggedObjRegistry& taggedObjs = objIt->second.TaggedObjs;
        TTaggedObjRegistry::iterator registryIt = taggedObjs.find(tag);

        if (registryIt == taggedObjs.end()) {
            registryIt = taggedObjs.emplace(tag, new TObjRegistry(endpoint.GetNodeId())).first;
        }

        // Call Link under endpoint elector mutex.
        // Probably a bit more optimal way is:
        // - get TObjRegistry (as shared ptr) and release this mutex
        // - call obj->Link whithout mutex
        // - check KnownEndpoints_ stil has same TObjRegistry for given endpoint
        // - in case of false send notification
        return obj->Link(registryIt->second);
    }
}

void TEndpointElectorSafe::ForEachEndpoint(const THandleCb& cb, std::int32_t minPriority, std::int32_t maxPriority, const void* tag) const {
    std::shared_lock guard(Mutex_);

    auto it = std::ranges::lower_bound(PriorityOrder_, minPriority, {}, &TEndpointRecord::Priority);
    for (; it != PriorityOrder_.end() && (*it)->Priority <= maxPriority; ++it) {
        const auto nodeId = (*it)->NodeId;
        const auto& taggedObjs = KnownEndpointsByNodeId_.at(nodeId).TaggedObjs;
        auto registry = taggedObjs.find(tag);
        if (registry != taggedObjs.end()) {
            cb(nodeId, *registry->second);
        } else {
            cb(nodeId, TObjRegistry(nodeId));
        }
    }
}

void TEndpointObj::Unlink() {
    if (ObjRegistry_) {
        ObjRegistry_->Remove(this);
    }
    ObjRegistry_ = nullptr;
}

bool TEndpointObj::Link(std::shared_ptr<TEndpointElectorSafe::TObjRegistry> registry) {
    if (registry->Add(this)) {
        if (ObjRegistry_) {
            ObjRegistry_->Remove(this);
        }
        ObjRegistry_ = registry;
        return true;
    }
    return false;
}

size_t TEndpointObj::ObjectCount() const {
    return ObjRegistry_->Size();
}

bool TEndpointObj::ObjectRegistred() const {
    return bool(ObjRegistry_);
}

}
