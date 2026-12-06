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

struct TEndpointElectorSafe::TSessionOwners {
    using TOwner = std::shared_ptr<TSessionNode>;
    struct TChanges {
        std::weak_ptr<const TSessionNodeGeneration> Snapshot;
        std::unordered_map<std::string, TOwner> Addresses;
        std::unordered_map<uint64_t, TNodeLifetime> Retired;
    };

    explicit TSessionOwners(const TEndpointElectorSafe& elector)
        : Current(std::make_shared<TSessionNodeGeneration>(&elector, 0))
    {
        for (const auto* record : elector.PriorityOrder_) {
            auto& owner = record->NodeId ? elector.KnownEndpointsByNodeId_.at(record->NodeId).Lifetime.Owner
                                         : Legacy[record->Endpoint];
            if (!owner) {
                owner = std::make_shared<TSessionNode>(record->NodeId);
            }
        }
    }

    TOwner ProvisionalOrNew(uint64_t id) const {
        auto it = Unlisted.find(id);
        auto owner = it == Unlisted.end() ? nullptr : it->second.lock();
        return owner ? std::move(owner) : std::make_shared<TSessionNode>(id);
    }

    TChanges* Advance(bool changed) {
        std::erase_if(Unlisted, [](const auto& entry) { return entry.second.expired(); });
        while (!History.empty() && History.front().Snapshot.expired()) {
            History.pop_front();
        }
        if (changed && Current.use_count() > 1) {
            auto next = std::make_shared<TSessionNodeGeneration>(Current->Elector, Current->FirstChange + 1);
            History.push_back({Current, {}, {}});
            Current = std::move(next);
        }
        return History.empty() ? nullptr : &History.back();
    }

    template<class TKey, class TValue>
    const TValue* FindChange(uint64_t index, const TKey& key, std::unordered_map<TKey, TValue> TChanges::* field) const {
        const auto first = Current->FirstChange - History.size();
        for (; index < Current->FirstChange; ++index) {
            const auto& values = History[index - first].*field;
            if (auto it = values.find(key); it != values.end()) {
                return &it->second;
            }
        }
        return nullptr;
    }

    TSessionNodeSnapshot Current;
    std::deque<TChanges> History;
    std::unordered_map<std::string, TOwner> Legacy;
    std::unordered_map<uint64_t, std::weak_ptr<TSessionNode>> Unlisted;
    std::mutex UnlistedMutex; // Multiple replies can discover a new owner under the shared elector lock.
};

TEndpointElectorSafe::TEndpointElectorSafe() = default;
TEndpointElectorSafe::~TEndpointElectorSafe() = default;

std::shared_ptr<TSessionNode> TEndpointElectorSafe::OwnerForAddress(const TEndpointRecord& record) const {
    return record.NodeId ? KnownEndpointsByNodeId_.at(record.NodeId).Lifetime.Owner : SessionOwners_->Legacy.at(record.Endpoint);
}

std::shared_ptr<const TSessionNode> TEndpointElectorSafe::FindSessionOwner(
    const TSessionNodeSnapshot& snapshot, const TEndpointKey& owner) const {
    if (!snapshot || snapshot->Elector != this) {
        return {};
    }
    std::shared_lock guard(Mutex_);
    auto& sessions = *SessionOwners_;
    auto* lifetime = sessions.FindChange(snapshot->FirstChange, owner.NodeId, &TSessionOwners::TChanges::Retired);
    if (!lifetime && owner.NodeId) {
        if (auto it = KnownEndpointsByNodeId_.find(owner.NodeId); it != KnownEndpointsByNodeId_.end()) {
            lifetime = &it->second.Lifetime;
        }
    }
    if (lifetime && lifetime->ListedAt <= snapshot->FirstChange) {
        return lifetime->Owner;
    }
    TSessionOwners::TOwner address;
    if (auto* saved = sessions.FindChange(snapshot->FirstChange, owner.Endpoint, &TSessionOwners::TChanges::Addresses)) {
        address = *saved;
    } else if (auto it = KnownEndpoints_.find(owner.Endpoint); it != KnownEndpoints_.end()) {
        address = OwnerForAddress(*it->second);
    }
    if (!owner.NodeId || (address && !address->Id)) {
        return address;
    }
    if (lifetime) {
        return lifetime->Owner; // First appearance of an originally unlisted proxy owner.
    }
    std::lock_guard unknown(sessions.UnlistedMutex);
    auto node = sessions.ProvisionalOrNew(owner.NodeId);
    sessions.Unlisted.insert_or_assign(owner.NodeId, node);
    return node;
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
        std::vector<std::pair<const TEndpointRecord*, const TEndpointRecord*>> changedAddresses;
        for (const auto* old : PriorityOrder_) {
            auto it = addresses.find(old->Endpoint);
            if (it == addresses.end()) {
                removed.push_back(old->Endpoint);
            } else if (old->NodeId == it->second->NodeId) {
                continue;
            }
            lostNodes.insert(old->NodeId);
            if (SessionOwners_) {
                changedAddresses.emplace_back(old, it == addresses.end() ? nullptr : it->second);
            }
        }

        const bool topologyChanged = KnownEndpoints_.size() != addresses.size() || !lostNodes.empty();
        auto* changes = SessionOwners_ ? SessionOwners_->Advance(topologyChanged) : nullptr;
        bool retired = false;
        if (topologyChanged) {
            decltype(KnownEndpointsByNodeId_) added;
            for (const auto* record : order) {
                lostNodes.erase(record->NodeId);
                if (!KnownEndpointsByNodeId_.contains(record->NodeId)) {
                    added.try_emplace(record->NodeId);
                }
                if (SessionOwners_ && (changes || !record->NodeId) && !KnownEndpoints_.contains(record->Endpoint)) {
                    changedAddresses.emplace_back(nullptr, record);
                }
            }
            for (const auto& [old, next] : changedAddresses) {
                if (changes) {
                    changes->Addresses.try_emplace(old ? old->Endpoint : next->Endpoint, old ? OwnerForAddress(*old) : nullptr);
                }
                if (old && !old->NodeId) {
                    auto legacy = SessionOwners_->Legacy.extract(old->Endpoint);
                    legacy.mapped()->Removed.store(true);
                    retired = true;
                }
                if (next && !next->NodeId) {
                    SessionOwners_->Legacy.emplace(next->Endpoint, std::make_shared<TSessionNode>(0));
                }
            }
            if (SessionOwners_) {
                for (auto& [id, node] : added) {
                    if (id) {
                        node.Lifetime = {SessionOwners_->ProvisionalOrNew(id), SessionOwners_->Current->FirstChange};
                        SessionOwners_->Unlisted.erase(id);
                    }
                }
            }
            for (auto id : lostNodes) {
                const auto& node = KnownEndpointsByNodeId_.at(id);
                if (node.Lifetime.Owner) {
                    node.Lifetime.Owner->Removed.store(true);
                    retired = true;
                    if (changes) {
                        changes->Retired.try_emplace(id, node.Lifetime);
                    }
                }
                for (const auto& [tag, registry] : node.TaggedObjs) {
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
        if (retired) {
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
        std::call_once(InitSessionNodes_, [this] { SessionOwners_ = std::make_unique<TSessionOwners>(*this); });
        *sessionNodes = SessionOwners_->Current;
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
