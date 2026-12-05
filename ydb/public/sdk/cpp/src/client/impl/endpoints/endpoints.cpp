#include "endpoints.h"

#include <library/cpp/monlib/metrics/metric_registry.h>
#include <library/cpp/string_utils/quote/quote.h>
#include <ranges>
#include <util/random/random.h>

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

// Returns index of last resord with same priority or -1 in case of empty input
static std::int32_t GetBestK(const std::vector<TEndpointRecord>& records) {
    if (records.empty()) {
        return -1;
    }

    const std::int32_t bestPriority = records[0].Priority;

    size_t pos = 1;
    while (pos < records.size()) {
        if (records[pos].Priority != bestPriority) {
            break;
        }
        ++pos;
    }
    return pos - 1;
}

struct TSessionNodeSnapshot::TNodes {
    // A proxy can create a session on a node before discovery advertises it.
    // Share that owner's lifetime with the first snapshot that contains its ID.
    struct TNodeIds {
        std::shared_ptr<TSessionNode> Get(uint64_t id) {
            std::lock_guard guard(Mutex);
            auto& weak = Owners[id];
            auto owner = weak.lock();
            if (!owner || owner->Removed.load()) {
                owner = std::make_shared<TSessionNode>(id);
                weak = owner;
            }
            return owner;
        }

        void Prune() {
            std::lock_guard guard(Mutex);
            std::erase_if(Owners, [](const auto& entry) { return entry.second.expired(); });
        }

        std::mutex Mutex;
        std::unordered_map<uint64_t, std::weak_ptr<TSessionNode>> Owners;
    };

    std::shared_ptr<TNodeIds> Ids;
    std::unordered_map<uint64_t, std::shared_ptr<TSessionNode>> ById;
    std::unordered_map<std::string, std::shared_ptr<TSessionNode>> ByAddress;

    std::shared_ptr<TSessionNode> Find(const TEndpointKey& owner) const {
        if (auto it = ById.find(owner.NodeId); it != ById.end()) {
            return it->second;
        }
        auto it = ByAddress.find(owner.Endpoint);
        if (it != ByAddress.end() && (!owner.NodeId || !it->second->Id)) {
            return it->second;
        }
        return {};
    }
};

std::shared_ptr<const TSessionNode> TSessionNodeSnapshot::Find(const TEndpointKey& owner) const {
    if (!Nodes_) {
        return {};
    }
    auto node = Nodes_->Find(owner);
    return !node && owner.NodeId ? Nodes_->Ids->Get(owner.NodeId) : node;
}

bool TSessionNodeSnapshot::Update(const std::vector<TEndpointRecord>& records) {
    auto next = std::make_shared<TNodes>();
    next->Ids = Nodes_ ? Nodes_->Ids : std::make_shared<TNodes::TNodeIds>();
    for (const auto& record : records) {
        auto& node = record.NodeId ? next->ById[record.NodeId] : next->ByAddress[record.Endpoint];
        if (!node) {
            node = Nodes_ ? Nodes_->Find({record.Endpoint, record.NodeId}) : nullptr;
            if (!node || node->Id != record.NodeId) {
                node = record.NodeId ? next->Ids->Get(record.NodeId) : std::make_shared<TSessionNode>(0);
            }
        }
        next->ByAddress[record.Endpoint] = node;
    }
    bool removed = false;
    if (Nodes_) {
        for (const auto& [address, node] : Nodes_->ByAddress) {
            if (next->Find({address, node->Id}) != node) {
                node->Removed.store(true);
                removed = true;
            }
        }
    }
    Nodes_ = std::move(next);
    Nodes_->Ids->Prune();
    return removed;
}

void TEndpointElectorSafe::ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer) {
    std::unique_lock guard(Mutex_);
    std::erase_if(NodeObservers_, [](const auto& weak) { return weak.expired(); });
    NodeObservers_.push_back(std::move(observer));
}

std::vector<std::string> TEndpointElectorSafe::SetNewState(std::vector<TEndpointRecord>&& records) {
    std::unordered_set<std::string> index;
    std::unordered_set<uint64_t> nodeIds;
    std::vector<TEndpointRecord> uniqRec;

    for (auto&& record : records) {
        if (index.insert(record.Endpoint).second) {
            nodeIds.insert(record.NodeId);
            uniqRec.emplace_back(std::move(record));
        }
    }

    Sort(uniqRec.begin(), uniqRec.end());

    auto bestK = GetBestK(uniqRec);

    std::vector<std::string> removed;
    std::vector<std::shared_ptr<TObjRegistry>> notifyRemoved;
    std::vector<std::shared_ptr<INodeRemovalObserver>> observers;

    {
        std::unique_lock guard(Mutex_);
        if (SessionNodes_.Update(uniqRec)) {
            for (const auto& weak : NodeObservers_) {
                if (auto observer = weak.lock()) {
                    observers.emplace_back(std::move(observer));
                }
            }
        }
        for (const auto& record : Records_) {
            if (index.find(record.Endpoint) == index.end()) {
                removed.emplace_back(record.Endpoint);

                auto it = KnownEndpoints_.find(record.Endpoint);
                Y_ABORT_UNLESS(it != KnownEndpoints_.end());
                KnownEndpoints_.erase(it);
            }
        }
        std::erase_if(KnownEndpointsByNodeId_, [&](const auto& entry) {
            if (nodeIds.contains(entry.first)) {
                return false;
            }
            for (const auto& [tag, registry] : entry.second.TaggedObjs) {
                notifyRemoved.push_back(registry);
            }
            return true;
        });
        // Find endpoints which were added
        Records_ = std::move(uniqRec);
        for (const auto& record : Records_) {
            KnownEndpoints_[record.Endpoint] = record;
            KnownEndpointsByNodeId_[record.NodeId].Record = record;
        }
        Y_ABORT_UNLESS(Records_.size() == KnownEndpoints_.size());
        EndpointCountGauge_.SetValue(Records_.size());
        EndpointActiveGauge_.SetValue(Records_.size());
        BestK_ = bestK;
        PessimizedEndpointCount_ = 0;
        PessimizationRatio_.store(0);
        PessimizationRatioGauge_.SetValue(0);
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
        *sessionNodes = SessionNodes_;
    }

    if (preferredEndpoint.GetNodeId()) {
        auto it = KnownEndpointsByNodeId_.find(preferredEndpoint.GetNodeId());
        if (it != KnownEndpointsByNodeId_.end()) {
            return it->second.Record;
        }
    }

    if (!preferredEndpoint.GetEndpoint().empty()) {
        auto it = KnownEndpoints_.find(preferredEndpoint.GetEndpoint());
        if (it != KnownEndpoints_.end()) {
            return it->second;
        }
    }

    if(onlyPreferred)
        return {};

    if (BestK_ == -1) {
        Y_ASSERT(Records_.empty());
        return {};
    } else {
        // returns value in range [0, n)
        auto idx = RandomNumber<size_t>(BestK_ + 1);
        return Records_[idx];
    }
}
bool TEndpointElectorSafe::PessimizeEndpointUnlocked(const std::string& endpoint) {
    const auto recordIt = std::ranges::find_if(Records_, [&](const TEndpointRecord& r) {
        return r.Endpoint == endpoint && r.Priority != PessimizedPriority;
    });
    if (recordIt == Records_.end()) {
        return false;
    }

    const auto nodeId = recordIt->NodeId;
    recordIt->Priority = PessimizedPriority;

    if (auto it = KnownEndpoints_.find(endpoint); it != KnownEndpoints_.end()) {
        it->second.Priority = PessimizedPriority;
    }

    if (auto it = KnownEndpointsByNodeId_.find(nodeId); it != KnownEndpointsByNodeId_.end()
        && it->second.Record.Endpoint == endpoint)
    {
        it->second.Record.Priority = PessimizedPriority;
    }

    ++PessimizedEndpointCount_;
    const auto newRatio = PessimizedEndpointCount_ * 100 / Records_.size();
    PessimizationRatio_.store(newRatio);
    PessimizationRatioGauge_.SetValue(newRatio);
    EndpointActiveGauge_.Dec();

    return true;
}

void TEndpointElectorSafe::PessimizeEndpoint(const std::string& endpoint) {
    std::unique_lock guard(Mutex_);
    if (PessimizeEndpointUnlocked(endpoint)) {
        Sort(Records_.begin(), Records_.end());
        BestK_ = GetBestK(Records_);
    }
}

void TEndpointElectorSafe::PessimizeNode(const std::uint64_t nodeId) {
    if (nodeId == 0) {
        return;
    }

    std::unique_lock guard(Mutex_);

    auto endpoints = Records_
        | std::views::filter([nodeId](const TEndpointRecord& r) {
            return r.NodeId == nodeId && r.Priority != PessimizedPriority;
        })
        | std::views::transform([](const TEndpointRecord& r) {
            return r.Endpoint;
        });

    bool changed = false;
    for (const auto& endpoint : endpoints) {
        changed |= PessimizeEndpointUnlocked(endpoint);
    }

    if (changed) {
        Sort(Records_.begin(), Records_.end());
        BestK_ = GetBestK(Records_);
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

    auto it = std::lower_bound(Records_.begin(), Records_.end(), minPriority, [](const TEndpointRecord& l, std::int32_t r) {
        return l.Priority < r;
    });

    while (it != Records_.end()) {
        if (it->Priority > maxPriority)
            break;

        const TTaggedObjRegistry& taggedObjs = KnownEndpointsByNodeId_.at(it->NodeId).TaggedObjs;

        auto registry = taggedObjs.find(tag);
        if (registry != taggedObjs.end()) {
            cb(it->NodeId, *registry->second);
        } else {
            cb(it->NodeId, TObjRegistry(it->NodeId));
        }

        it++;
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
