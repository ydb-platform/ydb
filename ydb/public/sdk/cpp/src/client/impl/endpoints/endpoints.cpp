#include "endpoints.h"

#include <library/cpp/monlib/metrics/metric_registry.h>
#include <library/cpp/string_utils/quote/quote.h>
#include <ranges>
#include <util/random/random.h>

#include <set>
#include <unordered_set>
#include <utility>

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

std::vector<std::string> TEndpointElectorSafe::SetNewState(std::vector<TEndpointRecord>&& records, const TRemovedCallback& onRemoved) {
    std::unordered_set<std::string> index;
    std::vector<TEndpointRecord> uniqRec;

    for (auto&& record : records) {
        if (index.insert(record.Endpoint).second) {
            uniqRec.emplace_back(std::move(record));
        }
    }

    Sort(uniqRec.begin(), uniqRec.end());

    auto bestK = GetBestK(uniqRec);

    std::vector<std::string> removed;
    std::vector<std::shared_ptr<TObjRegistry>> notifyRemoved;
    std::vector<std::weak_ptr<INodeRemovalObserver>> observers;

    {
        std::unique_lock guard(Mutex_);
        // Find endpoins which were removed
        for (const auto& record : Records_) {
            if (index.find(record.Endpoint) == index.end()) {
                removed.emplace_back(record.Endpoint);

                auto it = KnownEndpoints_.find(record.Endpoint);
                Y_ABORT_UNLESS(it != KnownEndpoints_.end());
                KnownEndpoints_.erase(it);
            }
        }
        // A live node's representative is one of its current addresses, even if an alias disappeared.
        bool checkNodeIds = !removed.empty();
        Records_ = std::move(uniqRec);
        for (const auto& record : Records_) {
            auto& previous = KnownEndpoints_[record.Endpoint];
            checkNodeIds |= previous.NodeId != record.NodeId;
            previous = record;
            KnownEndpointsByNodeId_[record.NodeId].Record = record;
        }
        size_t removedNodes = 0;
        if (checkNodeIds) {
            removedNodes = std::erase_if(KnownEndpointsByNodeId_, [&](const auto& node) {
                const auto address = KnownEndpoints_.find(node.second.Record.Endpoint);
                if (address != KnownEndpoints_.end() && address->second.NodeId == node.first) {
                    return false;
                }
                for (const auto& registry : node.second.TaggedObjs) {
                    notifyRemoved.emplace_back(registry.second);
                }
                return true;
            });
        }
        const bool hasNodeIds = KnownEndpointsByNodeId_.size() > KnownEndpointsByNodeId_.count(0);
        const bool hadNodeIds = std::exchange(HasNodeIds_, hasNodeIds);
        if (hadNodeIds != hasNodeIds || removedNodes || !removed.empty()) {
            observers = NodeObservers_;
        }
        Y_ABORT_UNLESS(Records_.size() == KnownEndpoints_.size());
        EndpointCountGauge_.SetValue(Records_.size());
        EndpointActiveGauge_.SetValue(Records_.size());
        BestK_ = bestK;
        PessimizedEndpointCount_ = 0;
        PessimizationRatio_.store(0);
        PessimizationRatioGauge_.SetValue(0);
    }

    if (!removed.empty() && onRemoved) {
        onRemoved(removed);
    }
    for (auto& obj : notifyRemoved) {
        obj->NotifyEndpointRemoved();
    }

    for (const auto& weak : observers) {
        if (auto observer = weak.lock()) {
            observer->OnNodesRemoved();
        }
    }
    return removed;
}

bool TEndpointElectorSafe::IsSessionOwnerPresent(const TEndpointKey& owner, std::uint64_t reportedNodeId) const {
    std::shared_lock guard(Mutex_);
    const auto nodeId = reportedNodeId ? reportedNodeId : owner.NodeId;
    return nodeId && HasNodeIds_
        ? KnownEndpointsByNodeId_.contains(nodeId)
        : KnownEndpoints_.contains(owner.Endpoint);
}

void TEndpointElectorSafe::ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer) {
    std::unique_lock guard(Mutex_);
    std::erase_if(NodeObservers_, [](const auto& weak) { return weak.expired(); });
    NodeObservers_.push_back(std::move(observer));
}

TEndpointRecord TEndpointElectorSafe::GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred) const {
    std::shared_lock guard(Mutex_);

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

void TEndpointElectorSafe::PessimizeEndpoint(const std::string& endpoint, const std::stop_token& calls) {
    std::unique_lock guard(Mutex_);
    if (calls.stop_possible()) {
        auto it = KnownEndpoints_.find(endpoint);
        if (it == KnownEndpoints_.end() || !it->second.Channel || it->second.Channel->Calls.get_token() != calls) {
            return;
        }
    }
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
