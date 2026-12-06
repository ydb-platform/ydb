#include "endpoints.h"

#include <library/cpp/monlib/metrics/metric_registry.h>
#include <library/cpp/string_utils/quote/quote.h>
#include <ranges>
#include <util/random/random.h>

#include <set>
#include <string_view>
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

std::shared_ptr<const TSessionNode> TEndpointElectorSafe::TEndpointBinding::Get(uint64_t id, uint64_t generation) const {
    if (BornAt > generation) {
        return {};
    }
    std::call_once(FirstSession, [&] { Owner = std::make_shared<TSessionNode>(id); });
    return Owner;
}

std::shared_ptr<const TSessionNode> TEndpointElectorSafe::FindSessionOwner(
    const TSessionNodeSnapshot& snapshot, const TEndpointKey& owner) const {
    if (snapshot.Elector != this) {
        return {};
    }
    std::shared_lock guard(Mutex_);
    if (owner.NodeId) {
        if (auto it = KnownEndpointsByNodeId_.find(owner.NodeId); it != KnownEndpointsByNodeId_.end()) {
            return it->second.Get(owner.NodeId, snapshot.Generation);
        }
    }
    const auto address = KnownEndpoints_.find(owner.Endpoint);
    if (address == KnownEndpoints_.end() || address->second.BornAt > snapshot.Generation) {
        return {};
    }
    const auto id = address->second.Record.NodeId;
    if (!id) {
        // Only a legacy list without node IDs can identify a parsed owner by its address.
        if (owner.NodeId && (KnownEndpointsByNodeId_.size() != 1 || LastNumericRemoval_ > snapshot.Generation)) {
            return {};
        }
        return address->second.Get(0, snapshot.Generation);
    }
    return owner.NodeId ? nullptr : KnownEndpointsByNodeId_.at(id).Get(id, snapshot.Generation);
}

void TEndpointElectorSafe::ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer) {
    std::unique_lock guard(Mutex_);
    std::erase_if(NodeObservers_, [](const auto& weak) { return weak.expired(); });
    NodeObservers_.push_back(std::move(observer));
}

std::vector<std::string> TEndpointElectorSafe::SetNewState(std::vector<TEndpointRecord> records,
        std::function<void(const std::vector<std::string>&)> onRemoved) {
    size_t accepted = 0;
    {
        std::unordered_set<std::string_view> addresses;
        addresses.reserve(records.size());
        for (auto& input : records) {
            auto& slot = records[accepted];
            if (&slot != &input) {
                slot = std::move(input);
            }
            if (addresses.insert(slot.Endpoint).second) {
                ++accepted;
            }
        }
    }
    records.resize(accepted);
    if (accepted < records.capacity() / 2) {
        records.shrink_to_fit();
    }
    Sort(records.begin(), records.end());
    const auto bestK = GetBestK(records);

    std::vector<std::string> removed;
    std::vector<std::shared_ptr<TObjRegistry>> notifyRemoved;

    std::vector<std::weak_ptr<INodeRemovalObserver>> observers;
    {
        std::unique_lock guard(Mutex_);
        ++Generation_;
        bool retired = false;
        const auto retire = [&](const TEndpointBinding& lifetime) {
            if (lifetime.Owner) {
                lifetime.Owner->Removed.store(true);
                retired = true;
            }
        };
        std::unordered_set<uint64_t> lostNodes;
        for (const auto& record : records) {
            auto [address, added] = KnownEndpoints_.try_emplace(record.Endpoint, Generation_);
            if (!added && address->second.Record.NodeId != record.NodeId) {
                lostNodes.insert(address->second.Record.NodeId);
                retire(address->second);
                KnownEndpoints_.erase(address);
                address = KnownEndpoints_.try_emplace(record.Endpoint, Generation_).first;
            }
            address->second.LastSeen = Generation_;
            address->second.Record = record;
            KnownEndpointsByNodeId_.try_emplace(record.NodeId, Generation_).first->second.Record = record;
        }
        if (records.size() != KnownEndpoints_.size()) {
            for (const auto& old : Records_) {
                auto address = KnownEndpoints_.find(old.Endpoint);
                if (address->second.LastSeen != Generation_) {
                    removed.push_back(old.Endpoint);
                    lostNodes.insert(old.NodeId);
                    retire(address->second);
                    KnownEndpoints_.erase(address);
                }
            }
        }
        if (!lostNodes.empty()) {
            for (const auto& record : records) {
                lostNodes.erase(record.NodeId);
            }
            for (auto id : lostNodes) {
                if (id) {
                    LastNumericRemoval_ = Generation_;
                }
                auto node = KnownEndpointsByNodeId_.extract(id);
                retire(node.mapped());
                for (const auto& [tag, registry] : node.mapped().TaggedObjs) {
                    notifyRemoved.push_back(registry);
                }
            }
        }
        Records_.swap(records);
        if (retired) {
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

    if (onRemoved && !removed.empty()) {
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

TEndpointRecord TEndpointElectorSafe::GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred,
                                                 TSessionNodeSnapshot* sessionNodes) const {
    std::shared_lock guard(Mutex_);
    if (sessionNodes) {
        *sessionNodes = {this, Generation_};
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
            return it->second.Record;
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
        it->second.Record.Priority = PessimizedPriority;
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
        const auto it = KnownEndpoints_.find(endpoint);
        if (it == KnownEndpoints_.end() || it->second.Record.EndpointStop != calls) {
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
