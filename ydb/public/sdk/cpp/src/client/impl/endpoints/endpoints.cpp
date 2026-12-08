#include "endpoints.h"

#include <grpcpp/alarm.h>

#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_common.h>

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

std::vector<std::string> TEndpointElectorSafe::SetNewState(std::vector<TEndpointRecord>&& records, TDuration closeTimeout,
    const TEndpointChannelSettings* channelSettings) {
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
    std::vector<std::shared_ptr<TEndpointChannel>> retired;
    std::vector<std::shared_ptr<TObjRegistry>> notifyRemoved;

    {
        std::unique_lock guard(Mutex_);
        // Find endpoints which were removed
        for (auto& record : Records_) {
            if (index.find(record.Endpoint) == index.end()) {                if (record.Transport) {
                    record.Transport->Retire();
                    WithdrawnRoutes_[record.Endpoint] = record.Transport->Route;
                } else {
                    removed.emplace_back(record.Endpoint);
                }
                if (record.Channel) {
                    retired.emplace_back(std::move(record.Channel));
                }
                Y_ABORT_UNLESS(KnownEndpoints_.erase(record.Endpoint));
            }
        }
        // Find endpoints which were added
        Records_.swap(uniqRec);
        for (auto& record : Records_) {
            auto& known = KnownEndpoints_[record.Endpoint];
            const bool changedSni = known && known.SslTargetNameOverride != record.SslTargetNameOverride;
            if (changedSni) {
                if (known.Transport) {
                    known.Transport->Retire();
                } else {
                    removed.emplace_back(record.Endpoint);
                }
            }
            if (channelSettings && channelSettings->GetTransport) {
                const bool withdrawn = WithdrawnRoutes_.erase(record.Endpoint);
                const bool newTransport = withdrawn || changedSni;
                record.Transport = known.Transport && !changedSni ? known.Transport : channelSettings->GetTransport(record, newTransport);
            }
            if (closeTimeout != TDuration::Max()) {
                record.Channel = known.Channel ? known.Channel : std::make_shared<TEndpointChannel>();
            }
            known = record;
            KnownEndpointsByNodeId_[record.NodeId].Endpoint = record.Endpoint;
        }
        std::erase_if(KnownEndpointsByNodeId_, [&](const auto& entry) {
            const auto route = KnownEndpoints_.find(entry.second.Endpoint);
            if (route != KnownEndpoints_.end() && route->second.NodeId == entry.first) {
                return false;
            }
            for (const auto& registry : entry.second.TaggedObjs) {
                notifyRemoved.emplace_back(registry.second);
            }
            return true;
        });
        std::erase_if(WithdrawnRoutes_, [](const auto& entry) { return entry.second.expired(); });
        Y_ABORT_UNLESS(Records_.size() == KnownEndpoints_.size());
        EndpointCountGauge_.SetValue(Records_.size());
        EndpointActiveGauge_.SetValue(Records_.size());
        BestK_ = bestK;
        PessimizedEndpointCount_ = 0;
        PessimizationRatio_.store(0);
        PessimizationRatioGauge_.SetValue(0);
    }

    if (!retired.empty()) {
        const auto deadline = gpr_time_add(gpr_now(GPR_CLOCK_MONOTONIC),
            {static_cast<int64_t>(closeTimeout.Seconds()), static_cast<int32_t>(closeTimeout.NanoSecondsOfSecond()), GPR_TIMESPAN});
        for (const auto& channel : retired) {
            if (closeTimeout == TDuration::Zero()) {
                channel->Stop.request_stop();
            } else if (channel.use_count() > 1) {
                channel->Alarm = std::make_shared<grpc::Alarm>();
                channel->Alarm->Set(deadline, [stop = channel->Stop](bool expired) mutable {
                    if (expired) {
                        stop.request_stop();
                    }
                });
            }
        }
    }
    for (auto& obj : notifyRemoved) {
        obj->NotifyEndpointRemoved();
    }

    return removed;
}

TEndpointRecord TEndpointElectorSafe::GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred) const {
    std::shared_lock guard(Mutex_);

    if (preferredEndpoint.GetNodeId()) {
        auto it = KnownEndpointsByNodeId_.find(preferredEndpoint.GetNodeId());
        if (it != KnownEndpointsByNodeId_.end()) {
            return KnownEndpoints_.at(it->second.Endpoint);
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
bool TEndpointElectorSafe::PessimizeEndpointUnlocked(const std::string& endpoint, const TEndpointChannel* channel, std::string_view sni, const NYdbGrpc::TEndpointBinding* transport) {
    const auto recordIt = std::ranges::find_if(Records_, [&](const TEndpointRecord& r) {
        return r.Endpoint == endpoint && r.Priority != PessimizedPriority;
    });
    if (recordIt == Records_.end() || (channel && (channel != recordIt->Channel.get() || sni != recordIt->SslTargetNameOverride)) ||
        (transport && transport != recordIt->Transport.get())) {
        return false;
    }

    recordIt->Priority = PessimizedPriority;

    if (auto it = KnownEndpoints_.find(endpoint); it != KnownEndpoints_.end()) {
        it->second.Priority = PessimizedPriority;
    }

    ++PessimizedEndpointCount_;
    const auto newRatio = PessimizedEndpointCount_ * 100 / Records_.size();
    PessimizationRatio_.store(newRatio);
    PessimizationRatioGauge_.SetValue(newRatio);
    EndpointActiveGauge_.Dec();

    return true;
}

void TEndpointElectorSafe::PessimizeEndpoint(const std::string& endpoint, const TEndpointChannel* channel, std::string_view sni, const NYdbGrpc::TEndpointBinding* transport) {
    std::unique_lock guard(Mutex_);
    if (PessimizeEndpointUnlocked(endpoint, channel, sni, transport)) {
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
