#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <stop_token>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <string>
#include <ydb/public/sdk/cpp/src/client/impl/stats/stats.h>

namespace NYdb::inline Dev {

struct TEndpointRecord {
    std::string Endpoint;
    std::int32_t Priority;
    std::string SslTargetNameOverride;
    std::uint64_t NodeId = 0;
    std::string Location;
    std::stop_token EndpointStop;

    TEndpointRecord()
        : Endpoint()
        , Priority(0)
        , SslTargetNameOverride()
        , NodeId(0)
        , Location()
    {
    }

    TEndpointRecord(std::string endpoint, std::int32_t priority, std::string sslTargetNameOverride = std::string(), std::uint64_t nodeId = 0, std::string location = std::string())
        : Endpoint(std::move(endpoint))
        , Priority(priority)
        , SslTargetNameOverride(std::move(sslTargetNameOverride))
        , NodeId(nodeId)
        , Location(std::move(location))
    {
    }

    explicit operator bool() const {
        return !Endpoint.empty();
    }

    bool operator<(const TEndpointRecord& rhs) const {
        return Priority < rhs.Priority;
    }
};

struct TEndpointKey {
    std::string Endpoint;
    std::uint64_t NodeId = 0;

    TEndpointKey()
        : Endpoint()
        , NodeId(0)
    {}

    TEndpointKey(std::string endpoint, std::uint64_t nodeId)
        : Endpoint(std::move(endpoint))
        , NodeId(nodeId)
    {}

    TEndpointKey(std::uint64_t nodeId)
        : Endpoint()
        , NodeId(nodeId)
    {}

    const std::string& GetEndpoint() const {
        return Endpoint;
    }

    const std::uint64_t& GetNodeId() const {
        return NodeId;
    }

    friend IOutputStream& operator<<(IOutputStream& out, const TEndpointKey& value)
    {
        out << "{ Endpoint: " << value.Endpoint << ", NodeId: " << value.NodeId << "}";
        return out;
    }
};

struct TSessionNode {
    explicit TSessionNode(uint64_t id) : Id(id) {}
    const uint64_t Id;
    std::atomic<bool> Removed = false;
};

class TEndpointElectorSafe;
struct TSessionNodeGeneration {
    const TEndpointElectorSafe* Elector;
    uint64_t FirstChange;
};
using TSessionNodeSnapshot = std::shared_ptr<const TSessionNodeGeneration>;

class INodeRemovalObserver {
public:
    virtual ~INodeRemovalObserver() = default;
    virtual void OnNodesRemoved() = 0;
};

class IObjRegistryHandle {
public:
    virtual ~IObjRegistryHandle() = default;
    virtual size_t Size() const = 0;
};

class TEndpointObj;
class TEndpointElectorSafe {
public:
    TEndpointElectorSafe();
    ~TEndpointElectorSafe();

    // Sets new endpoints, returns removed
    std::vector<std::string> SetNewState(std::vector<TEndpointRecord> records,
        std::function<void(const std::vector<std::string>&)> onRemoved = {});
    void ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer);

    // Allows to get stats
    void SetStatCollector(const NSdkStats::TStatCollector::TEndpointElectorStatCollector& endpointStatCollector);

    // Returns preferred (if presents) or best endpoint
    TEndpointRecord GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred = false,
                                TSessionNodeSnapshot* sessionNodes = nullptr) const;
    std::shared_ptr<const TSessionNode> FindSessionOwner(const TSessionNodeSnapshot& snapshot, const TEndpointKey& owner) const;

    // Move endpoint to the end
    void PessimizeEndpoint(const std::string& endpoint);

    // Move all endpoints of a certain node to the end
    void PessimizeNode(const std::uint64_t nodeId);

    // Returns % of pessimized endpoints
    int GetPessimizationRatio() const;
    bool HasPessimizedEndpoints() const {
        std::shared_lock guard(Mutex_);
        return PessimizedEndpointCount_ != 0;
    }

    // Associate object with the endpoint
    // Returns false if no required endpoint, or object already registered
    bool LinkObjToEndpoint(const TEndpointKey& endpoint, TEndpointObj* obj, const void* tag);

    // Perform some action for each object group associated with endpoint
    using THandleCb = std::function<void(std::uint64_t nodeId, const IObjRegistryHandle& handle)>;
    void ForEachEndpoint(const THandleCb& cb, std::int32_t minPriority, std::int32_t maxPriority, const void* tag) const;

    class TObjRegistry;
private:
    // Move endpoint to the end
    bool PessimizeEndpointUnlocked(TEndpointRecord& record);
    std::shared_ptr<TSessionNode> OwnerForAddress(const TEndpointRecord& record) const;

    using TTaggedObjRegistry = std::unordered_map<const void*, std::shared_ptr<TObjRegistry>>;

    struct TNodeLifetime {
        std::shared_ptr<TSessionNode> Owner;
        uint64_t ListedAt = 0;
    };
    struct TKnownEndpoint {
        TEndpointRecord* Record = nullptr;
        TTaggedObjRegistry TaggedObjs;
        mutable TNodeLifetime Lifetime;
    };

private:
    mutable std::shared_mutex Mutex_;
    mutable std::once_flag InitSessionNodes_;
    struct TSessionOwners;
    mutable std::unique_ptr<TSessionOwners> SessionOwners_;
    std::vector<std::weak_ptr<INodeRemovalObserver>> NodeObservers_;
    // Own the strings and records referenced by both indexes and the priority order.
    std::vector<TEndpointRecord> Records_;
    std::unordered_map<std::string_view, TEndpointRecord*> KnownEndpoints_;
    std::vector<TEndpointRecord*> PriorityOrder_;
    std::unordered_map<ui64, TKnownEndpoint> KnownEndpointsByNodeId_;
    size_t BestCount_ = 0;
    size_t PessimizedEndpointCount_ = 0;
    std::atomic_int PessimizationRatio_ = 0;
    NSdkStats::TAtomicCounter<::NMonitoring::TIntGauge> EndpointCountGauge_;
    NSdkStats::TAtomicCounter<::NMonitoring::TIntGauge> PessimizationRatioGauge_;
    NSdkStats::TAtomicCounter<::NMonitoring::TIntGauge> EndpointActiveGauge_;
};

// Used to track object
// The derived class must call Unlink() before destroying
class TEndpointObj {
    friend class TEndpointElectorSafe;
public:
    virtual ~TEndpointObj() = default;

    virtual void OnEndpointRemoved() {}

    size_t ObjectCount() const;
    bool ObjectRegistred() const;
    void Unlink();

private:
    bool Link(std::shared_ptr<TEndpointElectorSafe::TObjRegistry> registry);
    std::shared_ptr<TEndpointElectorSafe::TObjRegistry> ObjRegistry_;
};

} // namespace NYdb
