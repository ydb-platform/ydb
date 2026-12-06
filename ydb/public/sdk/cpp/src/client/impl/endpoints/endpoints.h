#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <shared_mutex>
#include <stop_token>
#include <unordered_map>
#include <vector>
#include <string>
#include <ydb/public/sdk/cpp/src/client/impl/stats/stats.h>

namespace NYdb::inline Dev {

struct TEndpointChannel {
    explicit TEndpointChannel(uint64_t id) : CacheKey('\0' + std::to_string(id)) {}
    // gRPC targets are C strings. A leading NUL reserves a key for this channel in the SDK cache.
    const std::string CacheKey;
    std::stop_source Calls;
};

struct TEndpointRecord {
    std::string Endpoint;
    std::int32_t Priority;
    std::string SslTargetNameOverride;
    std::uint64_t NodeId = 0;
    std::string Location;
    std::shared_ptr<const TEndpointChannel> Channel;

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

class IObjRegistryHandle {
public:
    virtual ~IObjRegistryHandle() = default;
    virtual size_t Size() const = 0;
};

class INodeRemovalObserver {
public:
    virtual ~INodeRemovalObserver() = default;
    virtual void OnNodesRemoved() = 0;
};

class TEndpointObj;
class TEndpointElectorSafe {
public:
    TEndpointElectorSafe() = default;

    // Sets new endpoints, returns removed
    using TRemovedCallback = std::function<void(const std::vector<std::string>&)>;
    std::vector<std::string> SetNewState(std::vector<TEndpointRecord>&& records, const TRemovedCallback& onRemoved = {});

    bool IsSessionOwnerPresent(const TEndpointKey& owner, std::uint64_t reportedNodeId = 0) const;
    void ObserveNodeRemoval(std::weak_ptr<INodeRemovalObserver> observer);

    // Allows to get stats
    void SetStatCollector(const NSdkStats::TStatCollector::TEndpointElectorStatCollector& endpointStatCollector);

    // Returns preferred (if presents) or best endpoint
    TEndpointRecord GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred = false) const;

    // Move endpoint to the end
    void PessimizeEndpoint(const std::string& endpoint, const std::stop_token& calls = {});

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
    bool PessimizeEndpointUnlocked(const std::string& endpoint);

    using TTaggedObjRegistry = std::unordered_map<const void*, std::shared_ptr<TObjRegistry>>;

    struct TKnownEndpoint {
        TEndpointRecord Record;
        TTaggedObjRegistry TaggedObjs;
    };

private:
    mutable std::shared_mutex Mutex_;
    std::vector<TEndpointRecord> Records_;
    std::unordered_map<std::string, TEndpointRecord> KnownEndpoints_;
    std::unordered_map<ui64, TKnownEndpoint> KnownEndpointsByNodeId_;
    std::vector<std::weak_ptr<INodeRemovalObserver>> NodeObservers_;
    bool HasNodeIds_ = false;
    std::int32_t BestK_ = -1;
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
