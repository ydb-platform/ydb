#pragma once

#include <ydb/public/sdk/cpp/src/library/grpc/client/channel_lifetime.h>

#include <atomic>
#include <functional>
#include <memory>
#include <shared_mutex>
#include <unordered_map>
#include <vector>
#include <string>
#include <ydb/public/sdk/cpp/src/client/impl/stats/stats.h>

namespace NYdb::inline Dev {

using TEndpointChannels = std::vector<std::shared_ptr<NYdbGrpc::TChannelLifetime>>;

struct TEndpointRecord {
    std::string Endpoint;
    std::int32_t Priority;
    std::string SslTargetNameOverride;
    std::uint64_t NodeId = 0;
    std::string Location;
    std::shared_ptr<NYdbGrpc::TChannelLifetime> Channel;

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
    std::shared_ptr<const NYdbGrpc::TChannelLifetime> Channel;
    std::string Endpoint;
    std::uint64_t NodeId = 0;

    TEndpointKey()
        : Endpoint()
        , NodeId(0)
    {}

    TEndpointKey(std::string endpoint, std::uint64_t nodeId, std::shared_ptr<const NYdbGrpc::TChannelLifetime> channel = {})
        : Channel(std::move(channel))
        , Endpoint(std::move(endpoint))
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

class TEndpointObj;
class TEndpointElectorSafe {
public:
    explicit TEndpointElectorSafe(bool usesDiscoveredAddresses = true)
        : UsesDiscoveredAddresses_(usesDiscoveredAddresses)
    {}

    void SetNewState(std::vector<TEndpointRecord>&& records, bool trackCalls = false,
        const std::function<void(TEndpointChannels)>& onRemoved = {});
    bool IsSessionOwnerPresent(const TEndpointKey& owner, std::uint64_t reportedNodeId = 0) const;
    std::uint64_t GetMembershipRevision() const { return MembershipRevision_.load(); }

    // Allows to get stats
    void SetStatCollector(const NSdkStats::TStatCollector::TEndpointElectorStatCollector& endpointStatCollector);

    // Returns preferred (if presents) or best endpoint
    TEndpointRecord GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred = false) const;
    TEndpointChannels GetChannels() const;

    // Move endpoint to the end
    void PessimizeEndpoint(const std::string& endpoint, const NYdbGrpc::TChannelLifetime* channel = nullptr);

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
    std::atomic_uint64_t MembershipRevision_{0};
    const bool UsesDiscoveredAddresses_;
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
