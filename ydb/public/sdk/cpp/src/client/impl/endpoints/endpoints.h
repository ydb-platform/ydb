#pragma once

#include <atomic>
#include <memory>
#include <shared_mutex>
#include <stop_token>
#include <unordered_map>
#include <vector>
#include <string>
#include <string_view>
#include <ydb/public/sdk/cpp/src/client/impl/stats/stats.h>
#include <util/datetime/base.h>

namespace grpc { class Alarm; }
namespace NYdbGrpc::inline Dev { struct TEndpointBinding; }

namespace NYdb::inline Dev {

struct TEndpointChannel {
    std::stop_source Stop;
    std::shared_ptr<grpc::Alarm> Alarm;
};

struct TEndpointRecord;

struct TEndpointChannelSettings {
    TDuration CloseTimeout = TDuration::Max();
    std::function<std::shared_ptr<NYdbGrpc::TEndpointBinding>(const TEndpointRecord&, bool)> GetTransport;
    std::shared_ptr<const NYdbGrpc::TEndpointBinding> Bootstrap = {};
};

struct TEndpointRecord {
    std::string Endpoint;
    std::int32_t Priority;
    std::string SslTargetNameOverride;
    std::uint64_t NodeId = 0;
    std::string Location;
    std::shared_ptr<TEndpointChannel> Channel;
    std::shared_ptr<const NYdbGrpc::TEndpointBinding> Transport;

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
    std::shared_ptr<TEndpointChannel> Channel;
    std::string SslTargetNameOverride;
    std::shared_ptr<const NYdbGrpc::TEndpointBinding> Transport;

    TEndpointKey()
        : Endpoint()
        , NodeId(0)
    {}

    TEndpointKey(std::string endpoint, std::uint64_t nodeId, std::shared_ptr<TEndpointChannel> channel = {}, std::string sslTargetNameOverride = {},
        std::shared_ptr<const NYdbGrpc::TEndpointBinding> transport = {})
        : Endpoint(std::move(endpoint))
        , NodeId(nodeId)
        , Channel(std::move(channel))
        , SslTargetNameOverride(std::move(sslTargetNameOverride))
        , Transport(std::move(transport))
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
    TEndpointElectorSafe() = default;

    // Returns address-keyed pool entries to evict.
    std::vector<std::string> SetNewState(std::vector<TEndpointRecord>&& records, TDuration closeTimeout = TDuration::Max(),
                                         const TEndpointChannelSettings* channelSettings = nullptr);

    // Allows to get stats
    void SetStatCollector(const NSdkStats::TStatCollector::TEndpointElectorStatCollector& endpointStatCollector);

    // Returns preferred (if presents) or best endpoint
    TEndpointRecord GetEndpoint(const TEndpointKey& preferredEndpoint, bool onlyPreferred = false) const;

    // Move endpoint to the end
    void PessimizeEndpoint(const std::string& endpoint, const TEndpointChannel* channel = nullptr, std::string_view sni = {}, const NYdbGrpc::TEndpointBinding* transport = nullptr);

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
    bool PessimizeEndpointUnlocked(const std::string& endpoint, const TEndpointChannel* channel = nullptr, std::string_view sni = {}, const NYdbGrpc::TEndpointBinding* transport = nullptr);

    using TTaggedObjRegistry = std::unordered_map<const void*, std::shared_ptr<TObjRegistry>>;

    struct TKnownEndpoint {
        std::string Endpoint;
        TTaggedObjRegistry TaggedObjs;
    };

private:
    mutable std::shared_mutex Mutex_;
    std::vector<TEndpointRecord> Records_;
    std::unordered_map<std::string, TEndpointRecord> KnownEndpoints_;
    // A compatible transport can still be live through another binding.
    std::unordered_map<std::string, std::weak_ptr<const void>> WithdrawnRoutes_;
    std::unordered_map<ui64, TKnownEndpoint> KnownEndpointsByNodeId_;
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
