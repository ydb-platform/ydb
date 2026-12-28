#pragma once

#include "public.h"

#include <yt/yt/client/chunk_client/chunk_replica.h>

#include <yt/yt/core/actions/future.h>

#include <yt/yt/core/rpc/helpers.h>

#include <yt/yt/core/yson/public.h>

#include <library/cpp/yt/misc/enum.h>
#include <library/cpp/yt/misc/property.h>

#include <library/cpp/yt/system/copyable_atomic.h>
#include <library/cpp/yt/system/rw_spin_lock.h>

#include <string_view>

namespace NYT::NNodeTrackerClient {

////////////////////////////////////////////////////////////////////////////////

//! Read-only node information borrowing addresses, topology names, and tags.
//! Borrowed data must remain alive and unchanged while the view is used.
//! LastSeenTime is captured by value. |TTags| may be either a vector or a hash set.
template <class TTags>
struct TNodeDescriptorView
{
    const TAddressMap& Addresses;
    const std::optional<std::string_view> Host;
    const std::optional<std::string_view> Rack;
    const std::optional<std::string_view> DataCenter;
    const TTags& Tags;
    const std::optional<TInstant> LastSeenTime;

    TNodeDescriptorView(
        const TAddressMap& addresses Y_LIFETIME_BOUND,
        std::optional<std::string_view> host,
        std::optional<std::string_view> rack,
        std::optional<std::string_view> dataCenter,
        const TTags& tags Y_LIFETIME_BOUND,
        std::optional<TInstant> lastSeenTime);
};

////////////////////////////////////////////////////////////////////////////////

//! Network-related node information.
class TNodeDescriptor
{
public:
    TNodeDescriptor();
    TNodeDescriptor(const TNodeDescriptor& other) = default;
    TNodeDescriptor(TNodeDescriptor&& other) = default;
    explicit TNodeDescriptor(const std::string& defaultAddress);
    explicit TNodeDescriptor(const std::optional<std::string>& defaultAddress);
    explicit TNodeDescriptor(
        TAddressMap addresses,
        const std::optional<std::string>& host = {},
        const std::optional<std::string>& rack = {},
        const std::optional<std::string>& dc = {},
        const std::vector<std::string>& tags = {},
        std::optional<TInstant> lastSeenTime = {});

    template <class TTags>
    explicit TNodeDescriptor(const TNodeDescriptorView<TTags>& descriptor);

    TNodeDescriptor& operator=(const TNodeDescriptor& other) = default;
    TNodeDescriptor& operator=(TNodeDescriptor&& other) noexcept = default;

    TNodeDescriptorView<std::vector<std::string>> GetView() const Y_LIFETIME_BOUND;

    bool IsNull() const;

    const TAddressMap& Addresses() const;

    const std::string& GetDefaultAddress() const;

    const std::string& GetAddressOrThrow(const TNetworkPreferenceList& networks) const;

    std::optional<std::string> FindAddress(const TNetworkPreferenceList& networks) const;

    const std::optional<std::string>& GetHost() const;
    const std::optional<std::string>& GetRack() const;
    const std::optional<std::string>& GetDataCenter() const;

    const std::vector<std::string>& GetTags() const;

    //! GetLastSeenTime returns last instant when node was seen online on some master.
    /*!
     *  Might be used for cheap and dirty availability check.
     *  This field is not persisted.
     */
    std::optional<TInstant> GetLastSeenTime() const;
    void UpdateLastSeenTime(TInstant at) const;

    void Persist(const TStreamPersistenceContext& context);

    friend void SerializeFragment(const TNodeDescriptor& descriptor, NYson::IYsonConsumer* consumer);
    friend void DeserializeFragment(TNodeDescriptor& descriptor, NYTree::INodePtr node);

private:
    TAddressMap Addresses_;
    std::string DefaultAddress_;
    std::optional<std::string> Host_;
    std::optional<std::string> Rack_;
    std::optional<std::string> DataCenter_;
    std::vector<std::string> Tags_;

    // Not persisted.
    mutable TCopyableAtomic<TCpuInstant> LastSeenTime_;
};

const std::string& NullNodeAddress();
const TNodeDescriptor& NullNodeDescriptor();

////////////////////////////////////////////////////////////////////////////////

bool operator==(const TNodeDescriptor& lhs, const TNodeDescriptor& rhs);
bool operator==(const TNodeDescriptor& lhs, const NProto::TNodeDescriptor& rhs);

void Serialize(
    const TNodeDescriptor& descriptor,
    NYson::IYsonConsumer* consumer);

void FormatValue(TStringBuilderBase* builder, const TNodeDescriptor& descriptor, TStringBuf spec);

// Accessors for some well-known addresses.
std::optional<std::string> FindDefaultAddress(const TAddressMap& addresses);
const std::string& GetDefaultAddress(const TAddressMap& addresses);
const std::string& GetDefaultAddress(const NProto::TAddressMap& addresses);

const std::string& GetAddressOrThrow(const TAddressMap& addresses, const TNetworkPreferenceList& networks);
std::optional<std::string> FindAddress(const TAddressMap& addresses, const TNetworkPreferenceList& networks);

const TAddressMap& GetAddressesOrThrow(const TNodeAddressMap& nodeAddresses, EAddressType type);

//! Keep the items in this particular order: the further the better.
DEFINE_ENUM(EAddressLocality,
    (None)
    (SameDataCenter)
    (SameRack)
    (SameHost)
);

EAddressLocality ComputeAddressLocality(const TNodeDescriptor& first, const TNodeDescriptor& second);

namespace NProto {

void ToProto(NNodeTrackerClient::NProto::TAddressMap* protoAddresses, const NNodeTrackerClient::TAddressMap& addresses);
void FromProto(NNodeTrackerClient::TAddressMap* addresses, const NNodeTrackerClient::NProto::TAddressMap& protoAddresses);

void ToProto(NNodeTrackerClient::NProto::TNodeAddressMap* proto, const NNodeTrackerClient::TNodeAddressMap& nodeAddresses);
void FromProto(NNodeTrackerClient::TNodeAddressMap* nodeAddresses, const NNodeTrackerClient::NProto::TNodeAddressMap& proto);

//! Replaces the destination descriptor contents.
void ToProto(NNodeTrackerClient::NProto::TNodeDescriptor* protoDescriptor, const NNodeTrackerClient::TNodeDescriptor& descriptor);

//! Replaces the destination descriptor contents.
template <class TTags>
void ToProto(
    NNodeTrackerClient::NProto::TNodeDescriptor* protoDescriptor,
    const NNodeTrackerClient::TNodeDescriptorView<TTags>& descriptor);

void FromProto(NNodeTrackerClient::TNodeDescriptor* descriptor, const NNodeTrackerClient::NProto::TNodeDescriptor& protoDescriptor);

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerClient

template <>
struct THash<NYT::NNodeTrackerClient::TNodeDescriptor>
{
    size_t operator()(const NYT::NNodeTrackerClient::TNodeDescriptor& value) const;
};

namespace NYT::NNodeTrackerClient {

////////////////////////////////////////////////////////////////////////////////

//! Caches node descriptors obtained by fetch requests.
/*!
 *  \note
 *  Thread affinity: thread-safe
 */
class TNodeDirectory
    : public TRefCounted
{
public:
    void MergeFrom(const NProto::TNodeDirectory& source);
    void MergeFrom(const TNodeDirectoryPtr& source);
    void DumpTo(NProto::TNodeDirectory* destination);
    void Serialize(NYson::IYsonConsumer* consumer) const;

    void AddDescriptor(TNodeId id, const TNodeDescriptor& descriptor);

    const TNodeDescriptor* FindDescriptor(TNodeId id) const;
    const TNodeDescriptor& GetDescriptor(TNodeId id) const;
    TFuture<const TNodeDescriptor*> GetAsyncDescriptor(TNodeId id);
    const TNodeDescriptor& GetDescriptor(NChunkClient::TChunkReplica replica) const;
    std::vector<TNodeDescriptor> GetDescriptors(const NChunkClient::TChunkReplicaList& replicas) const;
    std::vector<std::pair<NNodeTrackerClient::TNodeId, TNodeDescriptor>> GetAllDescriptors() const;

    const TNodeDescriptor* FindDescriptor(const std::string& address);
    const TNodeDescriptor& GetDescriptor(const std::string& address);

    void Save(TStreamSaveContext& context) const;
    void Load(TStreamLoadContext& context);

private:
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, SpinLock_);
    THashMap<TNodeId, const TNodeDescriptor*> IdToDescriptor_;
    THashMap<std::string, const TNodeDescriptor*> AddressToDescriptor_;
    THashSet<TNodeDescriptor> Descriptors_;

    THashMap<TNodeId, TPromise<const TNodeDescriptor*>> IdToPromise_;

    bool CheckNodeDescriptor(TNodeId id, const TNodeDescriptor& descriptor);
    void DoAddDescriptor(TNodeId id, const TNodeDescriptor& descriptor);
    bool CheckNodeDescriptor(TNodeId id, const NProto::TNodeDescriptor& descriptor);
    void DoAddDescriptor(TNodeId id, const NProto::TNodeDescriptor& protoDescriptor);
    void DoCaptureAndAddDescriptor(TNodeId id, TNodeDescriptor&& descriptorHolder);

    void OnDescriptorAdded(TNodeId id, const TNodeDescriptor* descriptor);
};

void Serialize(const TNodeDirectory& nodeDirectory, NYson::IYsonConsumer* consumer);

DEFINE_REFCOUNTED_TYPE(TNodeDirectory)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NNodeTrackerClient

#define NODE_DIRECTORY_INL_H_
#include "node_directory-inl.h"
#undef NODE_DIRECTORY_INL_H_
