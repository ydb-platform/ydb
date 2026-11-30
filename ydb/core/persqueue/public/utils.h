#pragma once

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/public/api/protos/draft/persqueue_error_codes.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/datetime/base.h>
#include <util/string/builder.h>

#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <unordered_map>
#include <vector>

namespace NKikimrPQ {

class TUpdateBalancerConfig;
class TPartitionOperation;

} // namespace NKikimrPQ

namespace NKikimr::NPQ {

ui64 TopicPartitionReserveSize(const NKikimrPQ::TPQTabletConfig& config);
ui64 TopicPartitionReserveThroughput(const NKikimrPQ::TPQTabletConfig& config);

bool MirroringEnabled(const NKikimrPQ::TPQTabletConfig& config);
bool ReplicationEnabled(const NKikimrPQ::TPQTabletConfig& config);
bool SplitMergeEnabled(const NKikimrPQ::TPQTabletConfig& config);

// The same classification is used for admission at the tablet and for draining
// already accepted immediate/distributed work inside a partition.
bool IsDataReadOnlyClientOperation(const NKikimrPQ::TPartitionOperation& operation,
    const NKikimrPQ::TPQTabletConfig& config, bool asyncReplication);

// Empty when writes are allowed. WRITE_UNAVAILABLE is retryable, WRITE_PROHIBITED is not.
struct TWriteModeError {
    NPersQueue::NErrorCode::EErrorCode Code;
    Ydb::StatusIds::StatusCode Status;
    TString Reason;
};

std::optional<TWriteModeError> GetWriteModeError(const NKikimrPQ::TPQTabletConfig& config);

size_t CountActivePartitions(const ::google::protobuf::RepeatedPtrField< ::NKikimrPQ::TPQTabletConfig_TPartition >& partitions);

ui64 PutUnitsSize(const ui64 size);

TString SourceIdHash(const TString& sourceId);

void Migrate(NKikimrPQ::TPQTabletConfig& config);

TString NormalizeDlqTopicPath(const TString& dlq, const TString& database);

bool HasConsumer(const NKikimrPQ::TPQTabletConfig& config, const TString& consumerName);
const NKikimrPQ::TPQTabletConfig::TConsumer* GetConsumer(const NKikimrPQ::TPQTabletConfig& config, const TString& consumerName);
NKikimrPQ::TPQTabletConfig::TConsumer* GetConsumer(NKikimrPQ::TPQTabletConfig& config, const TString& consumerName);
size_t ConsumerCount(const NKikimrPQ::TPQTabletConfig& config);

const NKikimrPQ::TPQTabletConfig::TPartition* GetPartitionConfig(const NKikimrPQ::TPQTabletConfig& config, const ui32 partitionId);

// Read quota entry (per consumer or, for CLIENTID_WITHOUT_CONSUMER, for reading a partition without a consumer)
// stored in TPartitionConfig.ReadQuota keyed by ClientId.
const NKikimrPQ::TPartitionConfig::TReadQuota* GetReadQuota(const NKikimrPQ::TPQTabletConfig& config, const TString& clientId);
NKikimrPQ::TPartitionConfig::TReadQuota* GetOrAddReadQuota(NKikimrPQ::TPQTabletConfig& config, const TString& clientId);
void ClearReadQuotaExceptWithoutConsumer(NKikimrPQ::TPQTabletConfig& config);

// The graph of split-merge operations.
class TPartitionGraph {
public:
    using TPtr = std::shared_ptr<TPartitionGraph>;

    struct Node {

        Node() = default;
        Node(Node&&) = default;
        Node(ui32 id, ui64 tabletId);
        Node(ui32 id, ui64 tabletId, const TString& from, const TString& to, TInstant creationTime);

        ui32 Id;
        ui64 TabletId;
        TString From;
        TString To;
        TInstant CreationTime;

        // Direct parents of this node
        std::vector<Node*> DirectParents;
        // Direct children of this node
        std::vector<Node*> DirectChildren;
        // All parents include parents of parents and so on
        std::set<Node*> AllParents;
        // All children include children of children and so on
        std::set<Node*> AllChildren;

        bool IsRoot() const;
        bool IsParent(ui32 partitionId) const;
    };

    TPartitionGraph();
    TPartitionGraph(std::unordered_map<ui32, Node>&& partitions);

    const Node* GetPartition(ui32 id) const;
    std::set<ui32> GetActiveChildren(ui32 id) const;

    void Travers(const std::function<bool (ui32 id)>& func) const;
    void Travers(ui32 id, const std::function<bool (ui32 id)>& func, bool includeSelf = false) const;

    bool Empty() const;
    operator bool() const;

    TString DebugString() const;

    std::vector<ui32> GetRootPartitions() const;
private:
    std::unordered_map<ui32, Node> Partitions;
};

TPartitionGraph MakePartitionGraph(const NKikimrPQ::TPQTabletConfig& config);
TPartitionGraph MakePartitionGraph(const NKikimrPQ::TUpdateBalancerConfig& config);
TPartitionGraph MakePartitionGraph(const NKikimrSchemeOp::TPersQueueGroupDescription& config);

TPartitionGraph::TPtr MakeSharedPartitionGraph(const NKikimrPQ::TPQTabletConfig& config);
TPartitionGraph::TPtr MakeSharedPartitionGraph(const NKikimrSchemeOp::TPersQueueGroupDescription& config);

Y_PURE_FUNCTION bool PreciseReadFromTimestampBehaviourEnabled(const NKikimr::TAppData& appData);

} // namespace NKikimr::NPQ
