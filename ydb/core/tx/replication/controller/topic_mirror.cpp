#include "topic_mirror.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/control_plane.h>

#include <library/cpp/string_utils/url/url.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/vector.h>

#include <algorithm>
#include <ranges>

namespace NKikimr::NReplication::NController {

namespace {

TString ParseEndpoint(TStringBuf endpoint, TStringBuf& host, ui16& port) {
    TStringBuf scheme;
    if (!TryGetSchemeHostAndPort(endpoint, scheme, host, port)
        || !scheme.empty()
        || host.empty()
        || !port
        || GetHostAndPort(endpoint) != endpoint)
    {
        return "Invalid source endpoint";
    }

    if (host.StartsWith('[') && (host.size() <= 2 || host.find(']') != host.size() - 1)) {
        return "Invalid source endpoint";
    }

    return {};
}

TString PatchMirrorConfig(NKikimrPQ::TMirrorPartitionConfig& config,
        const NKikimrReplication::TConnectionParams& params, const TString& srcPath)
{
    if (params.HasCaCert()) {
        return "Custom source CA certificates are not supported by Topic mirroring";
    }

    TStringBuf host;
    ui16 parsedPort = 0;
    if (auto error = ParseEndpoint(params.GetEndpoint(), host, parsedPort)) {
        return error;
    }

    config.SetEndpoint(TString(host));
    config.SetEndpointPort(parsedPort);
    config.SetTopic(srcPath);
    config.SetDatabase(params.GetDatabase());
    config.SetUseSecureConnection(params.GetEnableSsl());
    config.SetMirrorConsumerOffsets(true);

    auto& credentials = *config.MutableCredentials();
    switch (params.GetCredentialsCase()) {
    case NKikimrReplication::TConnectionParams::CREDENTIALS_NOT_SET:
        credentials.SetOauthToken("");
        break;
    case NKikimrReplication::TConnectionParams::kOAuthToken: {
        const auto& token = params.GetOAuthToken();
        if (!token.GetTokenSecretName().empty()) {
            credentials.SetOauthTokenSecretName(token.GetTokenSecretName());
        } else if (token.HasToken()) {
            credentials.SetOauthToken(token.GetToken());
        } else {
            return "Source OAuth credentials must contain a token or secret reference";
        }
        break;
    }
    default:
        return "Topic mirroring supports OAuth source credentials only";
    }

    return {};
}

} // anonymous namespace

Ydb::Topic::CreateTopicRequest BuildTopicMirrorRequest(const NYdb::NTopic::TTopicDescription& description,
        const TString& consumer)
{
    Ydb::Topic::CreateTopicRequest request;
    description.SerializeTo(request);

    // Mirroring uses the effective read quota reported by the source.
    const auto& source = NYdb::TProtoAccessor::GetProto(description);
    request.set_partition_total_read_speed_bytes_per_second(source.partition_total_read_speed_bytes_per_second());

    request.mutable_attributes()->erase("_ydb_replication_consumer");
    // Source write restrictions must not block writes by the destination mirrorer.
    request.mutable_attributes()->erase("_write_mode");
    // Federated DescribeTopic returns the public name (e.g. shared/<uuid>),
    // while the controller stores the consumer name without that prefix.
    const auto replicationConsumer = source.attributes().find("_ydb_replication_consumer");
    EraseIf(*request.mutable_consumers(), [&](const auto& item) {
        return item.name() == consumer
            || (replicationConsumer != source.attributes().end() && item.name() == replicationConsumer->second);
    });

    return request;
}

bool CheckTopicSwitchoverGraph(const NYdb::NTopic::TTopicDescription& source,
        const NYdb::NTopic::TTopicDescription& destination, TString& error)
{
    if (source.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
        != destination.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()) {
        error = "Topic switchover requires matching auto-partitioning strategies";
        return false;
    }

    const auto& sourcePartitions = source.GetPartitions();
    const auto& destinationPartitions = destination.GetPartitions();
    if (sourcePartitions.size() != destinationPartitions.size()) {
        error = "Topic switchover partition graph mismatch: different partition counts";
        return false;
    }

    THashMap<ui64, const NYdb::NTopic::TPartitionInfo*> sourceById;
    for (const auto& partition : sourcePartitions) {
        if (!sourceById.emplace(partition.GetPartitionId(), &partition).second) {
            error = "Topic switchover partition graph mismatch: duplicate source partition ID";
            return false;
        }
    }

    for (const auto& partition : destinationPartitions) {
        const auto it = sourceById.find(partition.GetPartitionId());
        if (it == sourceById.end()) {
            error = TStringBuilder() << "Topic switchover partition graph mismatch: unexpected destination partition "
                << partition.GetPartitionId();
            return false;
        }
        const auto& expected = *it->second;
        if (partition.GetActive() != expected.GetActive()
            || !std::ranges::is_permutation(partition.GetParentPartitionIds(), expected.GetParentPartitionIds())
            || !std::ranges::is_permutation(partition.GetChildPartitionIds(), expected.GetChildPartitionIds())
            || partition.GetFromBound() != expected.GetFromBound()
            || partition.GetToBound() != expected.GetToBound())
        {
            error = TStringBuilder() << "Topic switchover partition graph mismatch at partition "
                << partition.GetPartitionId();
            return false;
        }
        sourceById.erase(it);
    }

    return true;
}

bool IsTopicSplitBootstrapEnabled() {
    const auto& flags = AppData()->FeatureFlags;
    return flags.GetEnableSplitTopicBootstrap() && flags.GetEnableMirroredTopicSplitMerge();
}

bool IsSplitBootstrapRoot(const NKikimrSchemeOp::TPersQueueGroupDescription& topic) {
    if (topic.PartitionsSize() != 1 || topic.GetTotalGroupCount() != 1 || topic.GetNextPartitionId() != 1
        || topic.GetPQTabletConfig().GetPartitionStrategy().GetPartitionStrategyType() != NKikimrPQ::TPQTabletConfig::CAN_SPLIT)
    {
        return false;
    }

    const auto& root = topic.GetPartitions(0);
    return root.GetPartitionId() == 0
        && root.GetTabletId() != 0
        && root.GetStatus() == NKikimrPQ::ETopicPartitionStatus::Active
        && root.ParentPartitionIdsSize() == 0
        && root.ChildPartitionIdsSize() == 0
        && !root.GetKeyRange().HasFromBound()
        && !root.GetKeyRange().HasToBound();
}

bool HasTopicSplitHistory(const NYdb::NTopic::TTopicDescription& description) {
    return AnyOf(description.GetPartitions(), [](const auto& partition) {
        return !partition.GetParentPartitionIds().empty() || !partition.GetChildPartitionIds().empty();
    });
}

TString BuildTopicSplitBootstrap(const NYdb::NTopic::TTopicDescription& description,
        NKikimrPQ::TTopicSplitBootstrap* plan)
{
    if (description.GetPartitioningSettings().GetAutoPartitioningSettings().GetStrategy()
        != NYdb::NTopic::EAutoPartitioningStrategy::ScaleUp)
    {
        return "Split topic bootstrap requires scale-up partitioning";
    }

    const auto& partitions = description.GetPartitions();
    if (partitions.empty() || partitions.size() > NPQ::MAX_TOPIC_PARTITIONS) {
        return "Split topic bootstrap requires a complete partition history within the partition limit";
    }

    TVector<const NYdb::NTopic::TPartitionInfo*> byId(partitions.size(), nullptr);
    for (const auto& partition : partitions) {
        const auto id = partition.GetPartitionId();
        if (id >= byId.size() || byId[id]) {
            return "Split topic bootstrap requires contiguous unique partition IDs";
        }
        byId[id] = &partition;
    }

    const auto& root = *byId[0];
    if (!root.GetParentPartitionIds().empty() || root.GetFromBound() || root.GetToBound()) {
        return "Split topic bootstrap requires a single unbounded root partition";
    }

    for (const auto* partition : byId) {
        const auto id = partition->GetPartitionId();
        const auto parents = partition->GetParentPartitionIds();
        if (id > 0) {
            if (parents.size() != 1 || parents.front() >= id) {
                return "Split topic bootstrap requires a complete binary split history without merges";
            }
            const auto children = byId[parents.front()]->GetChildPartitionIds();
            if (Find(children, id) == children.end()) {
                return "Split topic bootstrap requires consistent parent and child links";
            }
        }

        const auto children = partition->GetChildPartitionIds();
        if (partition->GetActive() && children.empty()) {
            continue;
        }
        if (partition->GetActive() || children.size() != 2) {
            return "Split topic bootstrap requires two children for each retired partition";
        }
        const auto first = std::min(children[0], children[1]);
        const auto last = std::max(children[0], children[1]);
        if (first <= id || last >= byId.size() || last != first + 1) {
            return "Split topic bootstrap requires consecutive child IDs";
        }

        const auto* left = byId[children[0]];
        const auto* right = byId[children[1]];
        if (left->GetFromBound() != partition->GetFromBound()) {
            std::swap(left, right);
        }
        const auto& boundary = left->GetToBound();
        if (!boundary || boundary->empty() || left->GetFromBound() != partition->GetFromBound()
            || right->GetFromBound() != boundary || right->GetToBound() != partition->GetToBound()
            || (partition->GetFromBound() && *boundary <= *partition->GetFromBound())
            || (partition->GetToBound() && *boundary >= *partition->GetToBound()))
        {
            return "Split topic bootstrap requires child key ranges that divide their parent";
        }
        const auto leftParents = left->GetParentPartitionIds();
        const auto rightParents = right->GetParentPartitionIds();
        if (leftParents.size() != 1 || leftParents.front() != id
            || rightParents.size() != 1 || rightParents.front() != id)
        {
            return "Split topic bootstrap requires consistent parent and child links";
        }

        if (plan) {
            const auto& stats = partition->GetPartitionStats();
            if (!stats || (stats->GetEndOffset() && stats->GetStartOffset() >= stats->GetEndOffset())) {
                return "Split topic bootstrap requires a known end offset and retained data for a nonempty retired partition";
            }
            auto* split = plan->AddSplits();
            split->SetParentId(id);
            split->SetLeftChildId(left->GetPartitionId());
            split->SetRightChildId(right->GetPartitionId());
            split->SetBoundary(boundary->data(), boundary->size());
            split->SetParentEndOffset(stats->GetEndOffset());
        }
    }

    return {};
}

TTopicMirrorSettings::TTopicMirrorSettings()
    : Config(std::make_unique<NKikimrPQ::TMirrorPartitionConfig>())
{
}

TTopicMirrorSettings::TTopicMirrorSettings(const NKikimrReplication::TConnectionParams& params,
        const TString& srcPath, const TString& consumer)
    : TTopicMirrorSettings()
{
    Config->SetConsumer(consumer);
    Error = PatchMirrorConfig(*Config, params, srcPath);
}

TTopicMirrorSettings::TTopicMirrorSettings(TTopicMirrorSettings&&) noexcept = default;
TTopicMirrorSettings::~TTopicMirrorSettings() = default;

}
