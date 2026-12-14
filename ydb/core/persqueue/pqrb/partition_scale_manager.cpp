#include "partition_scale_manager.h"
#include "read_balancer_log.h"

#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <fmt/format.h>
#include <algorithm>
#include <ranges>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PERSQUEUE_READ_BALANCER

namespace NKikimr {
namespace NPQ {


TPartitionScaleManager::TPartitionScaleManager(
    const TString& topicName,
    const TString& topicPath,
    const TString& databasePath,
    ui64 pathId,
    int version,
    const NKikimrPQ::TPQTabletConfig& config,
    const TPartitionGraph& partitionGraph
)
    : TLogPrefix(NKikimrServices::PERSQUEUE_READ_BALANCER)
    , TopicName(topicName)
    , TopicPath(topicPath)
    , DatabasePath(databasePath)
    , BalancerConfig(pathId, version, config)
    , PartitionGraph(partitionGraph)
{
    UpdateBalancerConfig(pathId, version, config);
}

TStructuredMessage TPartitionScaleManager::LogPrefix() const {
    return YDB_LOG_CREATE_MESSAGE(
        {"className", "TPartitionScaleManager"},
        {"topic", TopicName});
}

void TPartitionScaleManager::HandleScaleStatusChange(const ui32 partitionId, NKikimrPQ::EScaleStatus scaleStatus,
    TMaybe<NKikimrPQ::TPartitionScaleParticipants> participants,
    TMaybe<TString> splitBoundary,
    const TActorContext& ctx) {
    LOG_D("Handle HandleScaleStatusChange. Scale", {"status", NKikimrPQ::EScaleStatus_Name(scaleStatus)});
    if (scaleStatus == NKikimrPQ::EScaleStatus::NEED_SPLIT) {
        LOG_D("::HandleScaleStatusChange need to split partition", {"partitionId", partitionId});
        TPartitionScaleOperationInfo op{
            .PartitionId = partitionId,
            .PartitionScaleParticipants = std::move(participants),
            .SplitBoundary = std::move(splitBoundary)
        };
        PartitionsToSplit.insert_or_assign(partitionId, std::move(op));
        TrySendScaleRequest(ctx);
    } else {
        PartitionsToSplit.erase(partitionId);
    }
}

void TPartitionScaleManager::TrySendScaleRequest(const TActorContext& ctx) {
    TInstant delayDeadline = LastResponseTime + RequestTimeout;
    if (!BalancerConfig.ScalingEnabled || DatabasePath.empty() || RequestInflight || delayDeadline > ctx.Now()) {
        return;
    }

    auto splitMergeRequest = BuildScaleRequest(ctx);
    if (splitMergeRequest.Empty()) {
        LOG_D("SplitMergeRequest empty");
        return;
    }

    RequestInflight = true;
    LOG_D("Send split request");
    CurrentScaleRequest = ctx.Register(new TPartitionScaleRequest(
        TopicName,
        TopicPath,
        DatabasePath,
        BalancerConfig.PathId,
        BalancerConfig.PathVersion,
        splitMergeRequest.Split,
        splitMergeRequest.Merge,
        splitMergeRequest.SetBoundary,
        ctx.SelfID
    ));
}

void TPartitionScaleManager::TrySendConfigUpdate(NKikimrPQ::TPQTabletConfig config, const TActorContext& ctx,
                                                TMaybe<ui32> totalGroupCount) {
    if (DatabasePath.empty() || RequestInflight || LastResponseTime + RequestTimeout > ctx.Now()) {
        return;
    }

    RequestInflight = true;
    LOG_D("Send replicated config update", {"version", config.GetReplicatedConfigVersion()});
    CurrentScaleRequest = ctx.Register(new TPartitionScaleRequest(
        TopicName,
        TopicPath,
        DatabasePath,
        BalancerConfig.PathId,
        BalancerConfig.PathVersion,
        {}, {}, {},
        ctx.SelfID,
        MakeMaybe(std::move(config)),
        totalGroupCount
    ));
}


using TPartitionSplit = NKikimrSchemeOp::TPersQueueGroupDescription_TPartitionSplit;
using TPartitionMerge = NKikimrSchemeOp::TPersQueueGroupDescription_TPartitionMerge;

const TString ToHex(const TString& value) {
    return TStringBuilder() << HexText(TBasicStringBuf(value));
}

struct TPartitionScaleManager::TBuildSplitScaleRequestResult {
    TMaybe<TPartitionSplit> Split;
    bool Remove = false;
};

std::vector<ui32> TPartitionScaleManager::ReorderSplits() const {
    // try to avoid gaps by using partitions with smaller children id
    auto proj = [this](ui32 partitionId) {
        const TPartitionScaleOperationInfo& info = PartitionsToSplit.at(partitionId);
        if (info.PartitionScaleParticipants.Defined()) {
            const auto& childPartitionIds = info.PartitionScaleParticipants->GetChildPartitionIds();
            if (!childPartitionIds.empty()) {
                ui32 minChildPartitionId = std::ranges::min(childPartitionIds);
                return std::make_tuple(minChildPartitionId, info.PartitionId);
            }
        }
        return std::make_tuple(info.PartitionId, info.PartitionId);
    };
    std::vector<ui32> result;
    result.reserve(PartitionsToSplit.size());
    for (const auto& [partitionId, _] : PartitionsToSplit) {
        result.push_back(partitionId);
    }
    std::ranges::sort(result, {}, proj);
    return result;
}

TPartitionScaleManager::TScaleRequest TPartitionScaleManager::BuildScaleRequest(const TActorContext&) {
    const size_t allowedSplitsCountLimit = BalancerConfig.MaxActivePartitions > BalancerConfig.CurPartitions ? BalancerConfig.MaxActivePartitions - BalancerConfig.CurPartitions : 0;
    size_t allowedSplitsCount = allowedSplitsCountLimit;

    auto boundsToApply = BuildSetBoundaryRequest(allowedSplitsCount);
    if (!boundsToApply.Empty()) {
        // Root partitions boundary reset is a rare operation.
        // We should not mix them with other split/merge operations, as they may depend on non-existent partitions.
        return {
            .SetBoundary = std::move(boundsToApply.Requests),
        };
    }

    auto mergesToApply = BuildMergeRequest(allowedSplitsCount);
    auto splitsToApply = BuildSplitRequest(allowedSplitsCount);

    LOG_D("Scale request", {"splits", splitsToApply.Requests.size()},
        {"unprocessed", splitsToApply.Unprocessed},
        {"splitsLimit", allowedSplitsCountLimit},
        {"merges", mergesToApply.Requests.size()});

    return {
        .Split = std::move(splitsToApply.Requests),
        .Merge = std::move(mergesToApply.Requests),
        .SetBoundary = std::move(boundsToApply.Requests),
    };
}

TPartitionScaleManager::TRequests<TPartitionScaleManager::TPartitionBoundary> TPartitionScaleManager::BuildSetBoundaryRequest(size_t& allowedSplitsCount) {
    std::vector<TPartitionBoundary> boundsToApply;
    UpdateMirrorRootPartitionsSet();
    if (RootPartitionsToCreate.has_value() && !RootPartitionsToCreate->empty()) {
        size_t modifyPartitions = 0;
        size_t createPartitions = 0;
        for (const auto& p : RootPartitionsToCreate.value()) {
            TPartitionBoundary part;
            part.SetPartition(p.Id);
            if (p.FromBound.has_value()) {
                part.MutableKeyRange()->SetFromBound(TString{p.FromBound.value()});
            }
            if (p.ToBound.has_value()) {
                part.MutableKeyRange()->SetToBound(TString{p.ToBound.value()});
            }
            part.SetCreatePartition(p.Action == NMirror::EPartitionAction::Create);
            size_t cost = (p.Action == NMirror::EPartitionAction::Create) ? 1 : 0;
            modifyPartitions += (p.Action == NMirror::EPartitionAction::Modify) ? 1 : 0;
            createPartitions += (p.Action == NMirror::EPartitionAction::Create) ? 1 : 0;
            if (allowedSplitsCount >= cost) {
                allowedSplitsCount -= cost;
                boundsToApply.push_back(std::move(part));
            } else {
                LOG_W("MaxActivePartitions is too low to recreate root partitions from the mirror source topic", {"maxActivePartitions", BalancerConfig.MaxActivePartitions},
                    {"createPartitions", RootPartitionsToCreate->size()});
                // don't send request at all, if there is not enough quota
                return {
                    .Unprocessed = RootPartitionsToCreate->size(),
                };
            }
        }
        LOG_D("Set partition boundaries requsts", {"modify", modifyPartitions},
            {"create", createPartitions});
    }
    return {
        .Requests = std::move(boundsToApply),
        .Unprocessed = 0,
    };
}

ui32 TPartitionScaleManager::FirstFreePartitionId() const {
    ui32 id = 0;
    while (PartitionGraph.GetPartition(id) != nullptr) {
        if (id == Max<ui32>()) {
            return id;
        }
        ++id;
    }
    return id;
}

bool TPartitionScaleManager::PrescribedChildrenContinueSequence(const TPartitionSplit& split, ui32 nextPartitionId, ui32& nextAfter) const {
    // Splits without prescribed ids take the next free ids inside SchemeShard.
    if (split.ChildPartitionIdsSize() == 0) {
        nextAfter = nextPartitionId;
        return true;
    }

    std::vector<ui32> freshChildren;
    freshChildren.reserve(split.ChildPartitionIdsSize());
    for (const ui32 childId : split.GetChildPartitionIds()) {
        if (PartitionGraph.GetPartition(childId) == nullptr) {
            freshChildren.push_back(childId);
        }
    }
    if (freshChildren.empty()) {
        nextAfter = nextPartitionId;
        return true;
    }

    std::ranges::sort(freshChildren);
    for (size_t i = 0; i < freshChildren.size(); ++i) {
        if (freshChildren[i] != nextPartitionId + static_cast<ui32>(i)) {
            return false;
        }
    }
    nextAfter = nextPartitionId + static_cast<ui32>(freshChildren.size());
    return true;
}

TPartitionScaleManager::TRequests<TPartitionScaleManager::TPartitionSplit> TPartitionScaleManager::BuildSplitRequest(size_t& allowedSplitsCount) {
    std::vector<TPartitionSplit> splitsToApply;
    const std::vector splitCandidates = ReorderSplits();
    size_t checkedSplits = 0;
    // SchemeShard rejects the whole alter when prescribed child ids skip a free id
    // ("Gap in the partition indices"). Parents finish reading out of id order, so a
    // later split (children 32, 33) can be pending before the one that creates 28, 29.
    // Send only the contiguous prefix and leave the rest pending.
    ui32 nextPartitionId = FirstFreePartitionId();
    for (const ui32 partitionId : splitCandidates) {
        if (allowedSplitsCount <= 0) {
            break;
        }
        auto it = PartitionsToSplit.find(partitionId);
        if (it == PartitionsToSplit.end()) {
            ++checkedSplits;
            continue;
        }
        TBuildSplitScaleRequestResult req = BuildSplitScaleRequest(it->second);
        if (req.Remove) {
            PartitionsToSplit.erase(partitionId);
        }
        if (!req.Split) {
            ++checkedSplits;
            continue;
        }
        ui32 nextAfter = nextPartitionId;
        if (!PrescribedChildrenContinueSequence(*req.Split, nextPartitionId, nextAfter)) {
            LOG_D("Postpone split to keep prescribed partition ids contiguous",
                {"partition", partitionId},
                {"nextPartitionId", nextPartitionId},
                {"firstChild", req.Split->GetChildPartitionIds(0)});
            break;
        }
        splitsToApply.push_back(std::move(*req.Split));
        nextPartitionId = nextAfter;
        --allowedSplitsCount;
        ++checkedSplits;
    }
    return {
        .Requests = std::move(splitsToApply),
        .Unprocessed = splitCandidates.size() - checkedSplits,
    };
}

TPartitionScaleManager::TRequests<TPartitionScaleManager::TPartitionMerge> TPartitionScaleManager::BuildMergeRequest(size_t& allowedSplitsCount) {
    Y_UNUSED(allowedSplitsCount);
    return {};
}


TPartitionScaleManager::TBuildSplitScaleRequestResult TPartitionScaleManager::BuildSplitScaleRequest(const TPartitionScaleOperationInfo& splitParameters) const {
    const ui32 partitionId = splitParameters.PartitionId;
    if (MirroredFromSomewhere)  {
        if (!AppData()->FeatureFlags.GetEnableMirroredTopicSplitMerge()) {
            LOG_D("Split request for mirrored topic is disabled", {"partition", partitionId});
            return {.Split = Nothing(), .Remove = false};
        }
        if (!splitParameters.PartitionScaleParticipants.Defined()) {
            LOG_N("Split request for mirrored topic doesn't have prescribed partition ids", {"partition", partitionId});
            return {.Split = Nothing(), .Remove = true};
        }
    }
    const auto* node = PartitionGraph.GetPartition(partitionId);
    if (node == nullptr) {
        if (splitParameters.PartitionScaleParticipants.Defined()) {
            LOG_N("Attempt to split partition that was not created yet", {"partition", partitionId});
            return {.Split = Nothing(), .Remove = false};
        } else {
            LOG_E("Partition not found", {"partition", partitionId});
            return {.Split = Nothing(), .Remove = true};
        }
    }
    if (node->DirectChildren.empty()) {
        // The end-session event supplies IDs but does not carry the historical key boundary.
        for (const auto& historicalSplit : SplitBootstrap.GetSplits()) {
            if (historicalSplit.GetParentId() != partitionId) {
                continue;
            }

            const auto& children = splitParameters.PartitionScaleParticipants->GetChildPartitionIds();
            const auto left = historicalSplit.GetLeftChildId();
            const auto right = historicalSplit.GetRightChildId();
            if (children.size() != 2 || !((children[0] == left && children[1] == right)
                || (children[0] == right && children[1] == left))
                || PartitionGraph.GetPartition(left) || PartitionGraph.GetPartition(right))
            {
                LOG_E("Historical split conflicts with the destination or current source topology",
                    {"partition", partitionId});
                return {.Split = Nothing(), .Remove = true};
            }

            TPartitionSplit split;
            split.set_partition(partitionId);
            split.set_splitboundary(historicalSplit.GetBoundary());
            split.add_childpartitionids(left);
            split.add_childpartitionids(right);
            return {.Split = std::move(split), .Remove = false};
        }

        auto from = node->From;
        auto to = node->To;
        auto mid = splitParameters.SplitBoundary ? *splitParameters.SplitBoundary : MiddleOf(from, to);
        if (mid.empty()) {
            LOG_E("Wrong partition key range. Can't get mid", {"partition", partitionId});
            return {.Split = Nothing(), .Remove = true};
        }

        if (splitParameters.PartitionScaleParticipants.Defined() && splitParameters.PartitionScaleParticipants->AdjacentPartitionIdsSize() != 0) {
            LOG_E("Split request cannot have adjacent partitions", {"partition", partitionId});
            return {.Split = Nothing(), .Remove = true};
        }

        LOG_D("Partition split ranges", {"fromHex", ToHex(from)},
            {"toHex", ToHex(to)},
            {"midHex", ToHex(mid)},
            {"partition", partitionId});

        TPartitionSplit split;
        split.set_partition(partitionId);
        split.set_splitboundary(mid);
        if (splitParameters.PartitionScaleParticipants.Defined()) {
            for (const auto& childPartitionId : splitParameters.PartitionScaleParticipants->GetChildPartitionIds()) {
                split.add_childpartitionids(childPartitionId);
                if (const auto* childNode = PartitionGraph.GetPartition(childPartitionId); childNode != nullptr) {
                    LOG_N("Child partition already exists. Performing unordered split", {"childPartition", childPartitionId},
                        {"partition", partitionId});
                    split.set_createrootlevelsibling(true);
                }
            }
        }
        return {.Split = std::move(split), .Remove = false};
    } else {
        if (splitParameters.PartitionScaleParticipants.Defined()) {
            const auto nodeChildrenIds = std::ranges::transform_view(node->DirectChildren, &TPartitionGraph::Node::Id);
            const auto& prescribedChildrenIds = splitParameters.PartitionScaleParticipants->GetChildPartitionIds();
            if (!std::ranges::is_permutation(nodeChildrenIds, prescribedChildrenIds)) {
                const std::string mappingStr = fmt::format("([{}]->[{}])", fmt::join(nodeChildrenIds, ","), fmt::join(prescribedChildrenIds, ","));
                LOG_E("Trying to split partition into different set of children partitions", {"mappingStr", mappingStr},
                    {"partition", partitionId});
            }
        }
        return {.Split = Nothing(), .Remove = true};
    }
}

bool TPartitionScaleManager::IsRequestInflight() const {
    return RequestInflight;
}

void TPartitionScaleManager::HandleScaleRequestResult(TPartitionScaleRequest::TEvPartitionScaleRequestDone::TPtr& ev, const TActorContext& ctx) {
    RequestInflight = false;
    CurrentScaleRequest = {};
    LastResponseTime = ctx.Now();
    auto result = ev->Get();
    LOG_D("HandleScaleRequestResult scale request", {"result", result->Status});
    if (result->Status == TEvTxUserProxy::TResultStatus::ExecComplete
        || result->Status == TEvTxUserProxy::TResultStatus::ExecAlready) {
        RequestTimeout = TDuration::Zero();
        Backoff.Reset();
        TrySendScaleRequest(ctx);
    } else {
        RequestTimeout = Backoff.Next();
        ctx.Schedule(RequestTimeout, new TEvents::TEvWakeup(TRY_SCALE_REQUEST_WAKE_UP_TAG));
    }
}

void TPartitionScaleManager::AbortInflightScaleRequest(const TActorContext& ctx) {
    RequestInflight = false;
    if (CurrentScaleRequest) {
        ctx.Send(CurrentScaleRequest, new TEvents::TEvPoisonPill());
        CurrentScaleRequest = {};
    }
}

void TPartitionScaleManager::ClearMirrorInfo() {
    MirrorTopicDescription.reset();
    RootPartitionsToCreate.reset();
    MirrorTopicError.reset();
}

void TPartitionScaleManager::UpdateMirrorRootPartitionsSet() {
    if (!MirrorTopicDescription.has_value() || !MirroredFromSomewhere) {
        ClearMirrorInfo();
        return;
    }

    NMirror::TMirrorGraphComparisonResult cmp = NMirror::ComparePartitionGraphs(PartitionGraph, MirrorTopicDescription->GetPartitions());
    if (!cmp.RootPartitionsMismatch.has_value()) {
        LOG_D("Topic has all root partitions from the source topic");
        RootPartitionsToCreate.reset();
        MirrorTopicError.reset();
        return;
    }
    auto& rootPartitionsMismatch = cmp.RootPartitionsMismatch.value();
    if (rootPartitionsMismatch.Error.has_value()) {
        LOG_E("Incompatable configuration of root partitions between source and target topics", {"topics", rootPartitionsMismatch.Error.value()});
        RootPartitionsToCreate.reset();
        MirrorTopicError = std::move(*rootPartitionsMismatch.Error);
        return;
    }
    const size_t existingPartitions = std::ranges::count(rootPartitionsMismatch.AlterRootPartitions, NMirror::EPartitionAction::Modify, &NMirror::TPartitionWithBounds::Action);
    const size_t newPartitions = std::ranges::count(rootPartitionsMismatch.AlterRootPartitions, NMirror::EPartitionAction::Create, &NMirror::TPartitionWithBounds::Action);
    LOG_I("Topic has less root partitions than the mirror source", {"existing", existingPartitions},
        {"new", newPartitions});

    RootPartitionsToCreate = std::move(rootPartitionsMismatch.AlterRootPartitions);
    MirrorTopicError.reset();
}

std::expected<void, std::string> TPartitionScaleManager::HandleMirrorTopicDescriptionResult(TEvPQ::TEvMirrorTopicDescription::TPtr& ev, const TActorContext& ctx) {
    if (!MirroredFromSomewhere) {
        ClearMirrorInfo();
    } else {
        auto& description = ev->Get()->Description;
        if (!description.has_value() || !description.value().IsSuccess()) {
            LOG_W("Ignoring invalid mirror source description");
            return {};
        }
        MirrorTopicDescription.emplace(std::move(description->GetTopicDescription()));
    }
    UpdateMirrorRootPartitionsSet();

    if (MirrorTopicError.has_value()) {
        return std::unexpected(MirrorTopicError.value());
    }

    TrySendScaleRequest(ctx);
    return {};
}

void TPartitionScaleManager::Die(const TActorContext& ctx) {
    if (CurrentScaleRequest) {
        ctx.Send(CurrentScaleRequest, new TEvents::TEvPoisonPill());
    }
}

void TPartitionScaleManager::UpdateBalancerConfig(ui64 pathId, int version, const NKikimrPQ::TPQTabletConfig& config) {
    BalancerConfig = TBalancerConfig(pathId, version, config);
    MirroredFromSomewhere = MirroringEnabled(config);
    if (MirroredFromSomewhere && !config.GetReplicationSourceConsumer().empty()
        && config.GetReplicationSourceConsumer() == config.GetPartitionConfig().GetMirrorFrom().GetConsumer())
    {
        SplitBootstrap = config.GetReplicationSplitBootstrap();
    } else {
        SplitBootstrap.Clear();
    }
    if (!MirroredFromSomewhere) {
        ClearMirrorInfo();
    }
}

void TPartitionScaleManager::UpdateDatabasePath(const TString& dbPath, const TActorContext& ctx) {
    DatabasePath = dbPath;
    TrySendScaleRequest(ctx);
}

} // namespace NPQ
} // namespace NKikimr
