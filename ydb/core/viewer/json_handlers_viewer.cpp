#include "json_handlers.h"
#include "viewer_acl.h"
#include "viewer_autocomplete.h"
#include "viewer_bscontrollerinfo.h"
#include "viewer_capabilities.h"
#include "viewer_check_access.h"
#include "viewer_cluster.h"
#include "viewer_compute.h"
#include "viewer_config.h"
#include "viewer_counters.h"
#include "viewer_describe_consumer.h"
#include "viewer_describe.h"
#include "viewer_describe_replication.h"
#include "viewer_describe_topic.h"
#include "viewer_describe_transfer.h"
#include "viewer_commit_offset.h"
#include "viewer_computation_graph.h"
#include "viewer_feature_flags.h"
#include "viewer_topic_data.h"
#include "viewer_graph.h"
#include "viewer_healthcheck.h"
#include "viewer_hiveinfo.h"
#include "viewer_hivestats.h"
#include "viewer_hotkeys.h"
#include "viewer_labeled_counters.h"
#include "viewer_netinfo.h"
#include "viewer_nodelist.h"
#include "viewer_nodes.h"
#include "viewer_plan2svg.h"
#include "viewer_pqconsumerinfo.h"
#include "viewer_put_record.h"
#include "viewer_query.h"
#include "viewer_render.h"
#include "viewer_storage.h"
#include "viewer_storage_nbs.h"
#include "viewer_storage_usage.h"
#include "viewer_tabletcounters.h"
#include "viewer_tenantinfo.h"
#include "viewer_tenantinfo_access.h"
#include "viewer_tenants.h"
#include "viewer_topicinfo.h"
#include "viewer_whoami.h"
#include "viewer_simple_counter.h"
#include "viewer_multipart_counter.h"
#include "viewer_groups.h"
#include "viewer_sse_counter.h"
#include "viewer_storage_stats.h"
#include "viewer_peers.h"
#include "viewer_database_stats.h"

namespace NKikimr::NViewer {

TBSGroupState GetBSGroupOverallStateWithoutLatency(
        const NKikimrWhiteboard::TBSGroupStateInfo& info,
        const TMap<NKikimrBlobStorage::TVDiskID, const NKikimrWhiteboard::TVDiskStateInfo&>& vDisksIndex,
        const TMap<std::pair<ui32, ui32>, const NKikimrWhiteboard::TPDiskStateInfo&>& pDisksIndex) {

    TBSGroupState groupState;
    groupState.Overall = NKikimrViewer::EFlag::Grey;

    const auto& vDiskIds = info.GetVDiskIds();
    std::unordered_map<ui32, ui32> failedRings;
    std::unordered_map<ui32, ui32> failedDomains;
    TVector<NKikimrViewer::EFlag> vDiskFlags;
    vDiskFlags.reserve(vDiskIds.size());
    for (auto iv = vDiskIds.begin(); iv != vDiskIds.end(); ++iv) {
        const NKikimrBlobStorage::TVDiskID& vDiskId = *iv;
        NKikimrViewer::EFlag flag = NKikimrViewer::EFlag::Grey;
        auto ie = vDisksIndex.find(vDiskId);
        if (ie != vDisksIndex.end()) {
            auto pDiskId = std::make_pair(ie->second.GetNodeId(), ie->second.GetPDiskId());
            auto ip = pDisksIndex.find(pDiskId);
            if (ip != pDisksIndex.end()) {
                const NKikimrWhiteboard::TPDiskStateInfo& pDiskInfo(ip->second);
                flag = Max(flag, GetPDiskOverallFlag(pDiskInfo));
            } else {
                flag = NKikimrViewer::EFlag::Red;
            }
            const NKikimrWhiteboard::TVDiskStateInfo& vDiskInfo(ie->second);
            flag = Max(flag, GetVDiskOverallFlag(vDiskInfo));
            if (vDiskInfo.GetDiskSpace() > NKikimrWhiteboard::EFlag::Green) {
                groupState.SpaceProblems++;
            }
        } else {
            flag = NKikimrViewer::EFlag::Red;
        }
        vDiskFlags.push_back(flag);
        if (flag == NKikimrViewer::EFlag::Red || flag == NKikimrViewer::EFlag::Blue) {
            groupState.MissingDisks++;
            ++failedRings[vDiskId.GetRing()];
            ++failedDomains[vDiskId.GetDomain()];
        }
        groupState.Overall = Max(groupState.Overall, flag);
    }

    groupState.Overall = Min(groupState.Overall, NKikimrViewer::EFlag::Yellow); // without failed rings we only allow to raise group status up to Blue/Yellow
    TString erasure = info.GetErasureSpecies();
    if (erasure == TErasureType::ErasureSpeciesName(TErasureType::ErasureNone)) {
        if (!failedDomains.empty()) {
            groupState.Overall = NKikimrViewer::EFlag::Red;
        }
    } else if (erasure == TErasureType::ErasureSpeciesName(TErasureType::ErasureMirror3dc)) {
        if (failedRings.size() > 2) {
            groupState.Overall = NKikimrViewer::EFlag::Red;
        } else if (failedRings.size() == 2) { // TODO: check for 1 ring - 1 domain rule
            groupState.Overall = NKikimrViewer::EFlag::Orange;
        } else if (failedRings.size() > 0) {
            groupState.Overall = Min(groupState.Overall, NKikimrViewer::EFlag::Yellow);
        }
    } else if (erasure == TErasureType::ErasureSpeciesName(TErasureType::Erasure4Plus2Block)
            || erasure == TErasureType::ErasureSpeciesName(TErasureType::Erasure8Plus2Block)) {
        if (failedDomains.size() > 2) {
            groupState.Overall = NKikimrViewer::EFlag::Red;
        } else if (failedDomains.size() > 1) {
            groupState.Overall = NKikimrViewer::EFlag::Orange;
        } else if (failedDomains.size() > 0) {
            groupState.Overall = Min(groupState.Overall, NKikimrViewer::EFlag::Yellow);
        }
    }
    return groupState;
}

NKikimrViewer::EFlag GetBSGroupOverallFlagWithoutLatency(
        const NKikimrWhiteboard::TBSGroupStateInfo& info,
        const TMap<NKikimrBlobStorage::TVDiskID, const NKikimrWhiteboard::TVDiskStateInfo&>& vDisksIndex,
        const TMap<std::pair<ui32, ui32>, const NKikimrWhiteboard::TPDiskStateInfo&>& pDisksIndex) {
    return GetBSGroupOverallStateWithoutLatency(info, vDisksIndex, pDisksIndex).Overall;
}

TBSGroupState GetBSGroupOverallState(
        const NKikimrWhiteboard::TBSGroupStateInfo& info,
        const TMap<NKikimrBlobStorage::TVDiskID, const NKikimrWhiteboard::TVDiskStateInfo&>& vDisksIndex,
        const TMap<std::pair<ui32, ui32>, const NKikimrWhiteboard::TPDiskStateInfo&>& pDisksIndex) {
    TBSGroupState state = GetBSGroupOverallStateWithoutLatency(info, vDisksIndex, pDisksIndex);
    if (info.HasLatency()) {
        state.Overall = Max(state.Overall, Min(NKikimrViewer::EFlag::Yellow, GetViewerFlag(info.GetLatency())));
    }
    return state;
}

NKikimrViewer::EFlag GetBSGroupOverallFlag(
        const NKikimrWhiteboard::TBSGroupStateInfo& info,
        const TMap<NKikimrBlobStorage::TVDiskID, const NKikimrWhiteboard::TVDiskStateInfo&>& vDisksIndex,
        const TMap<std::pair<ui32, ui32>, const NKikimrWhiteboard::TPDiskStateInfo&>& pDisksIndex) {
    return GetBSGroupOverallState(info, vDisksIndex, pDisksIndex).Overall;
}

TJsonACL::TKikimrDialect TJsonACL::KikimrDialect;
TJsonACL::TYdbShortDialect TJsonACL::YdbShortDialect;
TJsonACL::TYdbDialect TJsonACL::YdbDialect;
TJsonACL::TYqlDialect TJsonACL::YqlDialect;

void InitViewerCapabilitiesJsonHandler(TJsonHandlers& jsonHandlers) {
    TSimpleYamlBuilder yaml({
        .Method = "get",
        .Tag = "viewer",
        .Summary = "Viewer capabilities",
        .Description = "Viewer capabilities and settings. Settings.Database.BridgeModeEnabled reports the cached storage mode "
            "when the caller can describe the requested database. Omitted when the mode is mixed or unavailable.",
    });
    jsonHandlers.AddHandler("/viewer/capabilities", new THttpHandler<TViewerCapabilities>(yaml));
    jsonHandlers.Capabilities["/cms/api/json/ddisk/tablets"] = 1;
    jsonHandlers.Capabilities["/cms/api/json/ddisk/tablet"] = 1;
    jsonHandlers.Capabilities["/cms/api/json/ddisk/disks"] = 1;
}

void InitViewerNodelistJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/nodelist", new TJsonHandler<TJsonNodeList>(TJsonNodeList::GetSwagger()));
}

void InitViewerNodeInfoJsonHandler(TJsonHandlers& jsonHandlers);
void InitViewerSysInfoJsonHandler(TJsonHandlers& jsonHandlers);
void InitViewerVDiskInfoJsonHandler(TJsonHandlers& jsonHandlers);
void InitViewerPDiskInfoJsonHandler(TJsonHandlers& jsonHandlers);
void InitViewerTabletInfoJsonHandler(TJsonHandlers& jsonHandlers);

void InitViewerDescribeJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/describe", new THttpHandler<TJsonDescribe>(TJsonDescribe::GetSwagger()));
}

void InitViewerDescribeReplicationJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/describe_replication", new TJsonHandler<TJsonDescribeReplication>(TJsonDescribeReplication::GetSwagger()));
}

void InitViewerDescribeTransferJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/describe_transfer", new TJsonHandler<TJsonDescribeTransfer>(TJsonDescribeTransfer::GetSwagger()));
}

void InitViewerDescribeTopicJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/describe_topic", new TJsonHandler<TJsonDescribeTopic>(TJsonDescribeTopic::GetSwagger()));
}

void InitViewerDescribeConsumerJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/describe_consumer", new TJsonHandler<TJsonDescribeConsumer>(TJsonDescribeConsumer::GetSwagger()));
}

void InitViewerCommitOffsetJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/commit_offset", new TJsonHandler<TJsonCommitOffset>(TJsonCommitOffset::GetSwagger()));
}

void InitViewerHotkeysJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/hotkeys", new TJsonHandler<TJsonHotkeys>(TJsonHotkeys::GetSwagger()), 2);
}

void InitViewerHiveInfoJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/hiveinfo", new TJsonHandler<TJsonHiveInfo>(TJsonHiveInfo::GetSwagger()));
}

void InitViewerBSGroupInfoJsonHandler(TJsonHandlers& jsonHandlers);

void InitViewerBSControllerInfoJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/bscontrollerinfo", new TJsonHandler<TJsonBSControllerInfo>(TJsonBSControllerInfo::GetSwagger()));
}

void InitViewerConfigJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/config", new TJsonHandler<TJsonConfig>(TJsonConfig::GetSwagger()));
}

void InitViewerCountersJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/counters", new TJsonHandler<TJsonCounters>(TJsonCounters::GetSwagger()));
}

void InitViewerTopicInfoJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/topicinfo", new TJsonHandler<TJsonTopicInfo>(TJsonTopicInfo::GetSwagger()));
}

void InitViewerTopicDataJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/topic_data", new TJsonHandler<TTopicData>(TTopicData::GetSwagger()), 2);
}

void InitViewerPQConsumerInfoJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/pqconsumerinfo", new TJsonHandler<TJsonPQConsumerInfo>(TJsonPQConsumerInfo::GetSwagger()));
}

void InitViewerPutRecordsJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/put_record", new TJsonHandler<TPutRecord>(TPutRecord::GetSwagger()));
}

void InitViewerTabletCountersJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/tabletcounters", new TJsonHandler<TJsonTabletCounters>(TJsonTabletCounters::GetSwagger()));
}

void InitViewerStorageJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/storage", new TJsonHandler<TJsonStorage>(TJsonStorage::GetSwagger()));
}

void InitViewerStorageUsageJsonHandler(TJsonHandlers &handlers) {
    handlers.AddHandler("/viewer/storage_usage", new TJsonHandler<TJsonStorageUsage>(TJsonStorageUsage::GetSwagger()));
}

void InitViewerNbsDiscoveryJsonHandler(TJsonHandlers& jsonHandlers) {
    TSimpleYamlBuilder yaml({
        .Method = "get",
        .Tag = "storage",
        .Summary = "NBS storage discovery",
        .Description = "Configured is true when the cluster has a DDisk pool, false when there are none, "
            "and null when an older controller does not report this information. "
            "A controller request timeout returns HTTP 504.",
    });
    jsonHandlers.AddHandler("/storage/nbs", new THttpHandler<TStorageNbsDiscovery>(yaml));
}

void InitViewerClusterJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/cluster", new THttpHandler<TJsonCluster>(TJsonCluster::GetSwagger()), 12);
}

void InitViewerLabeledCountersJsonHandler(TJsonHandlers &handlers) {
    handlers.AddHandler("/viewer/labeledcounters", new TJsonHandler<TJsonLabeledCounters>(TJsonLabeledCounters::GetSwagger()));
}

void InitViewerTenantsJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/tenants", new TJsonHandler<TJsonTenants>(TJsonTenants::GetSwagger()));
}

void InitViewerHiveStatsJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/hivestats", new TJsonHandler<TJsonHiveStats>(TJsonHiveStats::GetSwagger()));
}

void InitViewerTenantInfoJsonHandler(TJsonHandlers &handlers) {
    auto swagger = TJsonTenantInfo::GetSwagger();
    swagger["post"] = GetTenantInfoAccessSwagger();
    handlers.AddHandler("/viewer/tenantinfo", new THttpHandler<TJsonTenantInfo>(swagger), 9);
}

void InitViewerWhoAmIJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/whoami", new THttpHandler<TJsonWhoAmI>(TJsonWhoAmI::GetSwagger()));
}

void InitViewerQueryJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/query", new THttpHandler<TJsonQuery>(TJsonQuery::GetSwagger()), 12);
}

void InitViewerNetInfoJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/netinfo", new TJsonHandler<TJsonNetInfo>(TJsonNetInfo::GetSwagger()));
}

void InitViewerComputeJsonHandler(TJsonHandlers &handlers) {
    handlers.AddHandler("/viewer/compute", new TJsonHandler<TJsonCompute>(TJsonCompute::GetSwagger()));
}

void InitViewerHealthCheckJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/healthcheck", new THttpHandler<TJsonHealthCheck>(TJsonHealthCheck::GetSwagger()));
}

void InitViewerNodesJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/nodes", new THttpHandler<TJsonNodes>(TJsonNodes::GetSwagger()), 23);
    handlers.Capabilities["/viewer/nodes/alive"] = 1;
    handlers.Capabilities["/viewer/nodes/ddisks"] = 1;
}

void InitViewerGroupsJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/groups", new THttpHandler<TStorageGroups>(TStorageGroups::GetSwagger()), 20);
    jsonHandlers.AddHandler("/storage/groups", new THttpHandler<TStorageGroups>(TStorageGroups::GetSwagger()), 20);
}

void InitViewerACLJsonHandler(TJsonHandlers &jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/acl", new TJsonHandler<TJsonACL>(TJsonACL::GetSwagger()), 3);
}

void InitViewerGraphJsonHandler(TJsonHandlers &handlers) {
    handlers.AddHandler("/viewer/graph", new TJsonHandler<TJsonGraph>(TJsonGraph::GetSwagger()));
}

void InitViewerRenderJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/render", new TJsonHandler<TJsonRender>(TJsonRender::GetSwagger()));
}

void InitViewerAutocompleteJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/autocomplete", new TJsonHandler<TJsonAutocomplete>(TJsonAutocomplete::GetSwagger()), 2);
}

void InitViewerCheckAccessJsonHandler(TJsonHandlers& jsonHandlers) {
    jsonHandlers.AddHandler("/viewer/check_access", new TJsonHandler<TCheckAccess>(TCheckAccess::GetSwagger()));
}

void InitViewerFeatureFlagsJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/feature_flags", new TJsonHandler<TJsonFeatureFlags>(TJsonFeatureFlags::GetSwagger()), 2);
}

void InitViewerPlan2SvgJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/plan2svg", new TJsonHandler<TJsonPlanToSvg>(TJsonPlanToSvg::GetSwagger()));
}

void InitViewerComputationGraphJsonHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/computation_graph", new TJsonHandler<TJsonComputationGraph>(TJsonComputationGraph::GetSwagger()));
}

void InitViewerSimpleCounterHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/simple_counter", new THttpHandler<TViewerSimpleCounter>());
}

void InitViewerMultipartCounterHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/multipart_counter", new THttpHandler<TViewerMultipartCounter>());
}

void InitViewerTextStreamCounterHandler(TJsonHandlers& handlers) {
    handlers.AddHandler("/viewer/sse_counter", new THttpHandler<TViewerEventStreamCounter>());
}

void InitViewerJsonHandlers(TJsonHandlers& jsonHandlers) {
    InitViewerCapabilitiesJsonHandler(jsonHandlers);
    InitViewerNodelistJsonHandler(jsonHandlers);
    InitViewerNodeInfoJsonHandler(jsonHandlers);
    InitViewerSysInfoJsonHandler(jsonHandlers);
    InitViewerVDiskInfoJsonHandler(jsonHandlers);
    InitViewerPDiskInfoJsonHandler(jsonHandlers);
    InitViewerTabletInfoJsonHandler(jsonHandlers);
    InitViewerDescribeJsonHandler(jsonHandlers);
    InitViewerDescribeReplicationJsonHandler(jsonHandlers);
    InitViewerDescribeTopicJsonHandler(jsonHandlers);
    InitViewerDescribeTransferJsonHandler(jsonHandlers);
    InitViewerDescribeConsumerJsonHandler(jsonHandlers);
    InitViewerCommitOffsetJsonHandler(jsonHandlers);
    InitViewerHotkeysJsonHandler(jsonHandlers);
    InitViewerHiveInfoJsonHandler(jsonHandlers);
    InitViewerBSGroupInfoJsonHandler(jsonHandlers);
    InitViewerBSControllerInfoJsonHandler(jsonHandlers);
    InitViewerConfigJsonHandler(jsonHandlers);
    InitViewerCountersJsonHandler(jsonHandlers);
    InitViewerTopicInfoJsonHandler(jsonHandlers);
    InitViewerTopicDataJsonHandler(jsonHandlers);
    InitViewerPQConsumerInfoJsonHandler(jsonHandlers);
    InitViewerPutRecordsJsonHandler(jsonHandlers);
    InitViewerTabletCountersJsonHandler(jsonHandlers);
    InitViewerStorageJsonHandler(jsonHandlers);
    InitViewerStorageUsageJsonHandler(jsonHandlers);
    InitViewerNbsDiscoveryJsonHandler(jsonHandlers);
    InitViewerClusterJsonHandler(jsonHandlers);
    InitViewerLabeledCountersJsonHandler(jsonHandlers);
    InitViewerTenantsJsonHandler(jsonHandlers);
    InitViewerHiveStatsJsonHandler(jsonHandlers);
    InitViewerTenantInfoJsonHandler(jsonHandlers);
    InitViewerWhoAmIJsonHandler(jsonHandlers);
    InitViewerQueryJsonHandler(jsonHandlers);
    InitViewerNetInfoJsonHandler(jsonHandlers);
    InitViewerComputeJsonHandler(jsonHandlers);
    InitViewerHealthCheckJsonHandler(jsonHandlers);
    InitViewerNodesJsonHandler(jsonHandlers);
    InitViewerACLJsonHandler(jsonHandlers);
    InitViewerGraphJsonHandler(jsonHandlers);
    InitViewerRenderJsonHandler(jsonHandlers);
    InitViewerAutocompleteJsonHandler(jsonHandlers);
    InitViewerCheckAccessJsonHandler(jsonHandlers);
    InitViewerFeatureFlagsJsonHandler(jsonHandlers);
    InitViewerPlan2SvgJsonHandler(jsonHandlers);
    InitViewerComputationGraphJsonHandler(jsonHandlers);
    InitViewerSimpleCounterHandler(jsonHandlers);
    InitViewerMultipartCounterHandler(jsonHandlers);
    InitViewerTextStreamCounterHandler(jsonHandlers);
    InitViewerGroupsJsonHandler(jsonHandlers);
    jsonHandlers.AddHandler("/viewer/storage_stats", new TJsonHandler<TJsonStorageStats>(TJsonStorageStats::GetSwagger()), 2);
    jsonHandlers.AddHandler("/viewer/peers", new TJsonHandler<TJsonPeers>(TJsonPeers::GetSwagger()));
    jsonHandlers.AddHandler("/viewer/database_stats", new THttpHandler<TJsonDatabaseStats>());
}

}
