#include "bridge_common.h"

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/common.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/ut_helpers.h>

#include <ydb/core/blobstorage/vdisk/common/vdisk_config.h>
#include <ydb/core/mind/bscontroller/sys_view.h>
#include <ydb/core/sys_view/common/events.h>

#include <util/string/printf.h>
#include <util/system/type_name.h>

#include <set>

constexpr bool VERBOSE = false;

void SetupEnv(const TBlobStorageGroupInfo::TTopology& topology, std::unique_ptr<TEnvironmentSetup>& env,
        ui32& groupSize, TBlobStorageGroupType& groupType, ui32& groupId, std::vector<ui32>& pdiskLayout,
        ui32 burstThresholdNs = 0, float diskTimeAvailableScale = 1) {
    groupSize = topology.TotalVDisks;
    groupType = topology.GType;
    env.reset(new TEnvironmentSetup({
        .NodeCount = groupSize,
        .Erasure = groupType,
        .VDiskConfigPreprocessor = [](TVDiskConfig& config) {
            for (TCostMetricsParameters& parameters : config.CostMetricsParametersByMedia) {
                parameters.TimeProvider = TAppData::TimeProvider;
            }
        },
        .DiskType = NPDisk::EDeviceType::DEVICE_TYPE_ROT,
        .BurstThresholdNs = burstThresholdNs,
        .DiskTimeAvailableScale =  diskTimeAvailableScale,
    }));

    env->CreateBoxAndPool(1, 1);
    env->Sim(TDuration::Seconds(30));

    NKikimrBlobStorage::TConfigRequest request;
    request.AddCommand()->MutableQueryBaseConfig();
    auto response = env->Invoke(request);

    const auto& baseConfig = response.GetStatus(0).GetBaseConfig();
    UNIT_ASSERT_VALUES_EQUAL(baseConfig.GroupSize(), 1);
    groupId = baseConfig.GetGroup(0).GetGroupId();
    pdiskLayout = MakePDiskLayout(baseConfig, topology, groupId);
}

auto GetHostedVDiskCounters(TEnvironmentSetup& env, const TBlobStorageGroupInfo::TTopology& topology, ui32 groupId) {
    NKikimrBlobStorage::TConfigRequest request;
    request.AddCommand()->MutableQueryBaseConfig();
    const auto response = env.Invoke(request);
    std::vector<TIntrusivePtr<NMonitoring::TDynamicCounters>> result;
    for (const auto& vslot : response.GetStatus(0).GetBaseConfig().GetVSlot()) {
        if (vslot.GetGroupId() != groupId) {
            continue;
        }
        const auto& id = vslot.GetVSlotId();
        const ui32 order = topology.GetOrderNumber(TVDiskIdShort(vslot.GetFailRealmIdx(),
                vslot.GetFailDomainIdx(), vslot.GetVDiskIdx()));
        auto counters = GetServiceCounters(env.Runtime->GetNode(id.GetNodeId())->AppData->Counters, "vdisks");
        for (const auto& [label, value] : std::initializer_list<std::pair<TString, TString>>{
                {"storagePool", env.StoragePoolName}, {"group", ToString(groupId)},
                {"orderNumber", Sprintf("%02u", order)}, {"pdisk", Sprintf("%09u", id.GetPDiskId())},
                {"media", "rot"}}) {
            counters = counters->FindSubgroup(label, value);
            UNIT_ASSERT_C(counters, "Missing " << label << "=" << value << " for VSlot " << id.ShortDebugString());
        }
        result.push_back(counters);
    }
    UNIT_ASSERT_VALUES_EQUAL(result.size(), topology.TotalVDisks);
    return result;
}

Y_UNIT_TEST_SUITE(VDiskDbStat) {
    Y_UNIT_TEST(QueuedTabletAndHugeReportsReleaseFreshBarriers) {
        TTestCtxBase ctx({
            .NodeCount = 1,
            .Erasure = TBlobStorageGroupType::ErasureNone,
            .VDiskConfigPreprocessor = [](TVDiskConfig& config) { config.BarrierValidation = true; },
        });
        ctx.CreateOneGroup();
        auto& env = *ctx.Env;
        const auto info = env.GetGroupInfo(ctx.GroupId);
        const auto disk = info->GetVDiskId(0);
        const auto service = info->GetActorId(0);
        const auto counters = GetHostedVDiskCounters(env, info->GetTopology(), ctx.GroupId).front();
        const auto memHull = counters->FindSubgroup("subsystem", "memhull");
        UNIT_ASSERT(memHull);
        const auto freshIndex = memHull->FindCounter("MemTotal:FreshIndex");
        UNIT_ASSERT(freshIndex);
        const auto emptyBytes = freshIndex->Val();

        constexpr ui64 tablet = 42;
        auto advanceBarrier = [&](ui32 step) {
            env.WithQueueId(disk, NKikimrBlobStorage::PutTabletLog, [&](TActorId queue) {
                auto result = env.SyncQuery<TEvBlobStorage::TEvVCollectGarbageResult, TEvBlobStorage::TEvVCollectGarbage>(
                    queue, tablet, 1, step, 0, true, 1, step, true, nullptr, nullptr, disk, TInstant::Max());
                UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
            });
        };
        advanceBarrier(17);
        UNIT_ASSERT_GT(freshIndex->Val(), emptyBytes);

        std::vector<std::unique_ptr<IEventHandle>> bootstraps;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() != TEvents::TSystem::Bootstrap) {
                return true;
            }
            if (const auto* actor = env.Runtime->GetActor(ev->GetRecipientRewrite())) {
                const auto type = TypeName(*actor);
                if (type.EndsWith("::TTabletStatActor") || type.EndsWith("::THugeStatActor")) {
                    bootstraps.push_back(std::move(ev));
                    return false;
                }
            }
            return true;
        };
        const auto tabletEdge = env.Runtime->AllocateEdgeActor(service.NodeId());
        const auto hugeEdge = env.Runtime->AllocateEdgeActor(service.NodeId());
        env.Runtime->Send(IEventHandle::Create(service, tabletEdge,
            new TEvBlobStorage::TEvVDbStat(disk, tablet, true)), service.NodeId());
        env.Runtime->Send(IEventHandle::Create(service, hugeEdge, new TEvBlobStorage::TEvVDbStat(disk,
            NKikimrBlobStorage::StatHugeAction, NKikimrBlobStorage::StatHugeType, true)), service.NodeId());
        const auto deadline = env.Now() + TDuration::Minutes(1);
        env.Runtime->Sim([&] { return bootstraps.size() < 2 && env.Now() < deadline; });
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(bootstraps.size(), 2);

        env.SyncQuery<TEvCompactVDiskResult, TEvCompactVDisk>(service,
            Mask(EHullDbType::Barriers), TEvCompactVDisk::EMode::FRESH_ONLY);
        env.Sim();
        UNIT_ASSERT_VALUES_EQUAL(freshIndex->Val(), emptyBytes);
        advanceBarrier(18);

        for (auto& ev : bootstraps) {
            env.Runtime->Send(std::move(ev), service.NodeId());
        }
        const auto tabletReport = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVDbStatResult>(tabletEdge);
        const auto hugeReport = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvVDbStatResult>(hugeEdge);
        UNIT_ASSERT_VALUES_EQUAL(tabletReport->Get()->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_STRING_CONTAINS(tabletReport->Get()->Record.GetData(), "Collect:[1:17]");
        UNIT_ASSERT_VALUES_EQUAL(hugeReport->Get()->Record.GetStatus(), NKikimrProto::OK);
    }
}

Y_UNIT_TEST_SUITE(VDiskPoolResourceStats) {
    NKikimrSysView::TStoragePoolInfo ReadPool(TEnvironmentSetup& env) {
        using TEvSysView = NSysView::TEvSysView;
        const TActorId edge = env.Runtime->AllocateEdgeActor(env.Settings.ControllerNodeId);
        env.Runtime->SendToPipe(env.TabletId, edge, new TEvSysView::TEvGetStoragePoolsRequest,
            0, TTestActorSystem::GetPipeConfigWithRetries());
        const auto response = env.WaitForEdgeActorEvent<TEvSysView::TEvGetStoragePoolsResponse>(edge);
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.EntriesSize(), 1);
        return record.GetEntries(0).GetInfo();
    }

    Y_UNIT_TEST(ReportsResourceValuesForStaticGroup) {
        bool reported = false;
        TEnvironmentSetup env(NBridgeTest::MakeUnbridgedSettings());
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateDiskStatus) {
                const auto& report = event->Get<TEvBlobStorage::TEvControllerUpdateDiskStatus>()->Record;
                if (report.HasMetricsSequence()) {
                    for (const auto& disk : report.GetVDisksMetrics()) {
                        if (disk.HasVDiskId() && disk.GetVDiskId().GetGroupID() == 0 &&
                                disk.HasDiskResourceAvailable() && disk.HasDiskResourceConsumed() && disk.HasBurstDurationRatio()) {
                            UNIT_ASSERT_GT(disk.GetDiskResourceAvailable(), 0);
                            UNIT_ASSERT(disk.GetDiskResourceValid());
                            UNIT_ASSERT(!disk.HasDiskResourceTimestampUs());
                            reported = true;
                        }
                    }
                }
            }
            return true;
        };
        NBridgeTest::WaitUntil(env, [&] { return reported; }, "static VDisk resource metrics", TDuration::Seconds(1), 60);
        env.Runtime->FilterFunction = {};
    }

    Y_UNIT_TEST(ReportsResourceValuesAlongsideNormalVDiskMetrics) {
        TEnvironmentSetup env({
            .NodeCount = 1,
            .DiskType = NPDisk::DEVICE_TYPE_ROT,
        });
        env.CreateBoxAndPool(1, 2);
        std::set<ui32> reportingGroups;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateDiskStatus) {
                const auto& report = event->Get<TEvBlobStorage::TEvControllerUpdateDiskStatus>()->Record;
                if (!report.HasMetricsSequence()) {
                    for (const auto& disk : report.GetVDisksMetrics()) {
                        if (disk.HasDiskResourceAvailable() || disk.HasDiskResourceConsumed() || disk.HasBurstDurationRatio()) {
                            UNIT_ASSERT(disk.HasVDiskId() && disk.HasState());
                            UNIT_ASSERT(disk.HasDiskResourceAvailable() && disk.HasDiskResourceConsumed() && disk.HasBurstDurationRatio());
                            reportingGroups.insert(disk.GetVDiskId().GetGroupID());
                        }
                    }
                }
            }
            return true;
        };
        env.Sim(TDuration::Seconds(45));
        env.Runtime->FilterFunction = {};
        UNIT_ASSERT_VALUES_EQUAL(reportingGroups.size(), 2);

        const auto initial = ReadPool(env);
        UNIT_ASSERT_VALUES_EQUAL(initial.GetReportingVDiskCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(initial.GetExpectedVDiskCount(), 2);
        // Without an expected slot count the two owners share the whole disk.
        UNIT_ASSERT_VALUES_EQUAL(initial.GetDiskResourceAvailable(), 1'000'000'000);
        UNIT_ASSERT(initial.HasBurstDurationRatio());

        // The mock learns the slot count through the same event as a live reconfiguration.
        const auto baseConfig = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(baseConfig.PDiskSize(), 1);
        const auto& pdisk = baseConfig.GetPDisk(0);
        const TActorId pdiskActor = MakeBlobStoragePDiskID(pdisk.GetNodeId(), pdisk.GetPDiskId());
        const TActorId sender = env.Runtime->AllocateEdgeActor(pdisk.GetNodeId());
        env.Runtime->Send(new IEventHandle(pdiskActor, sender, new NPDisk::TEvChangeExpectedSlotCount(4, 1)), pdisk.GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(env.WaitForEdgeActorEvent<NPDisk::TEvChangeExpectedSlotCountResult>(sender)->Get()->Status,
            NKikimrProto::OK);

        const std::vector<ui32> groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        constexpr ui32 payloadSize = 1 << 20;
        const TString payload(payloadSize, 'a');
        env.PutBlob(groups.front(), TLogoBlobID(42, 1, 1, 0, payloadSize, 0), payload);
        env.Sim(TDuration::Seconds(45));
        const auto loaded = ReadPool(env);
        UNIT_ASSERT_VALUES_EQUAL(loaded.GetReportingVDiskCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(loaded.GetDiskResourceAvailable(), 500'000'000);
        UNIT_ASSERT_GT(loaded.GetDiskResourceConsumed(), 0);
    }

    Y_UNIT_TEST(ExpiresReplayedResourcesAndStartsEmptyAfterRecovery) {
        TEnvironmentSetup env({.NodeCount = 1, .DiskType = NPDisk::DEVICE_TYPE_ROT});
        env.CreateBoxAndPool(1, 2);
        env.Sim(TDuration::Seconds(45));
        UNIT_ASSERT_VALUES_EQUAL(ReadPool(env).GetReportingVDiskCount(), 2);
        const std::vector<ui32> groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);

        const ui64 frozenTimeUs = env.Runtime->GetClock().MicroSeconds();
        bool omitResources = false;
        ui32 diskReports = 0;
        ui32 poolUpdates = 0;
        env.Runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvControllerUpdateSystemViews) {
                const NBsController::TEvControllerUpdateSystemViews* update = event->Get<NBsController::TEvControllerUpdateSystemViews>();
                poolUpdates += static_cast<ui32>(update->State.StoragePools.size());
            }
            if (event->GetTypeRewrite() != TEvBlobStorage::EvControllerUpdateDiskStatus) {
                return true;
            }
            auto& report = event->Get<TEvBlobStorage::TEvControllerUpdateDiskStatus>()->Record;
            if (report.HasMetricsSequence()) {
                for (const auto& disk : report.GetVDisksMetrics()) {
                    if (disk.GetVDiskId().GetGroupID() == groups.back()) {
                        ++diskReports;
                    }
                }
                return true;
            }
            for (auto& disk : *report.MutableVDisksMetrics()) {
                if (!disk.HasDiskResourceTimestampUs()) {
                    continue;
                }
                if (omitResources) {
                    disk.ClearDiskResourceAvailable();
                    disk.ClearDiskResourceConsumed();
                    disk.ClearBurstDurationRatio();
                    disk.ClearDiskResourceTimestampUs();
                } else if (disk.GetVDiskId().GetGroupID() == groups.front()) {
                    // Keep the VDisk online and replay an old observation in new reports.
                    disk.SetDiskResourceTimestampUs(frozenTimeUs);
                    disk.SetDiskResourceConsumed(999);
                    disk.SetBurstDurationRatio(900);
                } else {
                    disk.SetDiskResourceAvailable(250);
                    disk.SetDiskResourceConsumed(123);
                    disk.SetBurstDurationRatio(42);
                }
            }
            return true;
        };
        env.Sim(TDuration::Seconds(45));
        const auto partial = ReadPool(env);
        UNIT_ASSERT_VALUES_EQUAL(partial.GetExpectedVDiskCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(partial.GetReportingVDiskCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(partial.GetDiskResourceAvailable(), 250);
        UNIT_ASSERT_VALUES_EQUAL(partial.GetDiskResourceConsumed(), 123);
        UNIT_ASSERT_VALUES_EQUAL(partial.GetBurstDurationRatio(), 42);

        // Fresh timestamps alone keep the second VDisk reporting across several batches.
        UNIT_ASSERT_GT(diskReports, 0);
        UNIT_ASSERT_GT(poolUpdates, 0);
        diskReports = 0;
        poolUpdates = 0;
        env.Sim(TDuration::Seconds(45));
        UNIT_ASSERT_VALUES_EQUAL(ReadPool(env).GetReportingVDiskCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(diskReports, 0);
        UNIT_ASSERT_VALUES_EQUAL(poolUpdates, 0);

        omitResources = true;
        env.Sim(TDuration::Seconds(45));
        UNIT_ASSERT_VALUES_EQUAL(diskReports, 1);
        UNIT_ASSERT_VALUES_EQUAL(poolUpdates, 1);
        const auto expired = ReadPool(env);
        UNIT_ASSERT_VALUES_EQUAL(expired.GetExpectedVDiskCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(expired.GetReportingVDiskCount(), 0);
        UNIT_ASSERT(!expired.HasDiskResourceAvailable());
        UNIT_ASSERT(!expired.HasDiskResourceConsumed());
        UNIT_ASSERT(!expired.HasBurstDurationRatio());

        env.RestartNode(env.Settings.ControllerNodeId);
        env.Sim(TDuration::Seconds(45));
        const auto restored = env.FetchBaseConfig();
        UNIT_ASSERT_VALUES_EQUAL(restored.VSlotSize(), 2);
        for (const auto& slot : restored.GetVSlot()) {
            const auto& metrics = slot.GetVDiskMetrics();
            UNIT_ASSERT(!metrics.HasDiskResourceAvailable());
            UNIT_ASSERT(!metrics.HasDiskResourceConsumed());
            UNIT_ASSERT(!metrics.HasBurstDurationRatio());
            UNIT_ASSERT(!metrics.HasDiskResourceTimestampUs());
        }
        env.Runtime->FilterFunction = {};
        env.Sim(TDuration::Seconds(45));
        UNIT_ASSERT_VALUES_EQUAL(ReadPool(env).GetReportingVDiskCount(), 2);
    }
}

template <typename TInflightActor>
void TestVDiskAdvancedCost(const TBlobStorageGroupInfo::TTopology& topology, TInflightActor* actor) {
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout);

    const auto vdiskCounters = GetHostedVDiskCounters(*env, topology, groupId);
    auto getCost = [&]() {
        ui64 cost = 0;
        for (const auto& counters : vdiskCounters) {
            UNIT_ASSERT(!counters->FindSubgroup("subsystem", "cost"));
            auto advancedCost = counters->FindSubgroup("subsystem", "advancedCost");
            UNIT_ASSERT(advancedCost);
            auto available = advancedCost->FindCounter("DiskTimeAvailableCtr");
            UNIT_ASSERT(available);
            UNIT_ASSERT_GT(available->Val(), 0);
            for (const TString& operation : {"read", "write"}) {
                auto group = advancedCost->FindSubgroup("operation", operation);
                UNIT_ASSERT(group);
                auto counter = group->FindCounter("UserDiskCost");
                UNIT_ASSERT(counter);
                cost += counter->Val();
            }
        }
        return cost;
    };
    auto getDSProxyCost = [&]() {
        ui64 cost = 0;
        for (ui32 nodeId = 1; nodeId <= groupSize; ++nodeId) {
            auto* appData = env->Runtime->GetNode(nodeId)->AppData.get();
            cost += GetServiceCounters(appData->Counters, "dsproxynode")->
                    GetSubgroup("subsystem", "request")->
                    GetSubgroup("storagePool", env->StoragePoolName)->
                    GetCounter("DSProxyDiskCostNs", true)->Val();
        }
        return cost;
    };

    const ui64 costBefore = getCost();
    const ui64 dsproxyCostBefore = getDSProxyCost();
    actor->SetGroupId(TGroupId::FromValue(groupId));
    env->Runtime->Register(actor, 1);
    env->Sim(TDuration::Minutes(10));

    UNIT_ASSERT_GT(getCost(), costBefore);
    // DSProxy uses the QoS cost model, so its cost need not equal advancedCost.
    UNIT_ASSERT_GT(getDSProxyCost(), dsproxyCostBefore);
    UNIT_ASSERT_VALUES_EQUAL(actor->ResponsesByStatus[NKikimrProto::ERROR], 0);
    UNIT_ASSERT_GT(actor->ResponsesByStatus[NKikimrProto::OK], 0);
}

#define MAKE_TEST_W_DATASIZE(erasure, requestType, requests, inflight, dataSize)                        \
Y_UNIT_TEST(Test##requestType##erasure##Requests##requests##Inflight##inflight##BlobSize##dataSize) {   \
    auto groupType = TBlobStorageGroupType::Erasure##erasure;                                           \
    ui32 realms = (groupType == TBlobStorageGroupType::ErasureMirror3dc) ? 3 : 1;                       \
    ui32 domains = (groupType == TBlobStorageGroupType::ErasureMirror3dc) ? 3 : 8;                      \
    TBlobStorageGroupInfo::TTopology topology(groupType, realms, domains, 1, true);                     \
    auto actor = new TInflightActor##requestType({requests, inflight}, dataSize);                       \
    TestVDiskAdvancedCost(topology, actor);                                                            \
}

Y_UNIT_TEST_SUITE(CostMetricsPutMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsPutBlock4Plus2) {
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Put, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsPutHugeMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 1, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 100, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 2, 2, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 10, 10, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Put, 100, 10, 2000000);
}

Y_UNIT_TEST_SUITE(CostMetricsGetMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsGetBlock4Plus2) {
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10000, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Get, 10000, 1000, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsGetHugeMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 1, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 100, 1, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 2, 2, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 10, 10, 2000000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Get, 100, 10, 2000000);
}

Y_UNIT_TEST_SUITE(CostMetricsPatchMirror3dc) {
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 100, 1, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(Mirror3dc, Patch, 10000, 100, 1000);
}

Y_UNIT_TEST_SUITE(CostMetricsPatchBlock4Plus2) {
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 1, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 10, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 100, 1, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 2, 2, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 10, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 100, 10, 1000);
    MAKE_TEST_W_DATASIZE(4Plus2Block, Patch, 10000, 100, 1000);
}

enum class ELoadDistribution : ui8 {
    DistributionBurst = 0,
    DistributionEvenly,
};

template <typename TInflightActor>
void TestBurst(ui32 requests, ui32 inflight, TDuration delay, ELoadDistribution loadDistribution,
        ui32 burstThresholdNs = 0, float diskTimeAvailableScale = 1) {
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureNone, 1, 1, 1, true);
    auto* actor = new TInflightActor({requests, inflight, delay}, 8_MB);
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout, burstThresholdNs,
            diskTimeAvailableScale);

    actor->SetGroupId(TGroupId::FromValue(groupId));
    env->Runtime->Register(actor, 1);
    env->Sim(TDuration::Minutes(10));

    ui64 redMs = env->AggregateVDiskCounters(env->StoragePoolName, groupSize, groupSize, groupId, pdiskLayout,
            "advancedCost", "BurstDetector_redMs");

    if (loadDistribution == ELoadDistribution::DistributionBurst) {
        UNIT_ASSERT_VALUES_UNEQUAL(redMs, 0);
    } else {
        UNIT_ASSERT_VALUES_EQUAL(redMs, 0);
    }
}

Y_UNIT_TEST_SUITE(BurstDetection) {
    Y_UNIT_TEST(TestPutEvenly) {
        TestBurst<TInflightActorPut>(10, 1, TDuration::Seconds(1), ELoadDistribution::DistributionEvenly);
    }

    Y_UNIT_TEST(TestPutBurst) {
        TestBurst<TInflightActorPut>(10, 10, TDuration::MilliSeconds(1), ELoadDistribution::DistributionBurst);
    }

    Y_UNIT_TEST(TestOverlySensitive) {
        // Allow each bounded burst to register in the millisecond counter.
        TestBurst<TInflightActorPut>(10, 1, TDuration::Seconds(1), ELoadDistribution::DistributionBurst, 1'000'000);
    }
}

void TestDiskTimeAvailableScaling() {
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureNone, 1, 1, 1, true);
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout, 0, 1);

    const auto vdiskCounters = GetHostedVDiskCounters(*env, topology, groupId);
    auto getAvailable = [&]() {
        ui64 value = 0;
        for (const auto& counters : vdiskCounters) {
            auto advancedCost = counters->FindSubgroup("subsystem", "advancedCost");
            UNIT_ASSERT(advancedCost);
            auto available = advancedCost->FindCounter("DiskTimeAvailableCtr");
            UNIT_ASSERT(available);
            value += available->Val();
        }
        return value;
    };
    const i64 test1 = getAvailable();
    UNIT_ASSERT_GT(test1, 0);

    // PDisk mock reports TrueMediaType=NVME even when configured as ROT.
    env->SetIcbControl(0, "VDiskControls.DiskTimeAvailableScaleNVME", 2'000);
    env->Sim(TDuration::Minutes(5));

    const i64 test2 = getAvailable();

    i64 delta = test1 * 2 - test2;

    UNIT_ASSERT_LE_C(std::abs(delta), 10, "Total time available: with scale=1 time=" << test1 <<
            ", with scale=2 time=" << test2);
}

Y_UNIT_TEST_SUITE(DiskTimeAvailable) {
    Y_UNIT_TEST(Scaling) {
        TestDiskTimeAvailableScaling();
    }
}

template <typename TInflightActor>
void TestDSProxyAndVDiskEqualByteCounters(TInflightActor* actor) {
    std::unique_ptr<TEnvironmentSetup> env;
    ui32 groupSize;
    TBlobStorageGroupType groupType;
    ui32 groupId;
    std::vector<ui32> pdiskLayout;
    TBlobStorageGroupInfo::TTopology topology(TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1, true);
    SetupEnv(topology, env, groupSize, groupType, groupId, pdiskLayout);
    actor->SetGroupId(TGroupId::FromValue(groupId));
    env->Runtime->Register(actor, 1);
    env->Sim(TDuration::Minutes(10));
    ui64 dsproxyCounter = 0;
    ui64 vdiskCounter = 0;

    for (ui32 nodeId = 1; nodeId <= groupSize; ++nodeId) {
        auto* appData = env->Runtime->GetNode(nodeId)->AppData.get();
        for(auto sizeClass : {"256", "4096", "262144", "1048576", "16777216", "4194304"})
            dsproxyCounter += GetServiceCounters(appData->Counters, "dsproxynode")->
                    GetSubgroup("subsystem", "request")->
                    GetSubgroup("storagePool", env->StoragePoolName)->
                    GetSubgroup("handleClass", "PutTabletLog")->
                    GetSubgroup("sizeClass", sizeClass)->
                    GetCounter("generatedSubrequestBytes")->Val();
    }
    vdiskCounter = env->AggregateVDiskCountersWithHandleClass(env->StoragePoolName, groupSize, groupSize, groupId, pdiskLayout,
            "PutTabletLog", "requestBytes");
    if constexpr(VERBOSE) {
        for (ui32 i = 1; i <= groupSize; ++i) {
            Cerr << " ##################### Node " << i << " ##################### " << Endl;
            env->Runtime->GetNode(i)->AppData->Counters->OutputPlainText(Cerr);
        }
    }
    UNIT_ASSERT(dsproxyCounter != 0);
    UNIT_ASSERT_VALUES_EQUAL(dsproxyCounter, vdiskCounter);
}


Y_UNIT_TEST_SUITE(TestDSProxyAndVDiskEqualByteCounters) {
    Y_UNIT_TEST(MultiPut) {
        auto actor = new TInflightActorPut({10, 10}, 1000, 10);
        TestDSProxyAndVDiskEqualByteCounters(actor);
    }

    Y_UNIT_TEST(SinglePut) {
        auto actor = new TInflightActorPut({1, 1}, 1000);
        TestDSProxyAndVDiskEqualByteCounters(actor);
    }
}

#undef MAKE_BURST_TEST
