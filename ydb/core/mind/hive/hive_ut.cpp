#include <algorithm>
#include <deque>
#include <math.h>
#include <ranges>
#include <ydb/core/base/hive.h>
#include <ydb/core/base/reassign_tablets.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/blobstorage/crypto/default.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/blob_depot/blob_depot.h>
#include <ydb/core/blobstorage/nodewarden/node_warden.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_tools.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/protos/counters_hive.pb.h>
#include <ydb/core/protos/follower_group.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/protos/tx_proxy.pb.h>
#include <ydb/core/mind/bscontroller/bsc.h>
#include <ydb/core/mind/tenant_pool.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tablet/tablet_impl.h>
#include <ydb/core/tablet/resource_broker.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tenant_runtime.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/mediator/mediator.h>
#include <ydb/core/util/random.h>

#include <ydb/core/mind/hive/hive_events.h>

#include <ydb/library/actors/interconnect/interconnect_impl.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/malloc/api/malloc.h>
#include <library/cpp/protobuf/json/proto2json.h>
#include <ydb/library/actors/core/interconnect.h>
#include <util/stream/null.h>
#include <util/string/printf.h>
#include <util/string/subst.h>
#include <util/system/sanitizers.h>
#include <util/system/datetime.h>
#include <util/stream/file.h>
#include <util/system/env.h>

#include <google/protobuf/text_format.h>
#include <library/cpp/testing/unittest/registar.h>

#include "ut_common.h"

#ifdef NDEBUG
#define Ctest Cnull
#else
#define Ctest Cerr
#endif

const bool STRAND_PDISK = true;
const char *DOMAIN_NAME = "dc-1";

namespace NKikimr {

using NNodeWhiteboard::TTabletId;
using NNodeWhiteboard::TFollowerId;

namespace {
    using namespace NActors;

    void SetupLogging(TTestActorRuntime& runtime) {
        NActors::NLog::EPriority priority = ENABLE_DETAILED_HIVE_LOG ? NLog::PRI_DEBUG : NLog::PRI_NOTICE;
        NActors::NLog::EPriority otherPriority = priority;

        if (ENABLE_DETAILED_HIVE_LOG) {
            runtime.SetLogPriority(NKikimrServices::HIVE, NLog::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_TRACE);
        } else {
            runtime.SetLogPriority(NKikimrServices::HIVE, priority);
            runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, priority);
        }
        runtime.SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_ERROR);
        runtime.SetLogPriority(NKikimrServices::LOCAL, priority);
        runtime.SetLogPriority(NKikimrServices::TABLET_MAIN, otherPriority);
        runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_NODE, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_SYNCLOG, NLog::PRI_CRIT);
        runtime.SetLogPriority(NKikimrServices::BS_SYNCER, NLog::PRI_CRIT);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_GET, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_PUT, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_COLLECT, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_BLOCK, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_RANGE, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_DISCOVER, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BS_PROXY_BRIDGE, otherPriority);
        runtime.SetLogPriority(NKikimrServices::PIPE_CLIENT, otherPriority);
        runtime.SetLogPriority(NKikimrServices::PIPE_SERVER, otherPriority);
        runtime.SetLogPriority(NKikimrServices::TX_DUMMY, otherPriority);
        runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, otherPriority);
        runtime.SetLogPriority(NKikimrServices::STATESTORAGE, otherPriority);
        runtime.SetLogPriority(NKikimrServices::BOOTSTRAPPER, otherPriority);
        runtime.SetLogPriority(NKikimrServices::TX_COLUMNSHARD, otherPriority);
    }

    THashMap<ui32, TIntrusivePtr<TNodeWardenConfig>> NodeWardenConfigs;

    void SetupDomainInfo(TTestActorRuntime &runtime, TAppPrepare &app)  {
        app.ClearDomainsAndHive();

        ui32 domainUid = TTestTxConfig::DomainUid;
        ui32 planResolution = 50;
        ui64 schemeRoot = TTestTxConfig::SchemeShard;
        ui64 hive = MakeDefaultHiveID();
        auto domain = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds(
                    DOMAIN_NAME, domainUid, schemeRoot,
                    planResolution,
                    TVector<ui64>{TDomainsInfo::MakeTxCoordinatorIDFixed(1)},
                    TVector<ui64>{},
                    TVector<ui64>{TDomainsInfo::MakeTxAllocatorIDFixed(1)},
                    DefaultPoolKinds(2));

        TVector<ui64> ids = runtime.GetTxAllocatorTabletIds();
        ids.insert(ids.end(), domain->TxAllocators.begin(), domain->TxAllocators.end());
        runtime.SetTxAllocatorTabletIds(ids);

        app.AddDomain(domain.Release());
        app.AddHive(hive);
    }

    static TString STORAGE_POOL = "def";

    void SetupChannels(TAppPrepare &app) {
        TIntrusivePtr<TChannelProfiles> channelProfiles = new TChannelProfiles;
        channelProfiles->Profiles.emplace_back();
        TChannelProfiles::TProfile &profile = channelProfiles->Profiles.back();
        for (ui32 channelIdx = 0; channelIdx < 3; ++channelIdx) {
            profile.Channels.push_back(
                TChannelProfiles::TProfile::TChannel(TBlobStorageGroupType::ErasureNone, 0, NKikimrBlobStorage::TVDiskKind::Default));
        }
        app.SetChannels(std::move(channelProfiles));
    }

    static TChannelBind GetChannelBind(const TString& storagePool) {
        TChannelBind bind;
        bind.SetStoragePoolName(storagePool);
        return bind;
    }

    static TChannelsBindings BINDED_CHANNELS = {GetChannelBind(STORAGE_POOL + "1"), GetChannelBind(STORAGE_POOL + "2"), GetChannelBind(STORAGE_POOL + "3")};

    static TString GetPDiskPath(ui32 nodeIdx) {
        return TStringBuilder() << "SectorMap:" << nodeIdx << ":3200";
    }

    void SetupNodeWarden(TTestActorRuntime &runtime) {
        SetupPDiskSubsystem(&runtime, STRAND_PDISK);
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig = new TNodeWardenConfig();
                //nodeWardenConfig->Monitoring = monitoring;
            auto* serviceSet = nodeWardenConfig->BlobStorageConfig->MutableServiceSet();
            serviceSet->AddAvailabilityDomains(0);
            for (ui32 i = 0; i < runtime.GetNodeCount(); ++i) {
                auto* pdisk = serviceSet->AddPDisks();
                pdisk->SetNodeID(runtime.GetNodeId(i));
                pdisk->SetPDiskID(1);
                pdisk->SetPDiskGuid(i + 1);
                pdisk->SetPath(GetPDiskPath(i));
            }
            auto* vdisk = serviceSet->AddVDisks();
            vdisk->MutableVDiskID()->SetGroupID(0);
            vdisk->MutableVDiskID()->SetGroupGeneration(1);
            vdisk->MutableVDiskID()->SetRing(0);
            vdisk->MutableVDiskID()->SetDomain(0);
            vdisk->MutableVDiskID()->SetVDisk(0);
            vdisk->MutableVDiskLocation()->SetNodeID(runtime.GetNodeId(0));
            vdisk->MutableVDiskLocation()->SetPDiskID(1);
            vdisk->MutableVDiskLocation()->SetPDiskGuid(1);
            vdisk->MutableVDiskLocation()->SetVDiskSlotID(0);
            auto* staticGroup = serviceSet->AddGroups();
            staticGroup->SetGroupID(0);
            staticGroup->SetGroupGeneration(1);
            staticGroup->SetErasureSpecies(0); // none
            staticGroup->AddRings()->AddFailDomains()->AddVDiskLocations()->CopyFrom(vdisk->GetVDiskLocation());

            TIntrusivePtr<TNodeWardenConfig> existingNodeWardenConfig = NodeWardenConfigs[nodeIndex];
            if (existingNodeWardenConfig != nullptr) {
                std::swap(nodeWardenConfig->SectorMaps, existingNodeWardenConfig->SectorMaps);
            }

            NodeWardenConfigs[nodeIndex] = nodeWardenConfig;
        }
    }

    void SetupPDisk(TTestActorRuntime &runtime) {
        if (runtime.GetNodeCount() == 0)
            return;
        static ui64 iteration = 0;
        ++iteration;

        for (ui32 i = 0; i < runtime.GetNodeCount(); ++i) {
            TIntrusivePtr<TNodeWardenConfig> nodeWardenConfig = NodeWardenConfigs[i];

            TString pDiskPath = GetPDiskPath(i);
            TIntrusivePtr<NPDisk::TSectorMap> sectorMap;
            ui64 pDiskSize = 32ull << 30ull;
            ui64 pDiskChunkSize = 32u << 20u;
            auto& existing = nodeWardenConfig->SectorMaps[pDiskPath];
            if (existing && existing->DeviceSize == pDiskSize) {
                sectorMap = existing;
            } else {
                sectorMap.Reset(new NPDisk::TSectorMap(pDiskSize));
                nodeWardenConfig->SectorMaps[pDiskPath] = sectorMap;
            }
            ui64 pDiskGuid = i + 1;
            TFormatOptions options;
            options.SectorMap = sectorMap;
            options.EnableSmallDiskOptimization = false;
            FormatPDisk(
                        pDiskPath,
                        pDiskSize,
                        4 << 10,
                        pDiskChunkSize,
                        pDiskGuid,
                        0x1234567890 + iteration,
                        0x4567890123 + iteration,
                        0x7890123456 + iteration,
                        NPDisk::YdbDefaultPDiskSequence,
                        TString(""),
                        options);
        }
    }

    TLocalConfig::TPtr MakeTenantLocalConfig() {
        TLocalConfig::TPtr localConfig(new TLocalConfig());
        localConfig->TabletClassInfo[TTabletTypes::Dummy].SetupInfo = new TTabletSetupInfo(
                    &CreateFlatDummyTablet,
                    TMailboxType::Simple, 0,
                    TMailboxType::Simple, 0);
        localConfig->TabletClassInfo[TTabletTypes::Hive].SetupInfo = new TTabletSetupInfo(
                    &CreateDefaultHive,
                    TMailboxType::Simple, 0,
                    TMailboxType::Simple, 0);
        return localConfig;
    }

    TLocalConfig::TPtr MakeDefaultLocalConfig() {
        auto localConfig = MakeTenantLocalConfig();
        localConfig->TabletClassInfo[TTabletTypes::Mediator].SetupInfo = new TTabletSetupInfo(
                    &CreateTxMediator,
                    TMailboxType::Simple, 0,
                    TMailboxType::Simple, 0);
        localConfig->TabletClassInfo[TTabletTypes::ColumnShard].SetupInfo = new TTabletSetupInfo(
                    &CreateColumnShard,
                    TMailboxType::Simple, 0,
                    TMailboxType::Simple, 0);
        return localConfig;
    }

    void SetupLocals(TTestActorRuntime &runtime, bool isLocalEnabled) {
        if (!isLocalEnabled) {
            return;
        }

        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            auto localConfig = MakeDefaultLocalConfig();
            TTenantPoolConfig::TPtr tenantPoolConfig = new TTenantPoolConfig(localConfig);
            tenantPoolConfig->AddStaticSlot(DOMAIN_NAME);

            runtime.AddLocalService(MakeTenantPoolRootID(), TActorSetupCmd(
                CreateTenantPool(tenantPoolConfig), TMailboxType::Revolving, 0), nodeIndex);
        }
    }

    void EnableSchedule(TTestActorRuntime &runtime, bool isLocalEnabled) {
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            if (isLocalEnabled) {
                TActorId localActor = runtime.GetLocalServiceId(MakeLocalID(runtime.GetNodeId(nodeIndex)), nodeIndex);
                runtime.EnableScheduleForActor(localActor, true);
            }
            runtime.EnableScheduleForActor(runtime.GetLocalServiceId(MakeBlobStorageNodeWardenID(runtime.GetNodeId(nodeIndex)), nodeIndex), true);
            runtime.EnableScheduleForActor(runtime.GetLocalServiceId(MakeTabletResolverID(), nodeIndex), true);
        }
    }

    void SetupServices(TTestActorRuntime &runtime, bool isLocalEnabled, const std::function<void(TAppPrepare&)> & appConfigSetup) {
        TAppPrepare app;

        SetupDomainInfo(runtime, app);
        SetupChannels(app);

        app.SetMinRequestSequenceSize(10); // for smaller sequences and high interaction between root and domain hives
        app.SetRequestSequenceSize(10);
        app.SetHiveStoragePoolFreshPeriod(0);

        app.HiveConfig.SetMaxNodeUsageToKick(0.9);
        app.HiveConfig.SetMinCounterScatterToBalance(0.02);
        app.HiveConfig.SetMinScatterToBalance(0.5);
        app.HiveConfig.SetObjectImbalanceToBalance(0.02);
        app.HiveConfig.SetScaleInWindowSize(1);
        app.HiveConfig.SetScaleOutWindowSize(1);
        if (appConfigSetup) {
            appConfigSetup(app);
        }

        SetupNodeWarden(runtime);
        SetupPDisk(runtime);

        SetupLocals(runtime, isLocalEnabled);

        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            SetupStateStorage(runtime, nodeIndex);
            SetupBSNodeWarden(runtime, nodeIndex, NodeWardenConfigs[nodeIndex]);
            SetupTabletResolver(runtime, nodeIndex);
            SetupNodeWhiteboard(runtime, nodeIndex);
        }

        runtime.Initialize(app.Unwrap());

        EnableSchedule(runtime, isLocalEnabled);

        const ui32 domainsNum = 1;
        const ui32 disksInDomain = 1;
        if (!runtime.IsRealThreads()) {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(
                TEvBlobStorage::EvLocalRecoveryDone, domainsNum * disksInDomain));
            runtime.DispatchEvents(options);
        }

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeBSControllerID(), TTabletTypes::BSController),
            &CreateFlatBsController);
    }

    void SetupBoxAndStoragePool(TTestActorRuntime &runtime, ui32 numGroups = 1, const TString& storagePoolNamePrefix = STORAGE_POOL, ui64 numPools = 3) {
        TActorId sender = runtime.AllocateEdgeActor();

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();

        runtime.Send(new IEventHandle(GetNameserviceActorId(), sender, new TEvInterconnect::TEvListNodes));
        TAutoPtr<IEventHandle> handleNodesInfo;
        auto nodesInfo = runtime.GrabEdgeEventRethrow<TEvInterconnect::TEvNodesInfo>(handleNodesInfo);

        auto bsConfigureRequest = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();

        NKikimrBlobStorage::TDefineBox boxConfig;
        boxConfig.SetBoxId(1);

        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            ui32 nodeId = runtime.GetNodeId(nodeIndex);
            Y_ABORT_UNLESS(nodesInfo->Nodes[nodeIndex].NodeId == nodeId);
            auto& nodeInfo = nodesInfo->Nodes[nodeIndex];

            NKikimrBlobStorage::TDefineHostConfig hostConfig;
            hostConfig.SetHostConfigId(nodeId);
            hostConfig.AddDrive()->SetPath(GetPDiskPath(nodeIndex));
            bsConfigureRequest->Record.MutableRequest()->AddCommand()->MutableDefineHostConfig()->CopyFrom(hostConfig);

            auto &host = *boxConfig.AddHost();
            host.MutableKey()->SetFqdn(nodeInfo.Host);
            host.MutableKey()->SetIcPort(nodeInfo.Port);
            Cerr << "node " << nodeId << " [host] " << nodeInfo.Host << ":" << nodeInfo.Port << Endl;
            host.SetHostConfigId(hostConfig.GetHostConfigId());
        }
        bsConfigureRequest->Record.MutableRequest()->AddCommand()->MutableDefineBox()->CopyFrom(boxConfig);

        for (ui64 i = 1; i <= numPools; ++i) {
            NKikimrBlobStorage::TDefineStoragePool storagePool;
            storagePool.SetBoxId(1);
            storagePool.SetStoragePoolId(i);
            storagePool.SetName(storagePoolNamePrefix + ToString(i));
            storagePool.SetErasureSpecies("none");
            storagePool.SetVDiskKind("Default");
            storagePool.SetKind("DefaultStoragePool");
            storagePool.SetNumGroups(numGroups);
            storagePool.AddPDiskFilter()->AddProperty()->SetType(NKikimrBlobStorage::ROT);
            bsConfigureRequest->Record.MutableRequest()->AddCommand()->MutableDefineStoragePool()->CopyFrom(storagePool);
        }

        runtime.SendToPipe(MakeBSControllerID(), sender, bsConfigureRequest.Release(), 0, pipeConfig);

        TAutoPtr<IEventHandle> handleConfigureResponse;
        auto configureResponse = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(handleConfigureResponse);
        if (!configureResponse->Record.GetResponse().GetSuccess()) {
            Ctest << "\n\n configResponse is #" << configureResponse->Record.DebugString() << "\n\n";
        }
        UNIT_ASSERT(configureResponse->Record.GetResponse().GetSuccess());
    }

    void Setup(TTestActorRuntime& runtime, bool isLocalEnabled = true, ui32 numGroups = 1, const std::function<void(TAppPrepare&)> & appConfigSetup = nullptr, ui64 numPools = 3) {
        using namespace NMalloc;
        TMallocInfo mallocInfo = MallocInfo();
        mallocInfo.SetParam("FillMemoryOnAllocation", "false");
        SetupLogging(runtime);
        SetupServices(runtime, isLocalEnabled, appConfigSetup);
        SetupBoxAndStoragePool(runtime, numGroups, STORAGE_POOL, numPools);
    }

    class THiveInitialEventsFilter : TNonCopyable {
        bool IsDone;
    public:
        THiveInitialEventsFilter()
            : IsDone(false)
        {}

        TTestActorRuntime::TEventFilter Prepare() {
            IsDone = false;
            return [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
                return (*this)(runtime, event);
            };
        }

        bool operator()(TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            Y_UNUSED(runtime);
            if (event->GetTypeRewrite() == TEvHive::EvCreateTablet) {
                IsDone = true;
                return true;
            }

            return !IsDone;
        }
    };

    class THiveEveryEventFilter : TNonCopyable {
    public:
        THiveEveryEventFilter()
        {}

        TTestActorRuntime::TEventFilter Prepare() {
            return [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
                return (*this)(runtime, event);
            };
        }

        bool operator()(TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            Y_UNUSED(runtime);
            Y_UNUSED(event);
            return false;
            /*return (event->GetTypeRewrite() >= EventSpaceBegin(TKikimrEvents::ES_HIVE)
                && event->GetTypeRewrite() < EventSpaceEnd(TKikimrEvents::ES_HIVE));*/
        }
    };


    class TListEventFilter {
    private:
        std::unordered_set<ui32> EventTypes;
    public:
        TListEventFilter(std::initializer_list<ui32> types)
            : EventTypes(types.begin(), types.end())
        {}

        TTestActorRuntime::TEventFilter Prepare() {
            return [&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
                return (*this)(runtime, event);
            };
        }

        bool operator()(TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& event) {
            return EventTypes.contains(event->GetTypeRewrite());
        }
    };

}

void FormatPDiskForTest(TString path, ui64 diskSize, ui32 chunkSize, ui64 guid,
        TIntrusivePtr<NPDisk::TSectorMap> sectorMap) {
    NPDisk::TKey chunkKey;
    NPDisk::TKey logKey;
    NPDisk::TKey sysLogKey;
    SafeEntropyPoolRead(&chunkKey, sizeof(NKikimr::NPDisk::TKey));
    SafeEntropyPoolRead(&logKey, sizeof(NKikimr::NPDisk::TKey));
    SafeEntropyPoolRead(&sysLogKey, sizeof(NKikimr::NPDisk::TKey));

    TFormatOptions options;
    options.SectorMap = sectorMap;
    options.EnableSmallDiskOptimization = false;
    NKikimr::FormatPDisk(path, diskSize, 4 << 10, chunkSize, guid,
        chunkKey, logKey, sysLogKey, NPDisk::YdbDefaultPDiskSequence, "", options);
}

void InitSchemeRoot(TTestBasicRuntime& runtime, const TActorId& sender) {
    auto evTx = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>(1, TTestTxConfig::SchemeShard);
    auto transaction = evTx->Record.AddTransaction();
    transaction->SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpAlterSubDomain);
    transaction->SetWorkingDir("/");
    auto op = transaction->MutableSubDomain();
    op->SetName(DOMAIN_NAME);

    for (const auto& [kind, pool] :runtime.GetAppData().DomainsInfo->GetDomain(0).StoragePoolTypes) {
        auto* p = op->AddStoragePools();
        p->SetKind(kind);
        p->SetName(pool.GetName());
    }

    runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, evTx.Release(), 0, GetPipeConfigWithRetries());

    {
        TAutoPtr<IEventHandle> handle;
        auto event = runtime.GrabEdgeEvent<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle);
        UNIT_ASSERT_VALUES_EQUAL(event->Record.GetSchemeshardId(), TTestTxConfig::SchemeShard);
        UNIT_ASSERT_VALUES_EQUAL(event->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
    }

// there is no coordinators, so transaction is doomed to hung
//
//    auto evSubscribe = MakeHolder<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletion>(1);
//    runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, evSubscribe.Release(), 0, GetPipeConfigWithRetries());

//    {
//        TAutoPtr<IEventHandle> handle;
//        auto event = runtime.GrabEdgeEvent<NSchemeShard::TEvSchemeShard::TEvNotifyTxCompletionResult>(handle);
//        UNIT_ASSERT_VALUES_EQUAL(event->Record.GetTxId(), 1);
//    }
}

Y_UNIT_TEST_SUITE(THiveTest) {
    template <std::ranges::range TRange>
    static double GetStDev(const TRange& values) {
        double sum = double();
        size_t cnt = 0;
        for (const auto& v : values) {
            sum += v;
            ++cnt;
        }
        if (cnt == 0) {
            return sum;
        }
        double mean = sum / cnt;
        sum = double();
        for (const auto& v : values) {
            auto diff = (double)v - mean;
            sum += diff * diff;
        }
        auto div = sum / cnt;
        auto st_dev = ::sqrt(div);
        return st_dev;
    }

    template <typename KeyType, typename ValueType>
    static ValueType GetMinMaxDiff(const THashMap<KeyType, ValueType>& values) {
        ValueType minVal = std::numeric_limits<ValueType>::max();
        ValueType maxVal = std::numeric_limits<ValueType>::min();

        if (values.empty()) {
            return std::numeric_limits<ValueType>::max();
        }

        for (const auto& v : values) {
            minVal = std::min(minVal, v.second);
            maxVal = std::max(maxVal, v.second);
        }
        return maxVal - minVal;
    }

    void SendToLocal(TTestActorRuntime &runtime, ui32 nodeIndex, IEventBase* event) {
        TActorId local = MakeLocalID(runtime.GetNodeId(nodeIndex));
        runtime.Send(new IEventHandle(local, TActorId(), event), nodeIndex);
    }

    void SendKillLocal(TTestActorRuntime &runtime, ui32 nodeIndex) {
        SendToLocal(runtime, nodeIndex, new TEvents::TEvPoisonPill());
    }

    void WaitForEvServerDisconnected(TTestActorRuntime &runtime) {
        TDispatchOptions disconnectOptions;
        disconnectOptions.FinalEvents.push_back(
            TDispatchOptions::TFinalEventCondition(TEvTabletPipe::EvServerDisconnected));
        runtime.DispatchEvents(disconnectOptions);
    }

    ui64 SendCreateTestTablet(TTestActorRuntime &runtime, ui64 hiveTablet, ui64 testerTablet,
            THolder<TEvHive::TEvCreateTablet> ev, ui32 nodeIndex, bool doWaitForResult,
            NKikimrProto::EReplyStatus expectedStatus = NKikimrProto::OK) {
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, ev.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT(createTabletReply);
        UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), expectedStatus,
            (ui32)createTabletReply->Record.GetStatus() << " != " << (ui32)expectedStatus);
        UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetOwner(), testerTablet,
            createTabletReply->Record.GetOwner() << " != " << testerTablet);
        ui64 tabletId = createTabletReply->Record.GetTabletID();
        while (doWaitForResult) {
            auto tabletCreationResult = runtime.GrabEdgeEventRethrow<TEvHive::TEvTabletCreationResult>(handle);
            if (tabletId == tabletCreationResult->Record.GetTabletID()) {
                UNIT_ASSERT(tabletCreationResult);
                UNIT_ASSERT_EQUAL_C(tabletCreationResult->Record.GetStatus(), NKikimrProto::OK,
                    (ui32)tabletCreationResult->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
                break;
            }
        }
        return tabletId;
    }

    void WaitForHiveOwnerIndexRemoval(TTestActorRuntime& runtime, ui64 hive, ui64 owner, ui64 index) {
        const auto edge = runtime.AllocateEdgeActor();
        const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);
        for (;;) {
            runtime.SendToPipe(hive, edge, new TEvHive::TEvLookupTablet(owner, index), 0, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
            if (reply->Get()->Record.GetStatus() == NKikimrProto::NODATA) {
                return;
            }
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_C(runtime.GetCurrentTime() < deadline, "Hive did not remove the old owner index");
            runtime.SimulateSleep(TDuration::MilliSeconds(10));
        }
    }

    void WaitForPhysicalTabletRemoval(TTestActorRuntime& runtime, ui64 hive, ui64 tabletId) {
        const auto edge = runtime.AllocateEdgeActor();
        const auto deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);
        for (;;) {
            auto query = MakeHolder<TEvTablet::TEvLocalMKQL>();
            query->Record.MutableProgram()->MutableProgram()->SetText(TStringBuilder()
                << "((let row (SelectRow 'Tablet '('('ID (Uint64 '" << tabletId << "))) '('ID)))"
                << "(return (AsList (SetResult 'row row))))");
            runtime.SendToPipe(hive, edge, query.Release(), 0, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(edge);
            const auto& record = reply->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL_C(record.GetStatus(), NKikimrProto::OK, record.ShortDebugString());
            const auto& result = record.GetExecutionEngineEvaluatedResponse().GetValue().GetStruct(0);
            UNIT_ASSERT(result.HasOptional());
            if (!result.GetOptional().HasOptional()) {
                return;
            }
            UNIT_ASSERT_C(runtime.GetCurrentTime() < deadline, "Hive did not delete tablet " << tabletId);
            runtime.SimulateSleep(TDuration::MilliSeconds(10));
        }
    }

    bool SendDeleteTestTablet(TTestActorRuntime &runtime, ui64 hiveTablet,
            THolder<TEvHive::TEvDeleteTablet> ev, ui32 nodeIndex = 0,
            std::optional<NKikimrProto::EReplyStatus> expectedStatus = NKikimrProto::OK) {
        bool seenEvDeleteTabletResult = false;
        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvTabletBase::EvDeleteTabletResult) {
                seenEvDeleteTabletResult = true;
            }
            return prevObserverFunc(event);
        });
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, ev.Release(), 0, GetPipeConfigWithRetries());
        if (expectedStatus) {
            TAutoPtr<IEventHandle> handle;
            auto deleteTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(handle);
            UNIT_ASSERT(deleteTabletReply);
            UNIT_ASSERT_EQUAL_C(deleteTabletReply->Record.GetStatus(), *expectedStatus,
                (ui32)deleteTabletReply->Record.GetStatus() << " != " << (ui32)*expectedStatus);
        }
        runtime.SetObserverFunc(prevObserverFunc);
        return seenEvDeleteTabletResult;
    }

    bool SendDeleteTestOwner(TTestActorRuntime &runtime, ui64 hiveTablet,
                              THolder<TEvHive::TEvDeleteOwnerTablets> ev, ui32 nodeIndex = 0,
                              NKikimrProto::EReplyStatus expectedStatus = NKikimrProto::OK) {
        ui64 owner = ev->Record.GetOwner();
        ui64 txId = ev->Record.GetTxId();

        bool seenEvDeleteTabletResult = false;
        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvTabletBase::EvDeleteTabletResult) {
                seenEvDeleteTabletResult = true;
            }
            return prevObserverFunc(event);
        });
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, ev.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto deleteTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteOwnerTabletsReply>(handle);
        UNIT_ASSERT(deleteTabletReply);
        UNIT_ASSERT_EQUAL_C(deleteTabletReply->Record.GetStatus(), expectedStatus,
                            (ui32)deleteTabletReply->Record.GetStatus() << " != " << (ui32)expectedStatus);
        UNIT_ASSERT_EQUAL_C(deleteTabletReply->Record.GetOwner(), owner,
                            deleteTabletReply->Record.GetOwner() << " != " << owner);
        UNIT_ASSERT_EQUAL_C(deleteTabletReply->Record.GetTxId(), txId,
                            deleteTabletReply->Record.GetTxId() << " != " << txId);
        runtime.SetObserverFunc(prevObserverFunc);
        return seenEvDeleteTabletResult;
    }

    void WaitEvDeleteTabletResult(TTestActorRuntime& runtime) {
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvTabletBase::EvDeleteTabletResult);
        runtime.DispatchEvents(options);
    }

    void SendStopTablet(TTestActorRuntime &runtime, ui64 hiveTablet, ui64 tabletId, ui32 nodeIndex) {
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvStopTablet(tabletId), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto stopTabletResult = runtime.GrabEdgeEventRethrow<TEvHive::TEvStopTabletResult>(handle);
        UNIT_ASSERT(stopTabletResult);
        UNIT_ASSERT_EQUAL_C(stopTabletResult->Record.GetTabletID(), tabletId,
            stopTabletResult->Record.GetTabletID() << " != " << tabletId);
        UNIT_ASSERT_EQUAL_C(stopTabletResult->Record.GetStatus(), NKikimrProto::OK,
            (ui32)stopTabletResult->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
    }

    template <typename... TReassignArgs>
    void SendReassignTablet(TTestActorRuntime &runtime,
                            ui64 hiveTablet,
                            TReassignArgs&&... args) {
        TActorId senderB = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvReassignTablet(args...), 0, GetPipeConfigWithRetries());
    }

    void SendReassignTabletSpace(TTestActorRuntime &runtime,
                                 ui64 hiveTablet,
                                 ui64 tabletId,
                                 const TVector<ui32>& channels,
                                 ui32 nodeIndex) {
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvReassignTabletSpace(tabletId, channels), 0, GetPipeConfigWithRetries());
    }

    TActorId GetHiveActor(TTestActorRuntime& runtime, ui64 hiveTablet) {
        TActorId senderB = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvTabletMetrics, 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
        return handle->Sender;
    }

    TActorId GetBscActor(TTestActorRuntime& runtime, ui64 bsControllerTablet) {
        TActorId senderB = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(bsControllerTablet, senderB, new TEvBlobStorage::TEvControllerConfigRequest, 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(handle);
        return handle->Sender;
    }

    void MakeSureTabletIsDown(TTestActorRuntime &runtime, ui64 tabletId, ui32 nodeIndex) {
        TActorId sender = runtime.AllocateEdgeActor(nodeIndex);
        runtime.ConnectToPipe(tabletId, sender, nodeIndex, NTabletPipe::TClientConfig());
        bool isException = false;
        TEvTabletPipe::TEvClientConnected* clientConnectedResult;
        TAutoPtr<IEventHandle> handle;
        try {
            do {
                clientConnectedResult = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(handle);
            } while(handle->Recipient != sender);
        } catch (...) {
            isException = true;
        }
        UNIT_ASSERT(isException || clientConnectedResult->Status != NKikimrProto::OK);
        runtime.ResetScheduledCount();
    }

    void CreateLocal(TTestActorRuntime &runtime, ui32 nodeIndex, TLocalConfig::TPtr localConfig = {}) {
        if (localConfig == nullptr) {
            localConfig = MakeDefaultLocalConfig();
        }
        TTenantPoolConfig::TPtr tenantPoolConfig = new TTenantPoolConfig(localConfig);
        tenantPoolConfig->AddStaticSlot(DOMAIN_NAME);

        TActorId actorId = runtime.Register(
            CreateTenantPool(tenantPoolConfig), nodeIndex, 0, TMailboxType::Revolving, 0);
        runtime.EnableScheduleForActor(actorId, true);
        runtime.RegisterService(MakeTenantPoolRootID(), actorId, nodeIndex);
    }

    void CreateLocalForTenant(TTestActorRuntime &runtime, ui32 nodeIndex, const TString& tenant,
                              TLocalConfig::TPtr localConfig = MakeTenantLocalConfig()) {
        TTenantPoolConfig::TPtr tenantPoolConfig = new TTenantPoolConfig(localConfig);
        // tenantPoolConfig->AddStaticSlot(DOMAIN_NAME);
        tenantPoolConfig->AddStaticSlot(tenant);

        TActorId actorId = runtime.Register(
            CreateTenantPool(tenantPoolConfig), nodeIndex, 0, TMailboxType::Revolving, 0);
        runtime.EnableScheduleForActor(actorId, true);
        runtime.RegisterService(MakeTenantPoolID(runtime.GetNodeId(nodeIndex)), actorId, nodeIndex);
    }

    void MakeSureTabletIsUp(TTestActorRuntime &runtime, ui64 tabletId, ui32 nodeIndex, NTabletPipe::TClientConfig* pipeConfig = nullptr, bool* roleConnected = nullptr) {
        TActorId sender = runtime.AllocateEdgeActor(nodeIndex);
        runtime.ConnectToPipe(tabletId, sender, nodeIndex, pipeConfig ? *pipeConfig : GetPipeConfigWithRetries());
        for(;;) {
            TAutoPtr<IEventHandle> handle;
            auto clientConnectedResult = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(handle);
            if (handle->Recipient == sender) {
                UNIT_ASSERT(clientConnectedResult->Status == NKikimrProto::OK);
                if (roleConnected != nullptr) {
                    *roleConnected = clientConnectedResult->Leader;
                }
                break;
            }
        }
    }

    void MakeSureTheTabletIsDeleted(TTestActorRuntime &runtime, ui64 hiveTablet, ui64 tabletId) {
        TActorId sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletID(), tabletId);
        }
    }

    void WaitForTabletIsUp(
                TTestActorRuntime &runtime,
                i64 tabletId,
                ui32 nodeIndex,
                NTabletPipe::TClientConfig* pipeConfig = nullptr,
                bool* roleConnected = nullptr,
                ui32 maxAttempts = 10) {
        TActorId sender = runtime.AllocateEdgeActor(nodeIndex);
        ui32 attempts = 0;
        runtime.ConnectToPipe(tabletId, sender, nodeIndex, pipeConfig ? *pipeConfig : GetPipeConfigWithRetries());
        for(;;) {
            TAutoPtr<IEventHandle> handle;
            auto result = runtime.GrabEdgeEventsRethrow<TEvTabletPipe::TEvClientConnected, TEvTabletPipe::TEvClientDestroyed>(handle);
            if (handle->Recipient == sender) {
                if (std::get<TEvTabletPipe::TEvClientDestroyed*>(result) != nullptr) {
                    UNIT_ASSERT(++attempts < maxAttempts);
                    runtime.ConnectToPipe(tabletId, sender, nodeIndex, pipeConfig ? *pipeConfig : GetPipeConfigWithRetries());
                    continue;
                }
                TEvTabletPipe::TEvClientConnected* event = std::get<TEvTabletPipe::TEvClientConnected*>(result);
                UNIT_ASSERT(event != nullptr);
                UNIT_ASSERT(event->Type() == TEvTabletPipe::TEvClientConnected::EventType);
                UNIT_ASSERT(event->Status == NKikimrProto::OK);
                if (roleConnected != nullptr) {
                    *roleConnected = event->Leader;
                }
                break;
            }
        }
    }

    bool CheckTabletIsUp(
                TTestActorRuntime &runtime,
                i64 tabletId,
                ui32 nodeIndex,
                NTabletPipe::TClientConfig* pipeConfig = nullptr,
                bool* roleConnected = nullptr,
                ui32 maxAttempts = 10) {
        TActorId sender = runtime.AllocateEdgeActor(nodeIndex);
        ui32 attempts = 0;
        runtime.ConnectToPipe(tabletId, sender, nodeIndex, pipeConfig ? *pipeConfig : GetPipeConfigWithRetries());
        for(;;) {
            TAutoPtr<IEventHandle> handle;
            auto result = runtime.GrabEdgeEventsRethrow<TEvTabletPipe::TEvClientConnected, TEvTabletPipe::TEvClientDestroyed>(handle);
            if (handle->Recipient == sender) {
                if (std::get<TEvTabletPipe::TEvClientDestroyed*>(result) != nullptr) {
                    if (++attempts >= maxAttempts) {
                        Ctest << "Couldn't establish pipe because of TEvClientDestroyed" << Endl;
                        return false;
                    }
                    runtime.ConnectToPipe(tabletId, sender, nodeIndex, pipeConfig ? *pipeConfig : GetPipeConfigWithRetries());
                    continue;
                }
                TEvTabletPipe::TEvClientConnected* event = std::get<TEvTabletPipe::TEvClientConnected*>(result);
                if ((event != nullptr)
                        && (event->Type() == TEvTabletPipe::TEvClientConnected::EventType)
                        && (event->Status == NKikimrProto::OK)) {
                    if (roleConnected != nullptr) {
                        *roleConnected = event->Leader;
                    }
                    return true;
                } else {
                    if ((event != nullptr)
                            && (event->Type() == TEvTabletPipe::TEvClientConnected::EventType)
                            && (event->Status == NKikimrProto::TRYLATER || event->Status == NKikimrProto::ERROR)) {
                        if (++attempts >= maxAttempts) {
                            Ctest << "Couldn't establish pipe because of status " << event->Status << Endl;
                            return false;
                        }
                        runtime.ConnectToPipe(tabletId, sender, nodeIndex, pipeConfig ? *pipeConfig : GetPipeConfigWithRetries());
                        continue;
                    }
                    return false;
                }
            }
        }
    }

    static bool TabletActiveEvent(IEventHandle& ev) {
        if (ev.GetTypeRewrite() == NNodeWhiteboard::TEvWhiteboard::EvTabletStateUpdate) {
            if (ev.Get<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateUpdate>()->Record.GetState()
                    == NKikimrWhiteboard::TTabletStateInfo::Active) {
                return true;
            }
        }
        /*if (ev.GetTypeRewrite() == TEvLocal::TEvTabletStatus::EventType) {
            if (ev.Get<TEvLocal::TEvTabletStatus>()->Record.GetStatus() == TEvLocal::TEvTabletStatus::StatusOk) {
                return true;
            }
        }*/
        return false;
    }

    void WaitForTabletsBecomeActive(TTestActorRuntime& runtime, ui32 count) {
        TDispatchOptions options;
        options.FinalEvents.emplace_back(&NTestSuiteTHiveTest::TabletActiveEvent, count);
        runtime.DispatchEvents(options);
    }

    void WaitForBootQueue(TTestBasicRuntime& runtime, ui64 hiveTabletId) {
        for (;;) {
            auto counters = GetCounters(runtime, hiveTabletId);
            ui64 bootQueueSize = counters.GetTabletCounters().GetAppCounters().GetSimpleCounters(NHive::COUNTER_BOOTQUEUE_SIZE).GetValue();
            ui64 waitQueueSize = counters.GetTabletCounters().GetAppCounters().GetSimpleCounters(NHive::COUNTER_WAITQUEUE_SIZE).GetValue();
            Ctest << "Hive/BootQueueSize=" << bootQueueSize << Endl;
            Ctest << "Hive/WaitQueueSize=" << bootQueueSize << Endl;
            if (bootQueueSize == 0 && waitQueueSize == 0) {
                break;
            }
            TDispatchOptions options;
            runtime.DispatchEvents(options, TDuration::MilliSeconds(500));
        }
    }

    void BalanceTablets(TTestBasicRuntime& runtime, ui64 hiveTabletId, const TActorId& sender) {
        runtime.SendToPipe(hiveTabletId, sender, new NHive::TEvPrivate::TEvProcessTabletBalancer, 0, GetPipeConfigWithRetries());
    }

    void BalanceTablets(TTestBasicRuntime& runtime, ui64 hiveTabletId) {
        BalanceTablets(runtime, hiveTabletId, runtime.AllocateEdgeActor());
    }

    struct TLocalMetricsSnapshotTest {
        class TMetricsTestHive : public NHive::TTestHive {
        public:
            using TTestHive::TTestHive;

            void SetMetricsOverloaded(bool overloaded) {
                UpdateTabletMetricsInProgress = overloaded ? MAX_UPDATE_TABLET_METRICS_IN_PROGRESS : 0;
            }
        };

        static constexpr ui64 ControlledUpdate = 0x123456789;
        struct TPacket {
            NKikimrHive::TEvTabletMetrics Record;
            ui64 Cookie;
            TActorId Sender;
            TActorId Hive;
        };
        TTestBasicRuntime Runtime{1, false};
        const ui64 HiveTablet = MakeDefaultHiveID();
        const bool Legacy;
        const ui32 Groups;
        const bool Quiet;
        ui64 TabletId = 0;
        TMetricsTestHive* LiveHive = nullptr;
        TActorId Sender;
        TActorId Registrar;
        ui64 ReportedCpuMaximum = 0;
        std::function<void(NKikimrWhiteboard::TSystemStateInfo&)> AdjustSystemState;
        TVector<TPacket> Packets;
        THashSet<IEventHandle*> InjectedAcks;
        TBlockEvents<TEvLocal::TEvTabletMetricsAck> Acks;
        TTestActorRuntime::TEventObserverHolder AutoMetrics;
        TTestActorRuntime::TEventObserverHolder SystemUsage;
        TTestActorRuntime::TEventObserverHolder Capture;

        explicit TLocalMetricsSnapshotTest(bool legacy = false, ui32 groups = 0, bool quiet = true)
            : Legacy(legacy)
            , Groups(groups)
            , Quiet(quiet)
            , Acks(Runtime, [this](const auto& ev) { return InjectedAcks.erase(ev.Get()) == 0; })
            , AutoMetrics(Runtime.AddObserver<TEvLocal::TEvTabletMetrics>([](auto& ev) {
                // Drive tablet updates explicitly; periodic executor updates are out of this probe.
                if (ev->Cookie != ControlledUpdate) {
                    ev.Reset();
                }
            }))
            , SystemUsage(Runtime.AddObserver<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse>([this](auto& ev) {
                if (Quiet) {
                    ev.Reset();
                } else {
                    for (auto& info : *ev->Get()->Record.MutableSystemStateInfo()) {
                        info.SetNumberOfCpus(16);
                        info.SetMemoryUsedInAlloc(0);
                        info.SetMemoryLimit(64ull << 30);
                        for (auto& pool : *info.MutablePoolStats()) {
                            pool.set_limit(16);
                            pool.set_usage(0);
                        }
                        if (AdjustSystemState) {
                            AdjustSystemState(info);
                        }
                    }
                }
            }))
            , Capture(Runtime.AddObserver<TEvHive::TEvTabletMetrics>([this](auto& ev) {
                if (ReportedCpuMaximum != 0) {
                    ev->Get()->Record.MutableResourceMaximum()->SetCPU(ReportedCpuMaximum);
                }
                Packets.push_back({ev->Get()->Record, ev->Cookie, ev->Sender, ev->GetRecipientRewrite()});
            }))
        {
            // Local's first timer may precede pipe connection; allow it before Bootstrap.
            Runtime.SetRegistrationObserverFunc([](TTestActorRuntimeBase& runtime,
                    const TActorId& parent, const TActorId& actor) {
                TTestActorRuntimeBase::DefaultRegistrationObserver(runtime, parent, actor);
                auto* registered = runtime.FindActor(actor);
                if (registered && registered->GetActivityType() == NKikimrServices::TActivity::LOCAL_ACTOR) {
                    runtime.EnableScheduleForActor(actor, true);
                }
            });
            Setup(Runtime, true, 1, [](TAppPrepare& app) {
                app.HiveConfig.SetResourceChangeReactionPeriod(TDuration::Max().Seconds());
            });
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive),
                [this](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                    LiveHive = new TMetricsTestHive(info, tablet);
                    return LiveHive;
                });
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            Registrar = Runtime.GetLocalServiceId(MakeLocalRegistrarID(Runtime.GetNodeId(0), HiveTablet), 0);
            Runtime.EnableScheduleForActor(Registrar, true);
            Sender = Runtime.AllocateEdgeActor();
            const ui64 owner = MakeTabletID(false, 1);
            TabletId = SendCreateTestTablet(Runtime, HiveTablet, owner,
                MakeHolder<TEvHive::TEvCreateTablet>(owner, 0, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
            MakeSureTabletIsUp(Runtime, TabletId, 0);
            Advance(TDuration::Seconds(12)); // Drain startup node-only metrics and ACKs.
            Packets.clear();
        }

        void Update(ui64 cpu) {
            NKikimrTabletBase::TMetrics values;
            values.SetCPU(cpu);
            values.SetMemory(cpu * 10);
            for (ui32 i = 0; i < Groups; ++i) {
                auto* read = values.AddGroupReadThroughput();
                read->SetGroupID(i + 1);
                read->SetChannel(i % 3);
                read->SetThroughput(cpu);
                auto* write = values.AddGroupWriteThroughput();
                write->SetGroupID(i + 1);
                write->SetChannel(i % 3);
                write->SetThroughput(cpu);
            }
            Update(values);
        }

        void Update(const NKikimrTabletBase::TMetrics& values) {
            Runtime.Send(new IEventHandle(Registrar, Sender,
                new TEvLocal::TEvTabletMetrics(TabletId, 0, values), 0, ControlledUpdate));
            Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        void InjectAck(const NKikimrLocal::TEvTabletMetricsAck& record, TActorId recipient, TActorId sender, ui64 cookie) {
            auto* msg = new TEvLocal::TEvTabletMetricsAck;
            msg->Record.CopyFrom(record);
            auto* handle = new IEventHandle(recipient, sender, msg, 0, cookie);
            InjectedAcks.insert(handle);
            Runtime.Send(handle, 0, true);
            Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        }

        void AckOne() {
            UNIT_ASSERT(!Acks.empty());
            auto ack = std::move(Acks.front());
            Acks.pop_front();
            InjectAck(ack->Get()->Record, ack->GetRecipientRewrite(), ack->Sender, Legacy ? 0 : ack->Cookie);
        }

        void Advance(TDuration duration, bool ack = true) {
            const auto until = Runtime.GetCurrentTime() + duration;
            while (Runtime.GetCurrentTime() < until) {
                Runtime.SimulateSleep(TDuration::MilliSeconds(100));
                if (ack) {
                    while (!Acks.empty()) {
                        AckOne();
                    }
                }
            }
        }

        ui64 TabletRecords() const {
            ui64 count = 0;
            for (const auto& packet : Packets) {
                for (const auto& record : packet.Record.GetTabletMetrics()) {
                    count += record.GetTabletID() == TabletId && record.GetFollowerID() == 0;
                }
            }
            return count;
        }

        ui64 TabletPackets() const {
            ui64 count = 0;
            for (const auto& packet : Packets) {
                count += std::any_of(packet.Record.GetTabletMetrics().begin(), packet.Record.GetTabletMetrics().end(),
                    [&](const auto& record) { return record.GetTabletID() == TabletId; });
            }
            return count;
        }

        ui64 PacketBytes() const {
            ui64 count = 0;
            for (const auto& packet : Packets) {
                count += packet.Record.ByteSizeLong();
            }
            return count;
        }

        const TPacket& LastTabletPacket() const {
            for (auto it = Packets.rbegin(); it != Packets.rend(); ++it) {
                if (it->Record.TabletMetricsSize()) {
                    return *it;
                }
            }
            UNIT_FAIL("No tablet metrics packet");
            Y_ABORT();
        }

        void WaitRecords(ui64 count) {
            const auto until = Runtime.GetCurrentTime() + TDuration::Seconds(120);
            while (TabletRecords() < count && Runtime.GetCurrentTime() < until) {
                Advance(TDuration::MilliSeconds(100), false);
            }
            UNIT_ASSERT_VALUES_EQUAL(TabletRecords(), count);
            Runtime.WaitFor("the metrics ACK is blocked", [&] { return !Acks.empty(); });
        }

        void CheckCPU(ui64 cpu) {
            UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(Runtime, HiveTablet, NHive::COUNTER_METRICS_CPU), cpu);
        }
    };

    Y_UNIT_TEST(TestLocalMetricsTrafficProbe) {
        for (bool legacy : {false, true}) {
            for (ui32 groups : {0, 32}) {
                for (ui32 updates : {1, 2, 8}) {
                    TLocalMetricsSnapshotTest test(legacy, groups);
                    for (ui32 i = 0; i < updates; ++i) {
                        test.Update(100 + i);
                    }
                    test.Advance(TDuration::Seconds(12));
                    test.CheckCPU(100 + updates - 1);
                    const bool versioned = !legacy && test.LastTabletPacket().Cookie != 0;
                    const ui64 expected = versioned || updates == 1 ? 1 : 2;
                    UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), expected);
                    for (const auto& packet : test.Packets) {
                        for (const auto& metric : packet.Record.GetTabletMetrics()) {
                            if (metric.GetTabletID() == test.TabletId) {
                                UNIT_ASSERT_VALUES_EQUAL(metric.GetResourceUsage().GetCPU(), 100 + updates - 1);
                                UNIT_ASSERT_VALUES_EQUAL(metric.GetResourceUsage().GroupReadThroughputSize(), groups);
                                UNIT_ASSERT_VALUES_EQUAL(metric.GetResourceUsage().GroupWriteThroughputSize(), groups);
                            }
                        }
                    }
                    Cerr << "LOCAL_METRICS_PROBE legacy=" << legacy << " groups=" << groups
                         << " updates=" << updates << " versioned=" << versioned
                         << " records=" << test.TabletRecords() << " tablet_packets=" << test.TabletPackets()
                         << " all_packets=" << test.Packets.size() << " body_bytes=" << test.PacketBytes() << Endl;
                }
            }
        }
    }

    NKikimrTabletBase::TMetrics MakeLocalIopsValues(ui32 groups, ui32 mode, ui64 value = 100) {
        NKikimrTabletBase::TMetrics values;
        if (mode != 1) {
            values.SetCPU(value);
            values.SetMemory(value * 10);
            values.SetNetwork(value * 20);
            values.SetStorage(value * 30);
        }
        for (ui32 i = 0; i < groups; ++i) {
            if (mode != 1) {
                auto* read = values.AddGroupReadThroughput();
                read->SetGroupID(i + 1);
                read->SetChannel(i % 3);
                read->SetThroughput(value);
                auto* write = values.AddGroupWriteThroughput();
                write->CopyFrom(*read);
            }
            if (mode != 0) {
                auto* read = values.AddGroupReadIops();
                read->SetGroupID(i + 1);
                read->SetChannel(i % 3);
                read->SetIops(value);
                auto* write = values.AddGroupWriteIops();
                write->CopyFrom(*read);
            }
        }
        return values;
    }

    void CheckGroupIopsValues(const NKikimrTabletBase::TMetrics& values, ui32 groups, ui64 value = 100) {
        const auto expected = MakeLocalIopsValues(groups, 1, value);
        UNIT_ASSERT_VALUES_EQUAL(values.GroupReadIopsSize(), groups);
        UNIT_ASSERT_VALUES_EQUAL(values.GroupWriteIopsSize(), groups);
        for (ui32 i = 0; i < groups; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(values.GetGroupReadIops(i).SerializeAsString(), expected.GetGroupReadIops(i).SerializeAsString());
            UNIT_ASSERT_VALUES_EQUAL(values.GetGroupWriteIops(i).SerializeAsString(), expected.GetGroupWriteIops(i).SerializeAsString());
        }
    }

    NKikimrHive::TTabletInfo GetLocalMetricsTabletInfo(TLocalMetricsSnapshotTest& test) {
        auto request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
        request->Record.SetTabletID(test.TabletId);
        request->Record.SetReturnMetrics(true);
        test.Runtime.SendToPipe(test.HiveTablet, test.Sender, request.Release());
        TAutoPtr<IEventHandle> handle;
        auto* response = test.Runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
        return response->Record.GetTablets(0);
    }

    void RunLocalMetricsIopsTrafficProbe(ui32 selectedGroups) {
        // Check IOPS forwarding with versioned and legacy acknowledgements.
        for (bool legacy : {false, true}) {
            for (ui32 groups : {selectedGroups}) {
                for (ui32 mode : {0, 1, 2}) {
                    if (groups == 0 && mode != 0) {
                        continue;
                    }
                    for (ui32 updates : {1, 8}) {
                        TLocalMetricsSnapshotTest test(legacy, groups);
                        for (ui32 i = 0; i < updates; ++i) {
                            test.Update(MakeLocalIopsValues(groups, mode, 100 + i));
                        }
                        test.Advance(TDuration::Seconds(12));
                        const ui64 expected = legacy && updates > 1 ? 2 : 1;
                        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), expected);
                        test.CheckCPU(mode == 1 ? 0 : 100 + updates - 1);
                        ui64 iopsRecords = 0;
                        ui64 normalizedBytes = 0;
                        for (const auto& packet : test.Packets) {
                            auto normalized = packet.Record;
                            for (auto& metric : *normalized.MutableTabletMetrics()) {
                                UNIT_ASSERT(metric.HasResourceUsage());
                                const auto& values = metric.GetResourceUsage();
                                UNIT_ASSERT_VALUES_EQUAL(values.GroupReadThroughputSize(), mode == 1 ? 0 : groups);
                                UNIT_ASSERT_VALUES_EQUAL(values.GroupWriteThroughputSize(), mode == 1 ? 0 : groups);
                                CheckGroupIopsValues(values, mode == 0 ? 0 : groups, 100 + updates - 1);
                                iopsRecords += values.GroupReadIopsSize() + values.GroupWriteIopsSize();
                                if (mode != 1) {
                                    UNIT_ASSERT_VALUES_EQUAL(values.GetMemory(), (100 + updates - 1) * 10);
                                    UNIT_ASSERT_VALUES_EQUAL(values.GetNetwork(), (100 + updates - 1) * 20);
                                    UNIT_ASSERT_VALUES_EQUAL(values.GetStorage(), (100 + updates - 1) * 30);
                                }
                                metric.MutableResourceUsage()->ClearGroupReadIops();
                                metric.MutableResourceUsage()->ClearGroupWriteIops();
                            }
                            normalizedBytes += normalized.ByteSizeLong();
                        }
                        const auto exportDir = GetEnv("HIVE_IOPS_PACKET_DIR");
                        if (!exportDir.empty() && !legacy && updates == 1) {
                            TOFStream file(exportDir + "/g" + ToString(groups) + "-m" + ToString(mode) + ".pb");
                            file << test.LastTabletPacket().Record.SerializeAsString();
                        }
                        Cerr << "LOCAL_IOPS_PROBE legacy=" << legacy << " groups=" << groups
                             << " mode=" << mode << " updates=" << updates
                             << " records=" << test.TabletRecords() << " packets=" << test.Packets.size()
                             << " body_bytes=" << test.PacketBytes() << " normalized_bytes=" << normalizedBytes
                             << " iops_records=" << iopsRecords << Endl;
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(TestLocalMetricsIopsTrafficGroup0) {
        RunLocalMetricsIopsTrafficProbe(0);
    }

    Y_UNIT_TEST(TestLocalMetricsIopsTrafficGroup32) {
        RunLocalMetricsIopsTrafficProbe(32);
    }

    Y_UNIT_TEST(TestLocalMetricsIopsTrafficGroup128) {
        RunLocalMetricsIopsTrafficProbe(128);
    }

    Y_UNIT_TEST(TestLocalMetricsForwardsIopsKeepsUsefulMetrics) {
        for (bool legacy : {false, true}) {
            TLocalMetricsSnapshotTest test(legacy, 32);
            const auto initial = GetLocalMetricsTabletInfo(test).GetMetrics();
            test.Update(MakeLocalIopsValues(32, 2));
            test.Advance(TDuration::Seconds(12));
            UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 1);
            const auto& values = test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage();
            CheckGroupIopsValues(values, 32);
            const auto info = GetLocalMetricsTabletInfo(test);
            const auto& effective = info.GetMetrics();
            UNIT_ASSERT_VALUES_EQUAL(effective.GetCPU(), 100);
            UNIT_ASSERT_VALUES_EQUAL(effective.GetMemory(), std::max<ui64>(initial.GetMemory(), 1000));
            UNIT_ASSERT_VALUES_EQUAL(effective.GetNetwork(), std::max<ui64>(initial.GetNetwork(), 2000));
            UNIT_ASSERT_VALUES_EQUAL(effective.GetStorage(), 3000);
            UNIT_ASSERT_VALUES_EQUAL(effective.GroupReadThroughputSize(), 32);
            UNIT_ASSERT_VALUES_EQUAL(effective.GroupWriteThroughputSize(), 32);
        }
    }

    Y_UNIT_TEST(TestLocalMetricsIopsOnlyKeepsTabletHeartbeat) {
        for (bool legacy : {false, true}) {
            TLocalMetricsSnapshotTest test(legacy, 32, false);
            const auto before = test.LiveHive->GetTablet(test.TabletId).Statistics.GetLastAliveTimestamp();
            NanoSleep(2'000'000);
            test.Update(MakeLocalIopsValues(32, 1));
            test.Advance(TDuration::Seconds(12));
            UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 1);
            const auto& metric = test.LastTabletPacket().Record.GetTabletMetrics(0);
            UNIT_ASSERT(metric.HasResourceUsage());
            UNIT_ASSERT_VALUES_EQUAL(metric.GetResourceUsage().SerializeAsString(), MakeLocalIopsValues(32, 1).SerializeAsString());
            const auto after = test.LiveHive->GetTablet(test.TabletId).Statistics.GetLastAliveTimestamp();
            UNIT_ASSERT_C(after > before, "IOPS-only record must still update tablet LastAlive");
            UNIT_ASSERT(test.Packets.size() > test.TabletPackets());
        }
    }

    Y_UNIT_TEST(TestLocalMetricsIopsDuringAckKeepsPendingHeartbeat) {
        for (bool legacy : {false, true}) {
            TLocalMetricsSnapshotTest test(legacy, 32);
            test.Update(MakeLocalIopsValues(32, 2));
            test.WaitRecords(1);
            test.Update(MakeLocalIopsValues(32, 1, 200));
            test.AckOne();
            test.Advance(TDuration::Seconds(12));
            UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 2);
            test.CheckCPU(100);
            CheckGroupIopsValues(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage(), 32, 200);
            test.Update(MakeLocalIopsValues(32, 1, 0)); // Explicit obsolete-group zeros.
            test.Advance(TDuration::Seconds(12));
            UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 3);
            const auto& metric = test.LastTabletPacket().Record.GetTabletMetrics(0);
            UNIT_ASSERT(metric.HasResourceUsage());
            UNIT_ASSERT_VALUES_EQUAL(metric.GetResourceUsage().SerializeAsString(), MakeLocalIopsValues(32, 1, 0).SerializeAsString());
        }
    }

    Y_UNIT_TEST(TestLocalMetricsIopsPendingSurvivesEmptyUpdate) {
        for (bool legacy : {false, true}) {
            for (bool duringAck : {false, true}) {
                TLocalMetricsSnapshotTest test(legacy, 32);
                test.Update(MakeLocalIopsValues(32, 1));
                if (duringAck) {
                    test.WaitRecords(1);
                }
                test.Update(NKikimrTabletBase::TMetrics{});
                if (duringAck) {
                    test.AckOne();
                }
                test.Advance(TDuration::Seconds(12));
                UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), duringAck || legacy ? 2 : 1);
                for (const auto& packet : test.Packets) {
                    for (const auto& metric : packet.Record.GetTabletMetrics()) {
                        UNIT_ASSERT(metric.HasResourceUsage());
                        UNIT_ASSERT_VALUES_EQUAL(metric.GetResourceUsage().SerializeAsString(), MakeLocalIopsValues(32, 1).SerializeAsString());
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotUpdatesDuringAck) {
        TLocalMetricsSnapshotTest test;
        test.Update(100);
        test.WaitRecords(1);
        test.Update(200);
        test.Update(300);
        test.AckOne();
        test.Update(400);
        test.Update(500); // Coalesce again before the second snapshot is sent.
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(500);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 2);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 500);
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotIgnoresDuplicateAck) {
        TLocalMetricsSnapshotTest test;
        test.Update(100);
        test.WaitRecords(1);
        auto record = test.Acks.front()->Get()->Record;
        const auto recipient = test.Acks.front()->GetRecipientRewrite();
        const auto sender = test.Acks.front()->Sender;
        const auto cookie = test.Acks.front()->Cookie;
        UNIT_ASSERT(cookie != 0);
        test.AckOne();
        test.Update(200);
        test.InjectAck(record, recipient, sender, cookie); // No snapshot is in flight yet.
        test.WaitRecords(2);
        test.InjectAck(record, recipient, sender, cookie); // A newer snapshot is now in flight.
        test.InjectAck(record, recipient, sender, 0); // Reject a stale legacy ACK after capability detection.
        test.AckOne();
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 2);
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotRetriesEmptyAck) {
        TLocalMetricsSnapshotTest test;
        test.Update(100);
        test.WaitRecords(1);
        auto ack = std::move(test.Acks.front());
        test.Acks.pop_front();
        auto record = ack->Get()->Record;
        record.ClearTabletId();
        record.ClearFollowerId();
        test.InjectAck(record, ack->GetRecipientRewrite(), ack->Sender, ack->Cookie);
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(100);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 2);
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotRetriesHiveOverloadAck) {
        TLocalMetricsSnapshotTest test;
        test.Update(100);
        test.WaitRecords(1);
        test.AckOne(); // Learn that Hive echoes cookies before hitting the limit.

        test.LiveHive->SetMetricsOverloaded(true);
        test.Update(200);
        test.WaitRecords(2);
        UNIT_ASSERT_VALUES_EQUAL(test.Acks.front()->Get()->Record.TabletIdSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(test.Acks.front()->Cookie, test.LastTabletPacket().Cookie);
        UNIT_ASSERT(test.Acks.front()->Cookie != 0);
        test.CheckCPU(100); // The actual Hive handler rejected this batch.
        test.AckOne();

        test.LiveHive->SetMetricsOverloaded(false);
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 3);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 200);
    }

    Y_UNIT_TEST(TestLocalLegacyMetricsAckAfterReconnectAndRebootKeepsRetry) {
        TLocalMetricsSnapshotTest test(true);
        test.Update(100);
        test.WaitRecords(1);
        auto old = std::move(test.Acks.front());
        test.Acks.pop_front();

        test.Runtime.Send(new IEventHandle(test.Registrar, test.Sender,
            new TEvLocal::TEvReconnect(test.HiveTablet, Max<ui32>())));
        RebootTablet(test.Runtime, test.TabletId, test.Sender);
        MakeSureTabletIsUp(test.Runtime, test.TabletId, 0);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));

        test.LiveHive->SetMetricsOverloaded(true);
        test.Update(200);
        test.WaitRecords(2);
        auto rejected = std::move(test.Acks.front());
        test.Acks.pop_front();
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.TabletIdSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(old->Sender, rejected->Sender);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 200);

        // Both ACKs come from the same Hive, as they do with a legacy peer.
        // The old nonempty ACK must not clear the new incarnation's metrics.
        test.InjectAck(old->Get()->Record, old->GetRecipientRewrite(), old->Sender, 0);
        test.InjectAck(rejected->Get()->Record, rejected->GetRecipientRewrite(), rejected->Sender, 0);
        test.LiveHive->SetMetricsOverloaded(false);
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 3);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 200);
    }

    Y_UNIT_TEST(TestLocalLegacyMetricsAckWhileOfflinePreservesRemainingAck) {
        TLocalMetricsSnapshotTest test(true);
        test.Update(100);
        test.Update(101); // Legacy counter is 2 before the first batch.
        test.WaitRecords(1);
        auto first = std::move(test.Acks.front());
        test.Acks.pop_front();

        test.Runtime.Send(new IEventHandle(test.Registrar, test.Sender,
            new TEvLocal::TEvReconnect(test.HiveTablet, Max<ui32>())));
        test.WaitRecords(2);
        auto second = std::move(test.Acks.front());
        test.Acks.pop_front();
        UNIT_ASSERT_VALUES_EQUAL(first->Sender, second->Sender);

        TBlockEvents<TEvLocal::TEvBootTablet> boot(test.Runtime);
        ForwardToTablet(test.Runtime, test.TabletId, test.Sender, new TEvents::TEvPoisonPill());
        test.Runtime.WaitFor("replacement boot is blocked", [&] { return !boot.empty(); });
        // Local has removed the old tablet, but another old batch is unacknowledged.
        test.InjectAck(first->Get()->Record, first->GetRecipientRewrite(), first->Sender, 0);
        boot.Stop().Unblock();
        MakeSureTabletIsUp(test.Runtime, test.TabletId, 0);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));

        test.LiveHive->SetMetricsOverloaded(true);
        test.Update(200);
        test.WaitRecords(3);
        auto rejected = std::move(test.Acks.front());
        test.Acks.pop_front();
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->Record.TabletIdSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(second->Sender, rejected->Sender);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 200);

        test.InjectAck(second->Get()->Record, second->GetRecipientRewrite(), second->Sender, 0);
        test.InjectAck(rejected->Get()->Record, rejected->GetRecipientRewrite(), rejected->Sender, 0);
        test.LiveHive->SetMetricsOverloaded(false);
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 4);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 200);
    }

    Y_UNIT_TEST(TestLocalMetricsUseCpuMaximumFromSameBatch) {
        TLocalMetricsSnapshotTest test;
        const auto checkAccounting = [&](ui64 maximum, ui64 cpu) {
            const auto& node = test.LiveHive->Node(test.Runtime.GetNodeId(0));
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(node.GetResourceMaximumValues()), maximum);
            UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(node.ResourceValues), cpu);
            UNIT_ASSERT_VALUES_EQUAL(test.LiveHive->GetTablet(test.TabletId).GetResourceValues().CPU, cpu);
            test.CheckCPU(cpu);
        };

        test.ReportedCpuMaximum = 100;
        test.Update(50);
        test.WaitRecords(1);
        checkAccounting(100, 50);
        test.AckOne();

        test.ReportedCpuMaximum = 200;
        test.Update(120);
        test.Update(150); // Must be accepted in the first batch, despite the old limit.
        test.WaitRecords(2);
        checkAccounting(200, 150);
        UNIT_ASSERT(test.Acks.front()->Cookie != 0);
        test.AckOne();
        test.Advance(TDuration::Seconds(12));
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 2); // No retry masks the result.

        test.ReportedCpuMaximum = 100;
        test.Update(180); // Below the old limit, but above the newly advertised one.
        test.WaitRecords(3);
        checkAccounting(100, 150); // Reject the sample and retain the previous window maximum.
        test.AckOne();
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotReconnectRetainsUpdates) {
        TLocalMetricsSnapshotTest test;
        test.Update(100);
        test.WaitRecords(1);
        auto old = std::move(test.Acks.front());
        test.Acks.pop_front();
        test.Runtime.Send(new IEventHandle(test.Registrar, test.Sender,
            new TEvLocal::TEvReconnect(test.HiveTablet, Max<ui32>())));
        test.WaitRecords(2);
        test.Update(200);
        test.InjectAck(old->Get()->Record, old->GetRecipientRewrite(), old->Sender, old->Cookie);
        test.AckOne();
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 3);
        UNIT_ASSERT_VALUES_EQUAL(test.LastTabletPacket().Record.GetTabletMetrics(0).GetResourceUsage().GetCPU(), 200);
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotRebootRetainsNewUpdate) {
        TLocalMetricsSnapshotTest test;
        test.Update(100);
        test.WaitRecords(1);
        RebootTablet(test.Runtime, test.TabletId, test.Sender);
        MakeSureTabletIsUp(test.Runtime, test.TabletId, 0);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        test.Update(200);
        test.AckOne();
        test.Advance(TDuration::Seconds(12));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 2);
    }

    Y_UNIT_TEST(TestLocalNodeCpuUsageDenominator) {
        TLocalMetricsSnapshotTest test(false, 0, false);
        auto reported = [&](ui32 numberOfCpus, ui32 coresTotal) {
            test.AdjustSystemState = [=](NKikimrWhiteboard::TSystemStateInfo& info) {
                info.SetNumberOfCpus(numberOfCpus);
                info.ClearPoolStats();
                if (coresTotal != 0) {
                    info.SetCoresTotal(coresTotal);
                    info.SetCoresUsed(12);
                } else {
                    info.ClearCoresTotal();
                    info.ClearCoresUsed();
                    auto* pool = info.AddPoolStats();
                    pool->SetUsage(0.5);
                    pool->SetLimit(24);
                }
            };
            test.Advance(TDuration::Seconds(3));
            test.Packets.clear();
            test.Advance(TDuration::Seconds(15));
            UNIT_ASSERT(!test.Packets.empty());
            return test.Packets.back().Record.GetTotalNodeCpuUsage();
        };
        // no visible cgroup quota: the machine has far more CPUs than the actor system is configured to use
        UNIT_ASSERT_DOUBLES_EQUAL(reported(384, 24), 0.5, 1e-9);
        // more threads than CPUs
        UNIT_ASSERT_DOUBLES_EQUAL(reported(16, 24), 0.75, 1e-9);
        // no aggregated cores in the whiteboard
        UNIT_ASSERT_DOUBLES_EQUAL(reported(48, 0), 0.25, 1e-9);
    }

    Y_UNIT_TEST(TestLocalMetricsSnapshotKeepsNodeHeartbeat) {
        TLocalMetricsSnapshotTest test(false, 0, false);
        test.Update(100);
        test.Update(200);
        test.Advance(TDuration::Seconds(15));
        test.CheckCPU(200);
        UNIT_ASSERT_VALUES_EQUAL(test.TabletRecords(), 1);
        UNIT_ASSERT(test.Packets.size() > test.TabletPackets());
        for (const auto& packet : test.Packets) {
            UNIT_ASSERT(packet.Record.HasTotalNodeUsage());
            UNIT_ASSERT(packet.Record.HasTotalNodeCpuUsage());
            UNIT_ASSERT(packet.Record.HasResourceMaximum());
        }
    }

    struct TLocalProtocolTest {
        TTestBasicRuntime Runtime{1, false};
        const ui64 HiveTablet = MakeDefaultHiveID();
        NHive::TTestHive* LiveHive = nullptr;
        TVector<NKikimrLocal::TEvPing> Pings;
        ui32 Registrations = 0;
        ui32 Syncs = 0;
        ui32 Statuses = 0;
        TTestActorRuntime::TEventObserverHolder RegistrationObserver;
        TTestActorRuntime::TEventObserverHolder PingObserver;
        TTestActorRuntime::TEventObserverHolder SyncObserver;
        TTestActorRuntime::TEventObserverHolder StatusObserver;
        TTestActorRuntime::TEventObserverHolder SystemUsageObserver;

        explicit TLocalProtocolTest(bool legacyHive = false, bool legacyLocal = false)
            : RegistrationObserver(Runtime.AddObserver<TEvLocal::TEvRegisterNode>([this, legacyLocal](auto& ev) {
                UNIT_ASSERT(ev->Get()->Record.HasCapabilities());
                if (legacyLocal) {
                    ev->Get()->Record.ClearCapabilities();
                }
                ++Registrations;
            }))
            , PingObserver(Runtime.AddObserver<TEvLocal::TEvPing>([this, legacyHive](auto& ev) {
                Pings.push_back(ev->Get()->Record);
                if (legacyHive) {
                    ev->Get()->Record.ClearHiveSettings();
                    ev->Get()->Record.ClearCapabilities();
                }
            }))
            , SyncObserver(Runtime.AddObserver<TEvLocal::TEvSyncTablets>([this](auto&) { ++Syncs; }))
            , StatusObserver(Runtime.AddObserver<TEvLocal::TEvStatus>([this](auto& ev) {
                if (ev->Get()->Record.GetStatus() == TEvLocal::TEvStatus::StatusOk) {
                    ++Statuses;
                }
            }))
            , SystemUsageObserver(Runtime.AddObserver<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse>([](auto& ev) {
                ev.Reset();
            }))
        {
            Setup(Runtime, true, 1);
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive),
                [this](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                    LiveHive = new NHive::TTestHive(info, tablet);
                    return LiveHive;
                });
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            WaitStatus(0);
        }

        void WaitStatus(ui32 previousStatuses) {
            Runtime.WaitFor("Local protocol status", [&] {
                return Statuses > previousStatuses && LiveHive->Node(Runtime.GetNodeId(0)).IsAlive();
            }, TDuration::Seconds(30));
        }

        void Ping() {
            const ui32 previousStatuses = Statuses;
            Runtime.RunCall([&] {
                LiveHive->Node(Runtime.GetNodeId(0)).Ping();
                LiveHive->ProcessNodePingQueue();
                return 0;
            });
            WaitStatus(previousStatuses);
        }

        void SendSettings() {
            const ui32 previousStatuses = Statuses;
            Runtime.RunCall([&] {
                LiveHive->UpdateLocalSettings();
                return 0;
            });
            WaitStatus(previousStatuses);
        }

        void Reconnect() {
            const ui32 previousStatuses = Statuses;
            const auto registrar = Runtime.GetLocalServiceId(MakeLocalRegistrarID(Runtime.GetNodeId(0), HiveTablet));
            Runtime.Send(new IEventHandle(registrar, LiveHive->SelfId(),
                new TEvLocal::TEvReconnect(HiveTablet, Pings.back().GetHiveGeneration())));
            WaitStatus(previousStatuses);
        }
    };

    Y_UNIT_TEST(TestLocalProtocolSettingsAndCapabilities) {
        TLocalProtocolTest test;
        UNIT_ASSERT(test.Pings.back().HasHiveSettings());
        UNIT_ASSERT(test.Pings.back().HasCapabilities());
        UNIT_ASSERT_VALUES_EQUAL(test.Registrations, 1);
        UNIT_ASSERT_VALUES_EQUAL(test.Syncs, 1);

        test.Ping();
        UNIT_ASSERT(!test.Pings.back().HasHiveSettings());
        UNIT_ASSERT(!test.Pings.back().HasCapabilities());

        test.SendSettings();
        UNIT_ASSERT(test.Pings.back().HasHiveSettings());
        UNIT_ASSERT(!test.Pings.back().HasCapabilities());
        UNIT_ASSERT_VALUES_EQUAL(test.Syncs, 1);
        UNIT_ASSERT_VALUES_EQUAL(test.Registrations, 1);

        test.Ping();
        UNIT_ASSERT(!test.Pings.back().HasHiveSettings());
        UNIT_ASSERT(!test.Pings.back().HasCapabilities());

        test.Reconnect();
        UNIT_ASSERT(test.Pings.back().HasHiveSettings());
        UNIT_ASSERT(test.Pings.back().HasCapabilities());
        UNIT_ASSERT_VALUES_EQUAL(test.Registrations, 2);
        UNIT_ASSERT_VALUES_EQUAL(test.Syncs, 2);
    }

    Y_UNIT_TEST(TestLocalProtocolLegacyHive) {
        TLocalProtocolTest test(true);
        test.Ping();
        test.Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(test.Registrations, 2);
        UNIT_ASSERT_VALUES_EQUAL(test.Syncs, 2);
    }

    Y_UNIT_TEST(TestLocalProtocolLegacyLocal) {
        TLocalProtocolTest test(false, true);
        test.SendSettings();
        test.Reconnect();
        UNIT_ASSERT_VALUES_EQUAL(test.Registrations, 2);
        UNIT_ASSERT_VALUES_EQUAL(test.Syncs, 2);
    }

    Y_UNIT_TEST(TestLocalProtocolQueuedSettings) {
        TLocalProtocolTest test;
        const size_t previousPings = test.Pings.size();
        const ui32 previousStatuses = test.Statuses;
        test.Runtime.RunCall([&] {
            test.LiveHive->UpdateConfig([](auto& config) { config.SetMaxPingsInFlight(0); });
            auto& node = test.LiveHive->Node(test.Runtime.GetNodeId(0));
            node.BecomeConnecting();
            node.Ping();
            test.LiveHive->UpdateLocalSettings();
            return 0;
        });
        UNIT_ASSERT_VALUES_EQUAL(test.Pings.size(), previousPings);
        test.Runtime.RunCall([&] {
            test.LiveHive->UpdateConfig([](auto& config) { config.SetMaxPingsInFlight(1); });
            test.LiveHive->ProcessNodePingQueue();
            return 0;
        });
        test.WaitStatus(previousStatuses + 1);
        UNIT_ASSERT_VALUES_EQUAL(test.Pings.size(), previousPings + 2);
        UNIT_ASSERT(!test.Pings[previousPings].HasHiveSettings());
        UNIT_ASSERT(!test.Pings[previousPings].HasCapabilities());
        UNIT_ASSERT(test.Pings.back().HasHiveSettings());
        UNIT_ASSERT(!test.Pings.back().HasCapabilities());
        UNIT_ASSERT_VALUES_EQUAL(test.Syncs, 1);
    }

    Y_UNIT_TEST(TestCreateTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestBlockCreateTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        THolder<TEvHive::TEvDeleteOwnerTablets> deleteOwner = MakeHolder<TEvHive::TEvDeleteOwnerTablets>(testerTablet, 1);
        TActorId senderB = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(hiveTablet, senderB, deleteOwner.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto deleteTabletsReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteOwnerTabletsReply>(handle);
        UNIT_ASSERT(deleteTabletsReply);
        runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvCreateTablet(testerTablet, 1, tabletType, BINDED_CHANNELS), 0, GetPipeConfigWithRetries());
        auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT(createTabletReply);
        UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), NKikimrProto::BLOCKED,
            createTabletReply->Record.GetStatus() << " != " << NKikimrProto::BLOCKED);
    }

    Y_UNIT_TEST(TestCreate100Tablets) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<TTabletId> tablets;
        TActorId senderB = runtime.AllocateEdgeActor(0);
        for (int i = 0; i < 100; ++i) {
            runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvCreateTablet(testerTablet, i, tabletType, BINDED_CHANNELS), 0, GetPipeConfigWithRetries());
        }
        for (int i = 0; i < 100; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            tablets.emplace_back(tabletId);
        }
        for (TTabletId tabletId : tablets) {
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
    }

    void TestDrain(TTestBasicRuntime& runtime) {
        const int numNodes = runtime.GetNodeCount();
        const int NUM_TABLETS = 100;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, numNodes);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::unordered_set<TTabletId> tablets;
        TActorId senderA = runtime.AllocateEdgeActor(0);
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            auto* followerGroup = ev->Record.AddFollowerGroups();
            followerGroup->SetFollowerCount(1);
            runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());
        }
        for (int i = 0; i < NUM_TABLETS; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            tablets.emplace(tabletId);
        }
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceFollower = true;
        for (TTabletId tabletId : tablets) {
            MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        }

        ui32 nodeId = runtime.GetNodeId(0);
        int drainMovements = 0;
        {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvDrainNode(nodeId));
            TAutoPtr<IEventHandle> handle;
            auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
            drainMovements = drainResponse->Record.GetMovements();
            UNIT_ASSERT(drainMovements > 0);
        }

        std::unordered_map<NKikimrWhiteboard::TTabletStateInfo::ETabletState, int> tabletStates;
        {
            TAutoPtr<IEventHandle> handle;
            TActorId whiteboard = NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId);
            runtime.Send(new IEventHandle(whiteboard, senderA, new NNodeWhiteboard::TEvWhiteboard::TEvTabletStateRequest()));
            NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse* wbResponse = runtime.GrabEdgeEventRethrow<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse>(handle);
            for (const NKikimrWhiteboard::TTabletStateInfo& tabletInfo : wbResponse->Record.GetTabletStateInfo()) {
                if (tablets.count(tabletInfo.GetTabletId()) == 0) {
                    continue;
                }
                tabletStates[tabletInfo.GetState()]++;
                if (tabletInfo.GetState() != NKikimrWhiteboard::TTabletStateInfo::Dead) {
                    Ctest << "Tablet " << tabletInfo.GetTabletId() << "." << tabletInfo.GetFollowerId()
                        << " is not dead yet (" << NKikimrWhiteboard::TTabletStateInfo::ETabletState_Name(tabletInfo.GetState()) << ")" << Endl;
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(tabletStates.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tabletStates[NKikimrWhiteboard::TTabletStateInfo::Dead], drainMovements);
    }

    Y_UNIT_TEST(TestDrain) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        TestDrain(runtime);
    }

    Y_UNIT_TEST(TestDrainWithMaxTabletsScheduled) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxTabletsScheduled(1);
        });
        TestDrain(runtime);
    }

    Y_UNIT_TEST(TestDownAfterDrain) {
        // 1. Drain node
        // 2. Create some more tablets
        // 3. Ensure none of them started on the node
        // 4. Restart the node
        // 5. Create more tablets
        // 6. Ensure that now there are tablets on the node

        const int NUM_NODES = 3;
        const int NUM_TABLETS = 10;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::unordered_set<TTabletId> tablets;
        TActorId senderA = runtime.AllocateEdgeActor(0);
        auto createTablets = [&] {
            for (int i = 0; i < NUM_TABLETS; ++i) {
                THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + tablets.size() + i, tabletType, BINDED_CHANNELS));
                runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());
            }
            for (int i = 0; i < NUM_TABLETS; ++i) {
                TAutoPtr<IEventHandle> handle;
                auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
                ui64 tabletId = createTabletReply->Record.GetTabletID();
                tablets.insert(tabletId);
            }
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
            for (TTabletId tabletId : tablets) {
                Ctest << "wait for tablet " << tabletId << Endl;
                MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
            }
        };

        createTablets();

        ui32 nodeId = runtime.GetNodeId(0);
        {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvDrainNode(nodeId));
            TAutoPtr<IEventHandle> handle;
            auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
        }

        auto isNodeEmpty = [&](ui32 nodeId) -> bool {
            bool empty = true;
            TAutoPtr<IEventHandle> handle;
            TActorId whiteboard = NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId);
            runtime.Send(new IEventHandle(whiteboard, senderA, new NNodeWhiteboard::TEvWhiteboard::TEvTabletStateRequest()));
            NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse* wbResponse = runtime.GrabEdgeEventRethrow<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse>(handle);
            for (const NKikimrWhiteboard::TTabletStateInfo& tabletInfo : wbResponse->Record.GetTabletStateInfo()) {
                if (tablets.contains(tabletInfo.GetTabletId()) && tabletInfo.GetState() != NKikimrWhiteboard::TTabletStateInfo::Dead) {
                    Ctest << "Tablet " << tabletInfo.GetTabletId() << "." << tabletInfo.GetFollowerId()
                        << " is not dead yet (" << NKikimrWhiteboard::TTabletStateInfo::ETabletState_Name(tabletInfo.GetState()) << ")" << Endl;
                    empty = false;
                }
            }
            return empty;
        };

        createTablets();

        UNIT_ASSERT(isNodeEmpty(nodeId));

        SendKillLocal(runtime, 0);
        CreateLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }

        createTablets();

        UNIT_ASSERT(!isNodeEmpty(nodeId));
    }

    Y_UNIT_TEST(DrainWithHiveRestart) {
        // 1. Drain a node
        // 2. Kill it & wait for hive to delete it
        // 3. Start the node again
        // 4. Restart hive
        // 5. Ensure node is not down (by creating tablets)
        const int NUM_NODES = 3;
        const int NUM_TABLETS = 10;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetNodeDeletePeriod(1);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::unordered_set<TTabletId> tablets;
        TActorId senderA = runtime.AllocateEdgeActor(0);
        auto createTablets = [&] {
            for (int i = 0; i < NUM_TABLETS; ++i) {
                THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + tablets.size(), tabletType, BINDED_CHANNELS));
                runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());
                TAutoPtr<IEventHandle> handle;
                auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
                ui64 tabletId = createTabletReply->Record.GetTabletID();
                tablets.insert(tabletId);
            }
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
            for (TTabletId tabletId : tablets) {
                MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
            }
        };

        createTablets();

        ui32 nodeIdx = 0;
        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        {
            Ctest << "1. Drain a node\n";

            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvDrainNode(nodeId));

            Ctest << "2. Kill it & wait for hive to delete it\n";

            SendKillLocal(runtime, nodeIdx);
            {
                TDispatchOptions options;
                runtime.AdvanceCurrentTime(TDuration::Seconds(2));
                options.FinalEvents.emplace_back(NHive::TEvPrivate::EvDeleteNode);
                runtime.DispatchEvents(options);
            }
        }

        auto isNodeEmpty = [&](ui32 nodeId) -> bool {
            bool empty = true;
            TAutoPtr<IEventHandle> handle;
            TActorId whiteboard = NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId);
            runtime.Send(new IEventHandle(whiteboard, senderA, new NNodeWhiteboard::TEvWhiteboard::TEvTabletStateRequest()));
            NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse* wbResponse = runtime.GrabEdgeEventRethrow<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse>(handle);
            for (const NKikimrWhiteboard::TTabletStateInfo& tabletInfo : wbResponse->Record.GetTabletStateInfo()) {
                if (tablets.contains(tabletInfo.GetTabletId()) && tabletInfo.GetState() != NKikimrWhiteboard::TTabletStateInfo::Dead) {
                    Ctest << "Tablet " << tabletInfo.GetTabletId() << "." << tabletInfo.GetFollowerId()
                        << " is not dead yet (" << NKikimrWhiteboard::TTabletStateInfo::ETabletState_Name(tabletInfo.GetState()) << ")" << Endl;
                    empty = false;
                }
            }
            return empty;
        };

        Ctest << "3. Start the node again\n";
        CreateLocal(runtime, nodeIdx);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus);
            runtime.DispatchEvents(options);
        }

        Ctest << "4. Restart hive\n";

        runtime.Register(CreateTabletKiller(hiveTablet));
        {
            TDispatchOptions options;
            std::unordered_set<ui32> nodesConnected;
            auto observer = runtime.AddObserver<TEvLocal::TEvStatus>([&](auto&& ev) { nodesConnected.insert(ev->Sender.NodeId()); });
            auto waitFor = [&](const auto& condition, const TString& description) {
                while (!condition()) {
                    Ctest << "waiting for " << description << Endl;
                    TDispatchOptions options;
                    options.CustomFinalCondition = [&]() {
                        return condition();
                    };
                    runtime.DispatchEvents(options);
                }
            };
            waitFor([&](){return nodesConnected.size() == NUM_NODES; }, "nodes to connect");
        }

        Ctest << "5. Ensure node is not down (by creating tablets)\n";

        createTablets();

        UNIT_ASSERT(!isNodeEmpty(nodeId));
    }

    Y_UNIT_TEST(TestDrainAndReconnect) {
        const int NUM_TABLETS = 5;
        TTestBasicRuntime runtime(2, false);
        TBlockEvents<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse> blockSystemState(runtime);
        Setup(runtime, true, 2);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::unordered_set<TTabletId> tablets;
        TActorId senderA = runtime.AllocateEdgeActor(0);
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + tablets.size(), tabletType, BINDED_CHANNELS));
            runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            tablets.insert(tabletId);
        }
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        for (TTabletId tabletId : tablets) {
            MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        }

        ui32 nodeIdx = 0;
        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        TBlockEvents<TEvTablet::TEvCommit> blockCommit(runtime);

        runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvDrainNode(nodeId));

        runtime.DispatchEvents({}, TDuration::MilliSeconds(500));

        // This causes local to send TEvStatus
        for (auto& ev : blockSystemState) {
            auto& record = ev->Get()->Record;
            if (record.SystemStateInfoSize() == 0) {
                record.AddSystemStateInfo();
            }
            record.MutableSystemStateInfo(0)->SetMemoryLimit(20'000'000'000ull);
        }
        blockSystemState.Stop().Unblock();

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus);
            runtime.DispatchEvents(options);
        }

        blockCommit.Stop().Unblock();

        TAutoPtr<IEventHandle> handle;
        auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
        UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
    }

    Y_UNIT_TEST(TestIdempotentDrain) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 2);
        const int numNodes = runtime.GetNodeCount();
        const int NUM_TABLETS = 25;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, numNodes);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::unordered_set<TTabletId> tablets;
        TActorId senderA = runtime.AllocateEdgeActor(0);
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());
        }
        for (int i = 0; i < NUM_TABLETS; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            tablets.emplace(tabletId);
        }
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        for (TTabletId tabletId : tablets) {
            MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        }

        ui32 nodeId = runtime.GetNodeId(0);
        {
            const int numDrains = 5;
            for (int i = 0; i < numDrains; ++i) {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvDrainNode(nodeId));
            }
            for (int i = 0; i < numDrains; ++i) {
                TAutoPtr<IEventHandle> handle;
                auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
            }
        }
    }

    Y_UNIT_TEST(TestCreateSubHiveCreateTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;

        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return prevObserverFunc(event);
        });

        Ctest << "Creating new tenant" << Endl;
        SendKillLocal(runtime, 0);
        CreateLocalForTenant(runtime, 0, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.AddAllowedDomains();
        createTablet->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 tabletId = SendCreateTestTablet(runtime, subHiveTablet, testerTablet, std::move(createTablet), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0); // dummy from sub hive also good
        runtime.SetObserverFunc(prevObserverFunc);
    }

    Y_UNIT_TEST(TestCheckSubHiveForwarding) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good


        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;
        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return prevObserverFunc(event);
        });

        SendKillLocal(runtime, 0);
        CreateLocalForTenant(runtime, 0, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet1->Record.AddAllowedDomains();
        createTablet1->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet1->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 tabletId1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true);
        MakeSureTabletIsUp(runtime, tabletId1, 0);

        THolder<TEvHive::TEvCreateTablet> createTablet2 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 2, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet2->Record.AddAllowedDomains();
        createTablet2->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet2->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 tabletId2 = SendCreateTestTablet(runtime, subHiveTablet, testerTablet, std::move(createTablet2), 0, true);
        MakeSureTabletIsUp(runtime, tabletId2, 0); // dummy from sub hive also good

        // retry create request to sub domain hive
        createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet1->Record.SetTabletID(tabletId1);

        runtime.SendToPipe(subHiveTablet, sender, createTablet1.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT(createTabletReply);
        UNIT_ASSERT(createTabletReply->Record.HasForwardRequest());
        UNIT_ASSERT_VALUES_EQUAL(createTabletReply->Record.GetForwardRequest().GetHiveTabletId(), hiveTablet);

        // trying to delete same tablet from sub domain hive
        THolder<TEvHive::TEvDeleteTablet> deleteTablet1 = MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 1, 0);
        deleteTablet1->Record.AddTabletID(tabletId1);

        runtime.SendToPipe(subHiveTablet, sender, deleteTablet1.Release(), 0, GetPipeConfigWithRetries());
        auto deleteTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(handle);
        UNIT_ASSERT(deleteTabletReply);
        UNIT_ASSERT(deleteTabletReply->Record.HasForwardRequest());
        UNIT_ASSERT_VALUES_EQUAL(deleteTabletReply->Record.GetForwardRequest().GetHiveTabletId(), hiveTablet);

        // retry create request to root hive
        createTablet2 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 2, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet2->Record.SetTabletID(tabletId2);

        runtime.SendToPipe(hiveTablet, sender, createTablet2.Release(), 0, GetPipeConfigWithRetries());
        createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT(createTabletReply);
        UNIT_ASSERT(createTabletReply->Record.HasForwardRequest());
        UNIT_ASSERT_VALUES_EQUAL(createTabletReply->Record.GetForwardRequest().GetHiveTabletId(), subHiveTablet);

        // trying to delete same tablet from root hive
        THolder<TEvHive::TEvDeleteTablet> deleteTablet2 = MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 2, 0);
        deleteTablet2->Record.AddTabletID(tabletId2);

        runtime.SendToPipe(hiveTablet, sender, deleteTablet2.Release(), 0, GetPipeConfigWithRetries());
        deleteTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(handle);
        UNIT_ASSERT(deleteTabletReply);
        UNIT_ASSERT(deleteTabletReply->Record.HasForwardRequest());
        UNIT_ASSERT_VALUES_EQUAL(deleteTabletReply->Record.GetForwardRequest().GetHiveTabletId(), subHiveTablet);

        runtime.SetObserverFunc(prevObserverFunc);
    }

    Y_UNIT_TEST(TestCheckSubHiveDrain) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good


        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;
        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return prevObserverFunc(event);
        });

        SendKillLocal(runtime, 0);
        CreateLocalForTenant(runtime, 0, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet1->Record.AddAllowedDomains();
        createTablet1->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet1->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 tabletId1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true);
        MakeSureTabletIsUp(runtime, tabletId1, 0);

        THolder<TEvHive::TEvCreateTablet> createTablet2 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 2, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet2->Record.AddAllowedDomains();
        createTablet2->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet2->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 tabletId2 = SendCreateTestTablet(runtime, subHiveTablet, testerTablet, std::move(createTablet2), 0, true);
        MakeSureTabletIsUp(runtime, tabletId2, 0); // dummy from sub hive also good

        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus);
            runtime.DispatchEvents(options);
        }

        ui32 nodeId = runtime.GetNodeId(0);
        {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvDrainNode(nodeId));
            {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvTablet::TEvCommit::EventType);
                runtime.DispatchEvents(options);
            }
            Ctest << "Register killer\n";
            runtime.Register(CreateTabletKiller(hiveTablet));

            bool wasDedup = false;
            auto observerHolder = runtime.AddObserver<TEvHive::TEvDrainNodeResult>([&](auto&& event) {
                if (event->Get()->Record.GetStatus() == NKikimrProto::EReplyStatus::ALREADY) {
                    wasDedup = true;
                }
            });

            // Wait until domain hive retries drain
            TBlockEvents<TEvHive::TEvDrainNode> blockedDrain(runtime);
            runtime.WaitFor("drain retry", [&]{ return blockedDrain.size() >= 1; }, TDuration::Seconds(1));

            // Let tenant hive finish its drain
            runtime.SimulateSleep(TDuration::MilliSeconds(100));

            // Unblock the drain retry
            blockedDrain.Stop().Unblock();

            runtime.WaitFor("dedup", [&]{ return wasDedup; }, TDuration::Seconds(1));
        }
    }

    void TestMigration(TSubDomainKey objectDomain, NKikimrHive::TEvInitMigration event) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good


        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;

        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        TBlockEvents<TEvHive::TEvResponseTabletIdSequence> sequences(runtime, [&](auto&) {
            return !objectDomain;
        });

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return prevObserverFunc(event);
        });

        SendKillLocal(runtime, 1);
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1", MakeDefaultLocalConfig());

        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        THolder<TEvHive::TEvConfigureHive> configureHive = MakeHolder<TEvHive::TEvConfigureHive>(subdomainKey);

        runtime.SendToPipe(subHiveTablet, sender, configureHive.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;

        auto configureHiveReply = runtime.GrabEdgeEventRethrow<TEvSubDomain::TEvConfigureStatus>(handle);

        Y_UNUSED(configureHiveReply);

        THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet1->Record.AddAllowedDomains();
        createTablet1->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet1->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        if (objectDomain) {
            createTablet1->Record.MutableObjectDomain()->CopyFrom(objectDomain);
        }
        auto system = MakeHolder<TEvHive::TEvCreateTablet>();
        system->Record = createTablet1->Record;
        system->Record.SetOwnerIdx(10);
        system->Record.SetTabletType(TTabletTypes::Mediator);
        // External-boot tablets stay on the parent and cannot exercise replay after migration.
        auto retrySystem = system->Record;
        retrySystem.SetOwnerIdx(11);
        retrySystem.SetCount(1);
        const auto systemId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(system), 0, true);
        runtime.SendToPipe(hiveTablet, sender,
            new TEvHive::TEvAdoptTablet(systemId, testerTablet, 10, TTabletTypes::Mediator, testerTablet, 11),
            0, GetPipeConfigWithRetries());
        const auto adopted = runtime.GrabEdgeEventRethrow<TEvHive::TEvAdoptTabletReply>(handle)->Record;
        UNIT_ASSERT_VALUES_EQUAL(adopted.GetStatus(), NKikimrProto::OK);

        createTablet1->Record.AddAllowedNodeIDs(runtime.GetNodeId(1));
        createTablet1->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
        auto* category = createTablet1->Record.MutableTabletCategory();
        category->SetTabletCategoryID(491);
        category->SetMaxDisconnectTimeout(31);
        auto* follower = createTablet1->Record.AddFollowerGroups();
        follower->SetLocalNodeOnly(true);
        follower->AddAllowedNodeIDs(runtime.GetNodeId(1));
        createTablet1->Record.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter("1");
        auto retry = createTablet1->Record;
        ui64 tabletId1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true);

        constexpr ui64 backupIndex = 42;
        auto backup = MakeHolder<TEvHive::TEvCreateTablet>();
        backup->Record = retry;
        backup->Record.SetIsBackup(true);
        backup->Record.SetOwnerIdx(backupIndex);
        const ui64 migratedBackupId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(backup), 0, true);

        MakeSureTabletIsUp(runtime, tabletId1, 0); // tablet up in root hive

        int iterations = 0;

        for (;; ++iterations) {
            UNIT_ASSERT(iterations < 100); // 10 seconds max

            runtime.SendToPipe(subHiveTablet, sender, new TEvHive::TEvQueryMigration(), 0, GetPipeConfigWithRetries());
            auto queryMigrationReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvQueryMigrationReply>(handle);

            if (queryMigrationReply->Record.GetMigrationState() == NKikimrHive::EMigrationState::MIGRATION_COMPLETE) {
                break;
            }

            if (queryMigrationReply->Record.GetMigrationState() == NKikimrHive::EMigrationState::MIGRATION_READY) {
                NActorsProto::TRemoteHttpInfo pb;
                pb.SetMethod(HTTP_METHOD_POST);
                pb.SetPath("/app");
                auto* p1 = pb.AddQueryParams();
                p1->SetKey("TabletID");
                p1->SetValue(TStringBuilder() << hiveTablet);
                auto* p2 = pb.AddQueryParams();
                p2->SetKey("page");
                p2->SetValue("InitMigration");
                TStringBuilder stringQuery;
                NProtobufJson::Proto2Json(event, stringQuery);
                pb.SetPostContent(stringQuery);
                runtime.SendToPipe(subHiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
                auto initMigrationReply = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
                UNIT_ASSERT(initMigrationReply);
                UNIT_ASSERT_VALUES_EQUAL(initMigrationReply->Json, "{\"Status\":\"OK\"}");
            }

            TDispatchOptions options;
            runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
        }

        MakeSureTabletIsUp(runtime, tabletId1, 0); // tablet up in sub hive

        // retry create request to sub domain hive
        createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet1->Record.SetTabletID(tabletId1);

        runtime.SendToPipe(hiveTablet, sender, createTablet1.Release(), 0, GetPipeConfigWithRetries());
        auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT(createTabletReply);
        UNIT_ASSERT(createTabletReply->Record.HasForwardRequest());
        UNIT_ASSERT_VALUES_EQUAL(createTabletReply->Record.GetForwardRequest().GetHiveTabletId(), subHiveTablet);

        // A lost bulk-create reply leaves the owner with only its durable key.
        // Even after migration the old Hive must not allocate a second tablet.
        for (ui32 node = 0; node < 2; ++node) {
            runtime.GetAppData(node).FeatureFlags.SetEnablePacedBackupExport(true);
        }
        // BSController may explicitly choose the root Hive for a tenant's BlobDepot.
        auto createDepot = TEvHive::TEvCreateTablet(MakeBSControllerID(), 17, TTabletTypes::BlobDepot, BINDED_CHANNELS).Record;
        createDepot.SetCount(1);
        createDepot.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        *createDepot.MutableObjectDomain() = subdomainKey;
        const auto sendCreate = [&](ui64 target, const NKikimrHive::TEvCreateTablet& record) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>();
            request->Record = record;
            runtime.SendToPipe(target, sender, request.Release(), 0, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
        };
        const auto createdDepot = sendCreate(hiveTablet, createDepot);
        UNIT_ASSERT_VALUES_EQUAL(createdDepot.GetOrigin(), hiveTablet);
        UNIT_ASSERT_VALUES_EQUAL(createdDepot.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(createdDepot.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(createdDepot.GetResults(0).GetTabletID());

        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor());
        const auto repeatedDepot = sendCreate(hiveTablet, createDepot);
        UNIT_ASSERT_VALUES_EQUAL(repeatedDepot.SerializeAsString(), createdDepot.SerializeAsString());
        if (objectDomain) {
            RebootTablet(runtime, subHiveTablet, runtime.AllocateEdgeActor());
        }
        auto knownSystem = retrySystem;
        knownSystem.ClearCount();
        knownSystem.SetTabletID(systemId);
        const auto systemRoute = sendCreate(hiveTablet, knownSystem);
        UNIT_ASSERT_C(systemRoute.GetForwardRequest().GetHiveTabletId() == subHiveTablet,
                      systemRoute.ShortDebugString());
        const auto releasedSystem = sendCreate(hiveTablet, retrySystem);
        UNIT_ASSERT_VALUES_EQUAL(releasedSystem.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(releasedSystem.GetResults(0).GetStatus(), NKikimrProto::INVALID_OWNER);
        UNIT_ASSERT_VALUES_EQUAL(releasedSystem.GetResults(0).GetForwardRequest().GetHiveTabletId(), subHiveTablet);
        const auto migratedSystem = sendCreate(subHiveTablet, retrySystem);
        UNIT_ASSERT_VALUES_EQUAL(migratedSystem.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(migratedSystem.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(migratedSystem.GetResults(0).GetTabletID(), systemId);
        retry.SetCount(1);
        for (const ui64 target : {hiveTablet, subHiveTablet}) {
            const auto reply = sendCreate(target, retry);
            UNIT_ASSERT_VALUES_EQUAL(reply.ResultsSize(), 1);
            const auto& result = reply.GetResults(0);
            UNIT_ASSERT_VALUES_EQUAL(result.GetOwnerIdx(), 1);
            if (target == hiveTablet) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::INVALID_OWNER);
                UNIT_ASSERT_VALUES_EQUAL(result.GetForwardRequest().GetHiveTabletId(), subHiveTablet);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(result.GetTabletID(), tabletId1);
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, subHiveTablet, NHive::COUNTER_CREATE_BATCH_REPLAY_MATCHED), 2);
        auto conflicting = MakeHolder<TEvHive::TEvCreateTablet>();
        conflicting->Record = retry;
        conflicting->Record.SetObjectId(retry.GetObjectId() + 1);
        runtime.SendToPipe(subHiveTablet, sender, conflicting.Release(), 0, GetPipeConfigWithRetries());
        const auto& conflict = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
        UNIT_ASSERT_VALUES_EQUAL(conflict.ResultsSize(), 1);
        UNIT_ASSERT_EQUAL(conflict.GetResults(0).GetErrorReason(), NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH);
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, subHiveTablet, NHive::COUNTER_CREATE_BATCH_REPLAY_CONFLICT), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, subHiveTablet, NHive::COUNTER_CREATE_BATCH_REPLAY_MATCHED), 2);

        // The same owner can have shards in both Hives. Reject the mixed
        // batch as a whole, then follow the redirect for the migrated key.
        auto local = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 44, TTabletTypes::Dummy, BINDED_CHANNELS);
        local->Record.SetIsBackup(true);
        const ui64 localTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(local), 0, true);
        auto remove = [&](ui64 target, const TVector<std::pair<ui64, ui64>>& shards) {
            auto request = MakeHolder<TEvHive::TEvDeleteTablet>();
            request->Record.SetShardOwnerId(testerTablet);
            for (const auto& [index, id] : shards) {
                request->Record.AddShardLocalIdx(index);
                request->Record.AddTabletID(id);
            }
            runtime.SendToPipe(target, sender, request.Release(), 0, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(handle)->Record;
        };
        UNIT_ASSERT_VALUES_EQUAL(remove(hiveTablet, {{44, localTablet}, {backupIndex, migratedBackupId}}).GetStatus(), NKikimrProto::ERROR);
        MakeSureTabletIsUp(runtime, localTablet, 0);
        MakeSureTabletIsUp(runtime, migratedBackupId, 0);
        // A later root-local tablet can occupy the same owner index after migration.
        // Route the old identity to its current Hive without touching the replacement.
        auto replacement = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, backupIndex, TTabletTypes::Dummy, BINDED_CHANNELS);
        const ui64 replacementId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(replacement), 0, true);
        UNIT_ASSERT_VALUES_UNEQUAL(replacementId, migratedBackupId);
        const auto moved = remove(hiveTablet, {{backupIndex, migratedBackupId}});
        UNIT_ASSERT_VALUES_EQUAL(moved.GetStatus(), NKikimrProto::INVALID_OWNER);
        UNIT_ASSERT_VALUES_EQUAL(moved.GetForwardRequest().GetHiveTabletId(), subHiveTablet);
        UNIT_ASSERT_VALUES_EQUAL(remove(subHiveTablet, {{backupIndex, migratedBackupId}}).GetStatus(), NKikimrProto::OK);
        MakeSureTabletIsUp(runtime, replacementId, 0);
        UNIT_ASSERT_VALUES_EQUAL(remove(hiveTablet, {{44, localTablet}}).GetStatus(), NKikimrProto::OK);

        if (!objectDomain) {
            // No IDs are available in the child Hive until its grant arrives.
            // Retrying the sparse subset must allocate each key exactly once.
            retry.ClearCount();
            retry.ClearOwnerIdx();
            retry.AddOwnerIdxs(20);
            retry.AddOwnerIdxs(25);
            auto sendNew = [&] {
                auto request = MakeHolder<TEvHive::TEvCreateTablet>();
                request->Record = retry;
                runtime.SendToPipe(subHiveTablet, sender, request.Release(), 0, GetPipeConfigWithRetries());
                return runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
            };
            const auto pending = sendNew();
            UNIT_ASSERT_VALUES_EQUAL(pending.ResultsSize(), 2);
            for (const auto& result : pending.GetResults()) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::TRYLATER);
            }
            runtime.WaitFor("child Hive sequence grant", [&] { return !sequences.empty(); });
            // The migrated tablet is gone, but its ID still belongs to the child Hive.
            // A delayed delete for that ID must leave the new scalar create at the same key queued.
            WaitForHiveOwnerIndexRemoval(runtime, subHiveTablet, testerTablet, backupIndex);
            const auto edge = runtime.AllocateEdgeActor();
            const auto pipe = runtime.ConnectToPipe(subHiveTablet, edge, 0, GetPipeConfigWithRetries());
            auto scalar = MakeHolder<TEvHive::TEvCreateTablet>();
            scalar->Record = retry;
            scalar->Record.ClearOwnerIdxs();
            scalar->Record.SetOwnerIdx(backupIndex);
            runtime.SendToPipe(pipe, edge, scalar.Release());
            auto stale = MakeHolder<TEvHive::TEvDeleteTablet>();
            stale->Record.SetShardOwnerId(testerTablet);
            stale->Record.AddShardLocalIdx(backupIndex);
            stale->Record.AddTabletID(migratedBackupId);
            runtime.SendToPipe(pipe, edge, stale.Release());
            const auto ack = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(edge);
            UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetStatus(), NKikimrProto::OK);
            sequences.Stop().Unblock();
            const auto fresh = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
            UNIT_ASSERT_VALUES_EQUAL(fresh->Get()->Record.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(fresh->Get()->Record.GetOwnerIdx(), backupIndex);
            UNIT_ASSERT(fresh->Get()->Record.GetTabletID() && fresh->Get()->Record.GetTabletID() != migratedBackupId);
            runtime.ClosePipe(pipe, edge, 0);
            const auto allocated = sendNew();
            UNIT_ASSERT_VALUES_EQUAL(allocated.ResultsSize(), 2);
            for (const auto& result : allocated.GetResults()) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(result.GetTabletID());
            }
            const auto duplicate = sendNew();
            UNIT_ASSERT_VALUES_EQUAL(allocated.SerializeAsString(), duplicate.SerializeAsString());
        }

        runtime.SetObserverFunc(prevObserverFunc);
    }

    Y_UNIT_TEST(TestCheckSubHiveMigration) {
        TestMigration({}, {});
    }

    Y_UNIT_TEST(TestServerlessMigration) {
        // Just use a different object domain to model a serverless db
        TSubDomainKey objectDomain(999999, 23);
        NKikimrHive::TEvInitMigration event;
        event.MutableMigrationFilter()->MutableFilterDomain()->CopyFrom(objectDomain);
        TestMigration(objectDomain, event);
    }

    Y_UNIT_TEST(TestNoMigrationToSelf) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        TActorId sender = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        THolder<TEvHive::TEvInitMigration> migration = MakeHolder<TEvHive::TEvInitMigration>();
        runtime.SendToPipe(hiveTablet, sender, migration.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto initMigrationReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvInitMigrationReply>(handle);
        UNIT_ASSERT(initMigrationReply);
        UNIT_ASSERT(initMigrationReply->Record.GetStatus() == NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(TestCheckSubHiveMigrationManyTablets) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good


        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;

        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return prevObserverFunc(event);
        });

        SendKillLocal(runtime, 1);
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        THolder<TEvHive::TEvConfigureHive> configureHive = MakeHolder<TEvHive::TEvConfigureHive>(subdomainKey);

        runtime.SendToPipe(subHiveTablet, sender, configureHive.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;

        auto configureHiveReply = runtime.GrabEdgeEventRethrow<TEvSubDomain::TEvConfigureStatus>(handle);

        Y_UNUSED(configureHiveReply);

        static constexpr int TABLETS = 100;

        std::vector<ui64> tabletIds;

        for (int i = 0; i < TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, i + 1, TTabletTypes::Dummy, BINDED_CHANNELS);
            createTablet1->Record.AddAllowedDomains();
            createTablet1->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
            createTablet1->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
            ui64 tabletId1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true);
            MakeSureTabletIsUp(runtime, tabletId1, 0); // tablet up in root hive
            tabletIds.push_back(tabletId1);
        }

        int iterations = 0;

        for (;; ++iterations) {
            UNIT_ASSERT(iterations < 300); // 30 seconds max

            runtime.SendToPipe(subHiveTablet, sender, new TEvHive::TEvQueryMigration(), 0, GetPipeConfigWithRetries());
            auto queryMigrationReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvQueryMigrationReply>(handle);

            if (queryMigrationReply->Record.GetMigrationState() == NKikimrHive::EMigrationState::MIGRATION_COMPLETE) {
                break;
            }

            if (queryMigrationReply->Record.GetMigrationState() == NKikimrHive::EMigrationState::MIGRATION_READY) {
                THolder<TEvHive::TEvInitMigration> migration = MakeHolder<TEvHive::TEvInitMigration>();
                runtime.SendToPipe(subHiveTablet, sender, migration.Release(), 0, GetPipeConfigWithRetries());
                auto initMigrationReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvInitMigrationReply>(handle);
                UNIT_ASSERT(initMigrationReply);
                UNIT_ASSERT(initMigrationReply->Record.GetStatus() == NKikimrProto::OK);
            }

            TDispatchOptions options;
            runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
        }

        for (int i = 0; i < (int)tabletIds.size(); ++i) {
            MakeSureTabletIsUp(runtime, tabletIds[i], 0); // tablet up in sub hive

            // retry create request to sub domain hive
            THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, i + 1, TTabletTypes::Dummy, BINDED_CHANNELS);
            createTablet1->Record.SetTabletID(tabletIds[i]);

            runtime.SendToPipe(hiveTablet, sender, createTablet1.Release(), 0, GetPipeConfigWithRetries());
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(createTabletReply);
            UNIT_ASSERT(createTabletReply->Record.HasForwardRequest());
            UNIT_ASSERT_VALUES_EQUAL(createTabletReply->Record.GetForwardRequest().GetHiveTabletId(), subHiveTablet);
        }

        runtime.SetObserverFunc(prevObserverFunc);
    }

    Y_UNIT_TEST(TestCreateSubHiveCreateManyTablets) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        static constexpr int TABLETS = 1000;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;

        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return prevObserverFunc(event);
        });

        SendKillLocal(runtime, 0);
        CreateLocalForTenant(runtime, 0, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        NKikimrHive::TEvCreateTablet templateCreateTablet;
        templateCreateTablet.SetOwner(testerTablet);
        templateCreateTablet.SetOwnerIdx(0);
        templateCreateTablet.SetTabletType(TTabletTypes::Dummy);
        for (auto& channel : BINDED_CHANNELS) {
            (*templateCreateTablet.AddBindedChannels()) = channel;
        }
        templateCreateTablet.AddAllowedDomains();
        templateCreateTablet.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        templateCreateTablet.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        for (int ownerIdx = 1; ownerIdx <= TABLETS; ++ownerIdx) {
            THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>();
            createTablet->Record = templateCreateTablet;
            createTablet->Record.SetOwnerIdx(ownerIdx);
            runtime.SendToPipe(subHiveTablet, sender, createTablet.Release(), 0, GetPipeConfigWithRetries());
        }

        for (int ownerIdx = 1; ownerIdx <= TABLETS; ++ownerIdx) {
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            MakeSureTabletIsUp(runtime, tabletId, 0); // dummy from sub hive also good
        }

        runtime.SetObserverFunc(prevObserverFunc);
    }

    Y_UNIT_TEST(TestCreateSubHiveCreateManyTabletsWithReboots) {
        static constexpr int TABLETS = 100;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        THiveInitialEventsFilter initialEventsFilter;

        TVector<ui64> tabletIds;
        tabletIds.push_back(hiveTablet);
        tabletIds.push_back(testerTablet);
        RunTestWithReboots(tabletIds, [&]() {
            return initialEventsFilter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime(2, false);
            Setup(runtime, true);
            setup(runtime);

            CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
            MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
            MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

            TActorId sender = runtime.AllocateEdgeActor(0);
            InitSchemeRoot(runtime, sender);

            TSubDomainKey subdomainKey;

            // Create subdomain
            do {
                auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
                auto* tran = x->Record.AddTransaction();
                tran->SetWorkingDir("/dc-1");
                tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
                auto* subd = tran->MutableSubDomain();
                subd->SetName("tenant1");
                runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
                TAutoPtr<IEventHandle> handle;
                auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
                if (reply) {
                    subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                    UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                    break;
                }
            } while (true);

            THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
            createHive->Record.AddAllowedDomains();
            createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
            createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
            ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

            TTestActorRuntime::TEventObserver prevObserverFunc;
            prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                    event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                    MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
                }
                return prevObserverFunc(event);
            });

            SendKillLocal(runtime, 1);
            CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

            MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

            activeZone = true;

            NKikimrHive::TEvCreateTablet templateCreateTablet;
            templateCreateTablet.SetOwner(testerTablet);
            templateCreateTablet.SetOwnerIdx(0);
            templateCreateTablet.SetTabletType(TTabletTypes::Dummy);
            for (auto& channel : BINDED_CHANNELS) {
                (*templateCreateTablet.AddBindedChannels()) = channel;
            }
            templateCreateTablet.AddAllowedDomains();
            templateCreateTablet.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
            templateCreateTablet.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
            for (int ownerIdx = 1; ownerIdx <= TABLETS; ++ownerIdx) {
                THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>();
                createTablet->Record = templateCreateTablet;
                createTablet->Record.SetOwnerIdx(ownerIdx);
                runtime.SendToPipe(subHiveTablet, sender, createTablet.Release(), 0, GetPipeConfigWithRetries());
            }

            for (int ownerIdx = 1; ownerIdx <= TABLETS; ++ownerIdx) {
                TAutoPtr<IEventHandle> handle;
                auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
                ui64 tabletId = createTabletReply->Record.GetTabletID();
                MakeSureTabletIsUp(runtime, tabletId, 0); // dummy from sub hive also good
            }

            activeZone = false;

            runtime.SetObserverFunc(prevObserverFunc);
        });
    }

    Y_UNIT_TEST(TestCheckSubHiveMigrationWithReboots) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 bsControllerTablet = MakeBSControllerID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        THiveEveryEventFilter everyEventFilter;

        TVector<ui64> tabletIds;
        tabletIds.push_back(hiveTablet);
        tabletIds.push_back(bsControllerTablet);
        tabletIds.push_back(65536); // sub hive
        tabletIds.push_back(testerTablet);
        RunTestWithReboots(tabletIds, [&]() {
            return everyEventFilter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime(2, false);
            Setup(runtime, true);
            setup(runtime);

            CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
            MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
            MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

            TActorId sender = runtime.AllocateEdgeActor(0);
            InitSchemeRoot(runtime, sender);

            TSubDomainKey subdomainKey;

            // Create subdomain
            do {
                auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
                auto* tran = x->Record.AddTransaction();
                tran->SetWorkingDir("/dc-1");
                tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
                auto* subd = tran->MutableSubDomain();
                subd->SetName("tenant1");
                runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
                TAutoPtr<IEventHandle> handle;
                auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
                if (reply) {
                    subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                    UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                    break;
                }
            } while (true);

            THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
            createHive->Record.AddAllowedDomains();
            createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
            createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
            ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

            TTestActorRuntime::TEventObserver prevObserverFunc;
            prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
                if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                    event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                    MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
                }
                return prevObserverFunc(event);
            });

            SendKillLocal(runtime, 1);
            CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

            MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

            runtime.SetObserverFunc(prevObserverFunc);

            THolder<TEvHive::TEvConfigureHive> configureHive = MakeHolder<TEvHive::TEvConfigureHive>(subdomainKey);

            runtime.SendToPipe(subHiveTablet, sender, configureHive.Release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;

            auto configureHiveReply = runtime.GrabEdgeEventRethrow<TEvSubDomain::TEvConfigureStatus>(handle);

            Y_UNUSED(configureHiveReply);

            THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
            createTablet1->Record.AddAllowedDomains();
            createTablet1->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
            createTablet1->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
            ui64 tabletId1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true);

            MakeSureTabletIsUp(runtime, tabletId1, 0); // tablet up in root hive

            activeZone = true;

            int iterations = 0;

            for (;; ++iterations) {
                UNIT_ASSERT(iterations < 100); // 10 seconds max

                runtime.SendToPipe(subHiveTablet, sender, new TEvHive::TEvQueryMigration(), 0, GetPipeConfigWithRetries());
                auto queryMigrationReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvQueryMigrationReply>(handle, TDuration::MilliSeconds(100));

                if (queryMigrationReply) {
                    if (queryMigrationReply->Record.GetMigrationState() == NKikimrHive::EMigrationState::MIGRATION_COMPLETE) {
                        break;
                    }

                    if (queryMigrationReply->Record.GetMigrationState() == NKikimrHive::EMigrationState::MIGRATION_READY) {
                        // restart migration when needed
                        THolder<TEvHive::TEvInitMigration> migration = MakeHolder<TEvHive::TEvInitMigration>();
                        runtime.SendToPipe(subHiveTablet, sender, migration.Release(), 0, GetPipeConfigWithRetries());
                        auto initMigrationReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvInitMigrationReply>(handle, TDuration::MilliSeconds(100));
                        if (initMigrationReply) {
                            UNIT_ASSERT(initMigrationReply->Record.GetStatus() == NKikimrProto::OK);
                        }
                    }

                    TDispatchOptions options;
                    runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
                }
            }

            activeZone = false;

            MakeSureTabletIsUp(runtime, tabletId1, 0); // tablet up in sub hive

            // retry create request to sub domain hive
            createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
            createTablet1->Record.SetTabletID(tabletId1);

            runtime.SendToPipe(hiveTablet, sender, createTablet1.Release(), 0, GetPipeConfigWithRetries());

            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(createTabletReply);
            UNIT_ASSERT(createTabletReply->Record.GetStatus() == NKikimrProto::INVALID_OWNER);
            UNIT_ASSERT(createTabletReply->Record.HasForwardRequest());
            UNIT_ASSERT_VALUES_EQUAL(createTabletReply->Record.GetForwardRequest().GetHiveTabletId(), subHiveTablet);

        }, Max<ui32>(), Max<ui64>(), 1, 2);
    }

    Y_UNIT_TEST(TestCreateAndDeleteTabletWithStoragePoolsReboots) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 bsControllerTablet = MakeBSControllerID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        THiveInitialEventsFilter initialEventsFilter;

        TVector<ui64> tabletIds;
        tabletIds.push_back(hiveTablet);
        tabletIds.push_back(bsControllerTablet);
        tabletIds.push_back(testerTablet);
        RunTestWithReboots(tabletIds, [&]() {
            return initialEventsFilter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime(1, false);
            Setup(runtime, true);
            setup(runtime);

            CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

            TAutoPtr<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS));
            const bool doWaitForResult = false;
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, ev, 0, doWaitForResult);

            activeZone = true;
            {
                bool allowIncompleteResult = (dispatchName != INITIAL_TEST_DISPATCH_NAME);
                try {
                    MakeSureTabletIsUp(runtime, tabletId, 0);
                } catch (TEmptyEventQueueException&) {
                    Ctest << "Event queue is empty at dispatch " << dispatchName << "\n";
                    if (!allowIncompleteResult)
                        throw;
                }
            }
            activeZone = false;
        });
    }

    Y_UNIT_TEST(TestCreateAndDeleteTabletWithStoragePools) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TAutoPtr<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const bool doWaitForResult = true;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, ev, 0, doWaitForResult);

        MakeSureTabletIsUp(runtime, tabletId, 0);

        SendKillLocal(runtime, 0);
        WaitForEvServerDisconnected(runtime);

        MakeSureTabletIsDown(runtime, tabletId, 0);
        CreateLocal(runtime, 0);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        MakeSureTheTabletIsDeleted(runtime, hiveTablet, tabletId);
    }

    Y_UNIT_TEST(TestCreateAndReassignTabletWithStoragePools) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateLocal(runtime, 0);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TAutoPtr<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const bool doWaitForResult = true;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, ev, 0, doWaitForResult);

        MakeSureTabletIsUp(runtime, tabletId, 0);

        runtime.Register(CreateTabletKiller(hiveTablet, runtime.GetNodeId(0)));

        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        SendReassignTablet(runtime, hiveTablet, tabletId);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvBlobStorage::EvControllerSelectGroupsResult));
            runtime.DispatchEvents(options);
        }
        MakeSureTabletIsUp(runtime, tabletId, 0);

        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        {
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletID(), tabletId);
            }
        }
    }

    Y_UNIT_TEST(TestCreateAndReassignTabletWhileStarting) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateLocal(runtime, 0);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TAutoPtr<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const bool doWaitForResult = true;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, ev, 0, doWaitForResult);

        MakeSureTabletIsUp(runtime, tabletId, 0);

        SendReassignTablet(runtime, hiveTablet, tabletId);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvTabletStatus));
            runtime.DispatchEvents(options);
        }

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvTabletStatus));
            runtime.DispatchEvents(options);
        }

        MakeSureTabletIsUp(runtime, tabletId, 0);

        TVector<THolder<IEventHandle>> blockedCommits;
        auto blockCommits = [&](TAutoPtr<IEventHandle>& ev) -> auto {
            switch (ev->GetTypeRewrite()) {
                case TEvTablet::TEvCommit::EventType: {
                    auto* msg = ev->Get<TEvTablet::TEvCommit>();
                    if (msg->TabletID == hiveTablet) {
                        Ctest << "blocked commit for tablet " << msg->TabletID << Endl;
                        blockedCommits.push_back(std::move(ev));
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        };
        Ctest << "blocking commits" << Endl;
        auto prevObserver = runtime.SetObserverFunc(blockCommits);

        SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);

        auto waitFor = [&](const auto& condition, const TString& description) {
            while (!condition()) {
                Ctest << "waiting for " << description << Endl;
                TDispatchOptions options;
                options.CustomFinalCondition = [&]() {
                    return condition();
                };
                runtime.DispatchEvents(options);
            }
        };

        waitFor([&]{ return blockedCommits.size() >= 1; }, "at least 1 blocked commit");

        Ctest << "killing tablet " << tabletId << Endl;
        runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(0)));
        // runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(1)));

        waitFor([&]{ return blockedCommits.size() >= 2; }, "at least 2 blocked commits");

        Ctest << "restoring commits" << Endl;
        runtime.SetObserverFunc(prevObserver);
        for (auto& ev : blockedCommits) {
            runtime.Send(ev.Release(), 0, true);
        }

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvBootTablet));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestCreateTabletsWithRaceForStoragePoolsKIKIMR_9659) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateLocal(runtime, 0);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tabletIds;
        TActorId senderB = runtime.AllocateEdgeActor(0);
        for (int i = 0; i < 2; ++i) {
            TChannelsBindings bindings;
            for (int n = 0; n <= i + 1; ++n) {
                bindings.push_back(GetChannelBind(STORAGE_POOL + ToString(n + 1)));
            }
            TAutoPtr<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, i, tabletType, bindings));
            runtime.SendToPipe(hiveTablet, senderB, ev.Release(), 0, GetPipeConfigWithRetries());
        }

        for (int i = 0; i < 2; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            tabletIds.push_back(tabletId);
        }

        for (ui64 tabletId : tabletIds) {
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        runtime.Register(CreateTabletKiller(hiveTablet, runtime.GetNodeId(0)));

        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        for (ui64 tabletId : tabletIds) {
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
    }

    Y_UNIT_TEST(TestUpdateChannelValues) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateLocal(runtime, 0);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TChannelsBindings channels = BINDED_CHANNELS;
        for (auto& bind : channels) {
            bind.SetSize(1000);
        }
        TAutoPtr<TEvHive::TEvCreateTablet> createTablet(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, channels));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, createTablet, 0, true);

        MakeSureTabletIsUp(runtime, tabletId, 0);

        for (auto& bind : channels) {
            bind.SetSize(1001);
        }
        channels[0].SetStoragePoolName("def2");
        channels[1].SetStoragePoolName("def1");
        TAutoPtr<TEvHive::TEvCreateTablet> updateTablet(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, channels));
        tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, updateTablet, 0, true);

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveStorageStats());
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveStorageStats* storageStats = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveStorageStats>(handle);

        for (const auto& pool : storageStats->Record.GetPools()) {
            for (const auto& group : pool.GetGroups()) {
                if (group.GetAcquiredSize() != 0) {
                    UNIT_ASSERT_VALUES_EQUAL(group.GetAcquiredSize(), 1001);
                }
            }
        }
    }

    Y_UNIT_TEST(TestDeleteTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, false);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvBootTablet);
            runtime.DispatchEvents(options);
        }

        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletID(), tabletId);
        }
    }

    Y_UNIT_TEST(TestDeleteOwnerTablets) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, false);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvBootTablet);
            runtime.DispatchEvents(options);
        }

        if (!SendDeleteTestOwner(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteOwnerTablets>(testerTablet, 123))) {
            WaitEvDeleteTabletResult(runtime);
        }

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletID(), tabletId);
        }

        SendDeleteTestOwner(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteOwnerTablets>(testerTablet, 124), 0, NKikimrProto::OK);
    }

    Y_UNIT_TEST(TestDeleteOwnerTabletsMany) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        const ui64 count = 100;
        TSet<ui64> tabletIds;
        for (ui64 i = 0; i < count; ++i) {
            const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, i, tabletType, BINDED_CHANNELS), 0, false);
            tabletIds.insert(tabletId);
        }

        SendDeleteTestOwner(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteOwnerTablets>(testerTablet, 123));

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            UNIT_ASSERT(!tabletIds.contains(tablet.GetTabletID()));
        }

        SendDeleteTestOwner(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteOwnerTablets>(testerTablet, 124), 0, NKikimrProto::OK);
    }

    Y_UNIT_TEST(TestDeleteTabletWithFollowers) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(2);
        followerGroup->SetRequireDifferentNodes(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;

        MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        MakeSureTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        MakeSureTabletIsUp(runtime, tabletId, 2, &pipeConfig);

        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 100500, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        SendKillLocal(runtime, 0);
        WaitForEvServerDisconnected(runtime);
        SendKillLocal(runtime, 1);
        WaitForEvServerDisconnected(runtime);
        SendKillLocal(runtime, 2);
        WaitForEvServerDisconnected(runtime);
    }

    Y_UNIT_TEST(PipeAlivenessOfDeadTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = 1;
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }
        MakeSureTabletIsDown(runtime, tabletId, 0);

        NTabletPipe::TClientConfig clientConfig;
        clientConfig.CheckAliveness = true;
        clientConfig.RetryPolicy = {.RetryLimitCount = 3};
        runtime.Register(NTabletPipe::CreateClient(sender, tabletId, clientConfig));
        TAutoPtr<IEventHandle> handle;
        auto connectResult = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(handle);
        UNIT_ASSERT(connectResult);
        UNIT_ASSERT(connectResult->Dead == true);
    }

    Y_UNIT_TEST(TestCreateTabletBeforeLocal) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, false);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, GetPipeConfigWithRetries());

        TDispatchOptions options;
        options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(
            TEvBlobStorage::EvControllerSelectGroupsResult));
        runtime.DispatchEvents(options);

        TAutoPtr<IEventHandle> handle;
        auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
        UNIT_ASSERT(createTabletReply);
        UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), NKikimrProto::OK,
            (ui32)createTabletReply->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
        UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetOwner(), testerTablet,
            createTabletReply->Record.GetOwner() << " != " << testerTablet);
        ui64 tabletId = createTabletReply->Record.GetTabletID();

        // Start local only when transaction is complete
        {
            TLocalConfig::TPtr localConfig(new TLocalConfig());
            localConfig->TabletClassInfo[TTabletTypes::Dummy].SetupInfo = new TTabletSetupInfo(&CreateFlatDummyTablet,
                    TMailboxType::Simple, 0,
                    TMailboxType::Simple, 0);
            TTenantPoolConfig::TPtr tenantPoolConfig = new TTenantPoolConfig(localConfig);
            tenantPoolConfig->AddStaticSlot(DOMAIN_NAME);

            TActorId actorId = runtime.Register(CreateTenantPool(tenantPoolConfig));
            runtime.EnableScheduleForActor(actorId, true);
            runtime.RegisterService(MakeTenantPoolRootID(), actorId);
        }

        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestReCreateTablet) {
        TTestBasicRuntime runtime;
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS),
                0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(createTabletReply);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), NKikimrProto::OK,
                (ui32)createTabletReply->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetOwner(), testerTablet,
                createTabletReply->Record.GetOwner() << " != " << testerTablet);
            ui64 tabletId = createTabletReply->Record.GetTabletID();

            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS),
                0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(createTabletReply);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), NKikimrProto::OK,
                (ui32)createTabletReply->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetOwner(), testerTablet,
                createTabletReply->Record.GetOwner()  << " != " << testerTablet);
            ui64 tabletId = createTabletReply->Record.GetTabletID();

            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
    }

    void ApplyHiveConfig(TTestActorRuntime& runtime, ui64 hiveTablet,
                         const TActorId& sender, const NKikimrConfig::THiveConfig& hiveConfig) {
        auto config = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        config->Record.MutableConfig()->MutableHiveConfig()->CopyFrom(hiveConfig);
        runtime.SendToPipe(hiveTablet, sender, config.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvConfigNotificationResponse>(handle);
    }

    Y_UNIT_TEST(TestGuardedBatchDeleteIsAtomicAndReplayable) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
            app.HiveConfig.SetMaxDeleteTabletBatchSize(2);
        });
        const auto edge = runtime.AllocateEdgeActor();
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        TVector<ui64> ids;
        for (ui64 idx = 0; idx < 3; ++idx) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, idx, TTabletTypes::Dummy, BINDED_CHANNELS);
            create->Record.SetIsBackup(true);
            ids.push_back(SendCreateTestTablet(runtime, hive, owner, std::move(create), 0, true));
        }
        auto remove = [&](std::initializer_list<ui64> indices, std::initializer_list<ui64> tablets) {
            auto request = MakeHolder<TEvHive::TEvDeleteTablet>();
            request->Record.SetShardOwnerId(owner);
            for (auto index : indices) {
                request->Record.AddShardLocalIdx(index);
            }
            for (auto tablet : tablets) {
                request->Record.AddTabletID(tablet);
            }
            runtime.SendToPipe(hive, edge, request.Release(), 0, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(edge)->Get()->Record;
        };
        auto missingOwner = MakeHolder<TEvHive::TEvDeleteTablet>();
        missingOwner->Record.AddShardLocalIdx(0);
        missingOwner->Record.AddTabletID(ids[0]);
        runtime.SendToPipe(hive, edge, missingOwner.Release(), 0, GetPipeConfigWithRetries());
        const auto invalid = runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(edge);
        UNIT_ASSERT_VALUES_EQUAL(invalid->Get()->Record.GetStatus(), NKikimrProto::ERROR);
        auto ordinary = MakeHolder<TEvHive::TEvCreateTablet>(owner, 3, TTabletTypes::Dummy, BINDED_CHANNELS);
        const ui64 ordinaryId = SendCreateTestTablet(runtime, hive, owner, std::move(ordinary), 0, true);
        UNIT_ASSERT_VALUES_EQUAL(remove({}, {ids[0]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 3}, {ids[0], ordinaryId}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({3}, {ordinaryId}).GetStatus(), NKikimrProto::ERROR);
        MakeSureTabletIsUp(runtime, ordinaryId, 0);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 1}, {ids[0], ids[2]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({2, 2}, {ids[1], ids[2]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 1}, {ids[0], ids[0]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 1}, {ids[0]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 1, 2}, {ids[0], ids[1], ids[2]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({17}, {ids[0]}).GetStatus(), NKikimrProto::ERROR);
        for (auto tablet : ids) {
            MakeSureTabletIsUp(runtime, tablet, 0);
        }
        auto oldDelete = MakeHolder<TEvHive::TEvDeleteTablet>(owner, 3, ordinaryId, 0);
        runtime.SendToPipe(hive, edge, oldDelete.Release(), 0, GetPipeConfigWithRetries());
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(edge)->Get()->Record.GetStatus(), NKikimrProto::OK);
        MakeSureTabletIsDown(runtime, ordinaryId, 0);

        runtime.GetAppData().FeatureFlags.SetEnablePacedBackupExport(false);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 1}, {ids[0], ids[2]}).GetStatus(), NKikimrProto::ERROR);
        auto reply = remove({0, 2}, {ids[0], ids[2]});
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetShardOwnerId(), owner);
        UNIT_ASSERT_VALUES_EQUAL(reply.ShardLocalIdxSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetShardLocalIdx(0), 0);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetShardLocalIdx(1), 2);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 2}, {ids[0], ids[2]}).GetStatus(), NKikimrProto::OK);
        MakeSureTabletIsDown(runtime, ids[0], 0);
        MakeSureTabletIsDown(runtime, ids[2], 0);
        RebootTablet(runtime, hive, edge);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 2}, {ids[0], ids[2]}).GetStatus(), NKikimrProto::OK);
        MakeSureTabletIsUp(runtime, ids[1], 0);
        auto config = runtime.GetAppData().HiveConfig;
        config.SetMaxDeleteTabletBatchSize(0);
        ApplyHiveConfig(runtime, hive, edge, config);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 2}, {ids[0], ids[2]}).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(remove({0}, {ids[0]}).GetStatus(), NKikimrProto::OK);
        WaitForHiveOwnerIndexRemoval(runtime, hive, owner, 0);
        auto replacement = MakeHolder<TEvHive::TEvCreateTablet>(owner, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
        const ui64 replacementId = SendCreateTestTablet(runtime, hive, owner, std::move(replacement), 0, true);
        UNIT_ASSERT_VALUES_UNEQUAL(replacementId, ids[0]);
        // A retry for a physically deleted ID must finish even if the reply was lost
        // and a new tablet has already claimed the same owner index.
        UNIT_ASSERT_VALUES_EQUAL(remove({0}, {ids[0]}).GetStatus(), NKikimrProto::OK);
        config.SetMaxDeleteTabletBatchSize(2);
        ApplyHiveConfig(runtime, hive, edge, config);
        UNIT_ASSERT_VALUES_EQUAL(remove({0, 2}, {ids[0], ids[2]}).GetStatus(), NKikimrProto::OK);
        MakeSureTabletIsUp(runtime, replacementId, 0);
        // The legacy owner-only request accepts a list and ignores missing keys.
        UNIT_ASSERT_VALUES_EQUAL(remove({1, 99, 100}, {}).GetStatus(), NKikimrProto::OK);
        MakeSureTabletIsDown(runtime, ids[1], 0);
    }

    Y_UNIT_TEST(TestCreateTabletBatch) {
        TTestBasicRuntime runtime;
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
            app.HiveConfig.SetMaxCreateTabletBatchSize(3);
        });
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        auto send = [&](const NKikimrHive::TEvCreateTablet& record) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>();
            request->Record = record;
            runtime.SendToPipe(hive, sender, request.Release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            return runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
        };

        const ui64 first = Max<ui64>() - 2;
        auto batch = TEvHive::TEvCreateTablet(owner, first, TTabletTypes::Dummy, BINDED_CHANNELS).Record;
        batch.SetCount(3);
        batch.SetIsBackup(true);
        batch.SetObjectId(17);
        batch.MutableTabletCategory()->SetTabletCategoryID(19);
        batch.MutableTabletCategory()->SetMaxDisconnectTimeout(33);
        // Both group flags used to be lost when Hive reloaded the groups.
        batch.AddFollowerGroups()->SetLocalNodeOnly(true);
        batch.AddFollowerGroups()->SetRequireDifferentNodes(true);
        // Hive converts this older total-count representation to a per-DC count on reboot.
        auto* allDataCenters = batch.AddFollowerGroups();
        allDataCenters->SetRequireAllDataCenters(true);
        allDataCenters->SetFollowerCount(1);
        allDataCenters->SetFollowerCountPerDataCenter(false);
        ui32 bootNotifications = 0;
        auto notifications = runtime.AddObserver<TEvHive::TEvTabletCreationResult>([&](auto& ev) {
            if (ev->Recipient == sender) {
                ++bootNotifications;
            }
        });
        THashMap<ui64, ui64> created;
        const auto reply = send(batch);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetOrigin(), hive);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetOwner(), owner);
        UNIT_ASSERT_VALUES_EQUAL(reply.ResultsSize(), 3);
        THashSet<ui64> tabletIds;
        for (const auto& result : reply.GetResults()) {
            UNIT_ASSERT(result.GetOwnerIdx() >= first);
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(result.GetTabletID());
            UNIT_ASSERT(tabletIds.insert(result.GetTabletID()).second);
            UNIT_ASSERT(created.emplace(result.GetOwnerIdx(), result.GetTabletID()).second);
        }
        for (auto id : tabletIds) {
            MakeSureTabletIsUp(runtime, id, 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(bootNotifications, 0);
        auto changedCategory = batch;
        changedCategory.ClearCount();
        changedCategory.ClearOwnerIdx();
        changedCategory.AddOwnerIdxs(first);
        changedCategory.AddOwnerIdxs(47);
        changedCategory.MutableTabletCategory()->SetMaxDisconnectTimeout(55);
        const auto sharedConflict = send(changedCategory);
        UNIT_ASSERT_VALUES_EQUAL(sharedConflict.ResultsSize(), 2);
        for (const auto& result : sharedConflict.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::ERROR);
            UNIT_ASSERT_C(result.GetErrorReason() == NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH, result.ShortDebugString());
        }

        auto implicit = TEvHive::TEvCreateTablet(owner, 109, TTabletTypes::TxAllocator, BINDED_CHANNELS).Record;
        implicit.SetCount(1);
        const auto implicitReply = send(implicit);
        UNIT_ASSERT_VALUES_EQUAL(implicitReply.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(implicitReply.GetResults(0).GetStatus(), NKikimrProto::OK);
        const auto implicitId = implicitReply.GetResults(0).GetTabletID();

        // The owner omitted the resource defaults. Replaying its original parameters
        // must still work after dynamic Hive configuration changes.
        auto config = runtime.GetAppData(0).HiveConfig;
        config.SetDefaultUnitIOPS(51);
        config.SetDefaultUnitSize(413);
        config.SetDefaultUnitThroughput(713);
        config.SetSystemTabletCategoryId(config.GetSystemTabletCategoryId() + 1);
        ApplyHiveConfig(runtime, hive, sender, config);
        const auto implicitReplay = send(implicit);
        UNIT_ASSERT_VALUES_EQUAL(implicitReplay.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(implicitReplay.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(implicitReplay.GetResults(0).GetTabletID(), implicitId);
        auto explicitCategory = implicit;
        explicitCategory.MutableTabletCategory()->SetTabletCategoryID(config.GetSystemTabletCategoryId());
        const auto categoryConflict = send(explicitCategory);
        UNIT_ASSERT_VALUES_EQUAL(categoryConflict.ResultsSize(), 1);
        const auto& conflictResult = categoryConflict.GetResults(0);
        UNIT_ASSERT_C(conflictResult.GetErrorReason() == NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH,
                      conflictResult.ShortDebugString());
        const auto reconfigured = send(batch);
        UNIT_ASSERT_VALUES_EQUAL(reconfigured.ResultsSize(), 3);
        for (const auto& result : reconfigured.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTabletID(), created.at(result.GetOwnerIdx()));
        }
        auto explicitBinding = batch;
        explicitBinding.SetCount(1);
        explicitBinding.MutableBindedChannels(0)->SetSize(413);
        const auto conflict = send(explicitBinding);
        UNIT_ASSERT_VALUES_EQUAL(conflict.ResultsSize(), 1);
        UNIT_ASSERT_C(conflict.GetResults(0).GetErrorReason() == NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH, conflict.GetResults(0).ShortDebugString());

        // The range reply may be lost after commit and before the caller persisted it.
        RebootTablet(runtime, hive, sender);
        const auto rebootedImplicit = send(implicit);
        UNIT_ASSERT_VALUES_EQUAL(rebootedImplicit.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rebootedImplicit.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(rebootedImplicit.GetResults(0).GetTabletID(), implicitId);
        const auto replay = send(batch);
        UNIT_ASSERT_VALUES_EQUAL(replay.ResultsSize(), 3);
        for (const auto& result : replay.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result.GetTabletID(), created.at(result.GetOwnerIdx()));
        }

        auto changedFollowers = batch;
        changedFollowers.SetCount(1);
        auto* changedGroup = changedFollowers.MutableFollowerGroups(2);
        for (const bool perDataCenter : {true, false}) {
            changedGroup->SetFollowerCountPerDataCenter(perDataCenter);
            changedGroup->SetFollowerCount(perDataCenter ? 1 : 2);
            const auto retry = send(changedFollowers);
            UNIT_ASSERT_VALUES_EQUAL(retry.ResultsSize(), 1);
            const auto& result = retry.GetResults(0);
            UNIT_ASSERT_C(result.GetErrorReason() == NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH, result.ShortDebugString());
        }

        batch.ClearCount();
        batch.ClearOwnerIdx();
        batch.AddOwnerIdxs(first + 2);
        batch.AddOwnerIdxs(42);
        batch.SetObjectId(18);
        const auto mixed = send(batch);
        UNIT_ASSERT_VALUES_EQUAL(mixed.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(mixed.ResultsSize(), 2);
        for (const auto& result : mixed.GetResults()) {
            if (result.GetOwnerIdx() == 42) {
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT(result.GetTabletID());
            } else {
                UNIT_ASSERT_VALUES_EQUAL(result.GetOwnerIdx(), first + 2);
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::ERROR);
                UNIT_ASSERT_C(result.GetErrorReason() == NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH, result.ShortDebugString());
                UNIT_ASSERT(!result.HasTabletID());
            }
        }

        batch.ClearOwnerIdxs();
        batch.SetOwnerIdx(first + 2);
        batch.SetCount(1);
        batch.SetObjectId(17);
        const auto singleBatch = send(batch);
        UNIT_ASSERT_VALUES_EQUAL(singleBatch.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(singleBatch.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(singleBatch.GetResults(0).GetTabletID(), created.at(first + 2));
    }

    Y_UNIT_TEST(TestCreateTabletBatchAfterLegacyFollowerUpdate) {
        TTestBasicRuntime runtime;
        Setup(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);

        auto makeRequest = [&](bool localNodeOnly) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>(owner, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
            request->Record.AddFollowerGroups()->SetLocalNodeOnly(localNodeOnly);
            return request;
        };
        const ui64 tablet = SendCreateTestTablet(runtime, hive, owner, makeRequest(true), 0, true);
        UNIT_ASSERT_VALUES_EQUAL(SendCreateTestTablet(runtime, hive, owner, makeRequest(false), 0, false), tablet);

        RebootTablet(runtime, hive, sender);
        runtime.GetAppData(0).FeatureFlags.SetEnablePacedBackupExport(true);
        auto replay = makeRequest(false);
        replay->Record.SetCount(1);
        runtime.SendToPipe(hive, sender, replay.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        const auto& reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
        UNIT_ASSERT_VALUES_EQUAL(reply.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reply.GetResults(0).GetTabletID(), tablet);
    }

    Y_UNIT_TEST(TestBackupCreateFenceSurvivesRestart) {
        TTestBasicRuntime runtime;
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
        });
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);

        auto create = [&](ui64 index, ui64 generation, ui64 round, bool batch = true) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>(owner, index, TTabletTypes::Dummy, BINDED_CHANNELS);
            if (batch) {
                request->Record.SetCount(1);
                request->Record.SetIsBackup(true);
                if (generation) {
                    request->Record.MutableBackupCreateSeqNo()->SetGeneration(generation);
                    request->Record.MutableBackupCreateSeqNo()->SetRound(round);
                }
            }
            runtime.SendToPipe(hive, sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(sender)->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), NKikimrProto::OK);
            if (!batch) {
                return std::pair{response.GetStatus(), ui64(response.GetTabletID())};
            }
            UNIT_ASSERT_VALUES_EQUAL(response.ResultsSize(), 1);
            const auto& member = response.GetResults(0);
            UNIT_ASSERT_VALUES_EQUAL(member.GetOwnerIdx(), index);
            return std::pair{member.GetStatus(), ui64(member.GetTabletID())};
        };
        auto advance = [&](ui64 generation, ui64 round) {
            auto request = MakeHolder<TEvHive::TEvAdvanceBackupCreateFence>();
            request->Record.SetOwner(owner);
            request->Record.MutableSeqNo()->SetGeneration(generation);
            request->Record.MutableSeqNo()->SetRound(round);
            runtime.SendToPipe(hive, sender, request.Release(), 0, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvAdvanceBackupCreateFenceReply>(sender);
            const auto& ack = reply->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(ack.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(ack.GetOrigin(), hive);
            UNIT_ASSERT_VALUES_EQUAL(ack.GetOwner(), owner);
            UNIT_ASSERT_VALUES_EQUAL(ack.GetSeqNo().GetGeneration(), generation);
            UNIT_ASSERT_VALUES_EQUAL(ack.GetSeqNo().GetRound(), round);
        };

        const auto original = create(41, 1, 1);
        UNIT_ASSERT_VALUES_EQUAL(original.first, NKikimrProto::OK);
        UNIT_ASSERT(original.second);
        UNIT_ASSERT(create(41, 1, 1) == original);
        auto erase = MakeHolder<TEvHive::TEvDeleteTablet>();
        erase->Record.SetShardOwnerId(owner);
        erase->Record.AddShardLocalIdx(41);
        erase->Record.AddTabletID(original.second);
        runtime.SendToPipe(hive, sender, erase.Release(), 0, GetPipeConfigWithRetries());
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEventRethrow<TEvHive::TEvDeleteTabletReply>(sender)->Get()->Record.GetStatus(), NKikimrProto::OK);
        WaitForPhysicalTabletRemoval(runtime, hive, original.second);
        UNIT_ASSERT_VALUES_EQUAL(create(41, 1, 1).first, NKikimrProto::TRYLATER);

        // Key 42 has never been created. Cancel can finish even if its first
        // create is still in transit. An older fence must not undo the newer one.
        advance(2, 5);
        advance(2, 3);
        RebootTablet(runtime, hive, sender);
        UNIT_ASSERT_VALUES_EQUAL(create(42, 2, 4).first, NKikimrProto::TRYLATER);
        UNIT_ASSERT_VALUES_EQUAL(create(42, 0, 0).first, NKikimrProto::TRYLATER);
        UNIT_ASSERT_VALUES_EQUAL(create(43, 2, 6).first, NKikimrProto::OK);
        // A live export whose first request arrived behind another export
        // retries its own missing key with a fresh sequence number.
        UNIT_ASSERT_VALUES_EQUAL(create(44, 2, 5).first, NKikimrProto::TRYLATER);
        const auto retried = create(44, 2, 7);
        UNIT_ASSERT_VALUES_EQUAL(retried.first, NKikimrProto::OK);
        UNIT_ASSERT(retried.second);
        UNIT_ASSERT(create(44, 2, 5) == retried);
        UNIT_ASSERT_VALUES_EQUAL(create(41, 0, 0, false).first, NKikimrProto::OK);
    }

    Y_UNIT_TEST(TestCreateTabletBatchValidation) {
        TTestBasicRuntime runtime;
        Setup(runtime, false, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxCreateTabletBatchSize(2);
        });
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        auto reject = [&](const NKikimrHive::TEvCreateTablet& record) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>();
            request->Record = record;
            runtime.SendToPipe(hive, sender, request.Release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto& result = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::ERROR);
            UNIT_ASSERT_C(result.GetErrorReason() == NKikimrHive::ERROR_REASON_INVALID_ARGUMENTS, result.ShortDebugString());
            UNIT_ASSERT_VALUES_EQUAL(result.ResultsSize(), 0);
        };
        auto request = TEvHive::TEvCreateTablet(owner, 70, TTabletTypes::Dummy, BINDED_CHANNELS).Record;
        // An upgraded Hive may receive a batch after the initiating SchemeShard
        // enabled the feature, even while the local flag is still off.
        auto accepted = MakeHolder<TEvHive::TEvCreateTablet>();
        accepted->Record = request;
        accepted->Record.SetOwnerIdx(80);
        accepted->Record.SetCount(2);
        runtime.SendToPipe(hive, sender, accepted.Release(), 0, GetPipeConfigWithRetries());
        const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(sender);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultsSize(), 2);
        for (const auto& entry : reply->Get()->Record.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(entry.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(entry.GetTabletID());
        }
        request.SetCount(0);
        reject(request);
        request.SetCount(3);
        reject(request);
        request.SetOwnerIdx(Max<ui64>());
        request.SetCount(2);
        reject(request);
        request.ClearOwnerIdx();
        reject(request);
        request.AddOwnerIdxs(70);
        reject(request);
        request.ClearCount();
        request.SetOwnerIdx(0);
        reject(request);
        request.ClearOwnerIdx();
        request.AddOwnerIdxs(70);
        reject(request);
        request.SetOwnerIdxs(1, 71);
        request.AddOwnerIdxs(72);
        reject(request);
        request.MutableOwnerIdxs()->RemoveLast();
        request.SetTabletID(1);
        reject(request);
        request.ClearTabletID();
        request.MutableTabletCategory()->SetMaxDisconnectTimeout(5);
        reject(request);
        request.MutableTabletCategory()->SetTabletCategoryID(0);
        reject(request);
        request.MutableTabletCategory()->ClearMaxDisconnectTimeout();
        reject(request);

        for (ui64 index : {70, 71, 72}) {
            runtime.SendToPipe(hive, sender, new TEvHive::TEvLookupTablet(owner, index), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto& result = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::NODATA);
        }
    }

    Y_UNIT_TEST(TestReCreateTabletError) {
        TTestBasicRuntime runtime;
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui32 nodeIndex = 0;
        SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), nodeIndex, true);
        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvCreateTablet(testerTablet, 0, TTabletTypes::TxAllocator, BINDED_CHANNELS),
                nodeIndex, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto event = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(event);
            UNIT_ASSERT_EQUAL_C(event->Record.GetStatus(), NKikimrProto::ERROR,
                (ui32)event->Record.GetStatus() << " != " << (ui32)NKikimrProto::ERROR);
            UNIT_ASSERT_EQUAL_C(event->Record.GetOwner(), testerTablet,
                event->Record.GetOwner() << " != " << testerTablet);
        }
    }

    Y_UNIT_TEST(TestCreateTabletReboots) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 bsControllerTablet = MakeBSControllerID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        THiveEveryEventFilter initialEventsFilter;

        TVector<ui64> tabletIds;
        tabletIds.push_back(hiveTablet);
        tabletIds.push_back(bsControllerTablet);
        tabletIds.push_back(testerTablet);
        RunTestWithReboots(tabletIds, [&]() {
            return initialEventsFilter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime;
            Setup(runtime, true);
            setup(runtime);
            TActorId sender = runtime.AllocateEdgeActor();

            CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);

            ui64 tabletId = 0;
            TTabletTypes::EType tabletType = TTabletTypes::Dummy;

            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(createTabletReply);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), NKikimrProto::OK,
                (ui32)createTabletReply->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetOwner(), testerTablet,
                createTabletReply->Record.GetOwner() << " != " << testerTablet);
            tabletId = createTabletReply->Record.GetTabletID();

            // Creation has already completed: a filter waiting for EvCreateTablet
            // would suppress every event in this active zone.
            activeZone = true;
            {
                bool allowIncompleteResult = (dispatchName != INITIAL_TEST_DISPATCH_NAME);
                try {
                    MakeSureTabletIsUp(runtime, tabletId, 0);
                } catch (TEmptyEventQueueException&) {
                    Ctest << "Event queue is empty at dispatch " << dispatchName << "\n";
                    if (!allowIncompleteResult)
                        throw;
                }
            }
            activeZone = false;
        });
    }

    Y_UNIT_TEST(TestLocalDisconnect) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        ui32 nodeIndex = 0;
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, tabletType, BINDED_CHANNELS), nodeIndex, true);
        MakeSureTabletIsUp(runtime, tabletId, nodeIndex);
        SendKillLocal(runtime, nodeIndex);
        WaitForEvServerDisconnected(runtime);
        CreateLocal(runtime, nodeIndex);
        MakeSureTabletIsUp(runtime, tabletId, nodeIndex);
    }

    Y_UNIT_TEST(TestNodeDisconnect) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        TActorId sender = runtime.AllocateEdgeActor();
        //TAutoPtr<ITabletScheduledEventsGuard> guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, sender);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetFollowerCount(1);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        runtime.SendToPipe(hiveTablet, sender, new TEvInterconnect::TEvNodeDisconnected(runtime.GetNodeId(0)));
        //TActorId local = MakeLocalID(runtime.GetNodeId(0));
        //runtime.Send(new IEventHandle(local, sender, new TEvTabletPipe::TEvClientDestroyed(hiveTablet, TActorId(), TActorId())), 0);
        SendKillLocal(runtime, 0);
        runtime.Register(CreateTabletKiller(hiveTablet));
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvPing));
            runtime.DispatchEvents(options);
        }
        CreateLocal(runtime, 0);
        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
    }

    Y_UNIT_TEST(TestNodeDisconnectedButAlive) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);

        // Simulating a case where IC between hive and node breaks
        // Hive has nowhere to start the tablet anyway, so it must not kill it
        TBlockEvents<TEvLocal::TEvPing> blockReconnect(runtime);
        runtime.SendToPipe(hiveTablet, sender, new TEvInterconnect::TEvNodeDisconnected(runtime.GetNodeId(0)));
        runtime.WaitFor("process disconnect", [&] { return !blockReconnect.empty(); });
        MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
    }

    Y_UNIT_TEST(TestLocalReplacement) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // Kill local on node 1
        SendKillLocal(runtime, 1);
        // Create the tablet
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, tabletType, BINDED_CHANNELS), 0, true);
        // Make sure the tablet is OK
        WaitForTabletIsUp(runtime, tabletId, 0);
        // Re-create the local on node 1
        CreateLocal(runtime, 1);
        // Kill both local and the tablet on node 0
        SendKillLocal(runtime, 0);
        // Wait
        WaitForEvServerDisconnected(runtime);
        // Tablet should have moved to node 1
        // Make sure the tablet is OK
        WaitForTabletIsUp(runtime, tabletId, 1);
    }

    Y_UNIT_TEST(TestHiveRestart) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // creating tablet
        ui32 nodeIndex = 0;
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, tabletType, BINDED_CHANNELS), nodeIndex, true);
        MakeSureTabletIsUp(runtime, tabletId, nodeIndex);

        TActorId senderA = runtime.AllocateEdgeActor();

        // first check, aquiring generation
        runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo(tabletId));
        TAutoPtr<IEventHandle> handle1;
        TEvHive::TEvResponseHiveInfo* response1 = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle1);
        UNIT_ASSERT_VALUES_EQUAL(response1->Record.TabletsSize(), 1);
        const auto& tabletInfo1 = response1->Record.GetTablets(0);
        UNIT_ASSERT_VALUES_EQUAL(tabletInfo1.GetTabletID(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL((int)tabletInfo1.GetVolatileState(), (int)NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_RUNNING);

        // killing hive
        runtime.Register(CreateTabletKiller(hiveTablet));

        // waiting for node synchronization
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvStatus));
            runtime.DispatchEvents(options);
        }

        // second check
        MakeSureTabletIsUp(runtime, tabletId, nodeIndex);

        runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo(tabletId));
        TAutoPtr<IEventHandle> handle2;
        TEvHive::TEvResponseHiveInfo* response2 = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle2);
        UNIT_ASSERT_VALUES_EQUAL(response2->Record.TabletsSize(), 1);
        const auto& tabletInfo2 = response2->Record.GetTablets(0);
        UNIT_ASSERT_VALUES_EQUAL(tabletInfo2.GetTabletID(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL((int)tabletInfo2.GetVolatileState(), (int)NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_RUNNING);

        // the most important check
        UNIT_ASSERT_VALUES_EQUAL(tabletInfo2.GetGeneration(), tabletInfo1.GetGeneration());
    }

    enum class ELocalNewHivePipeState {
        Retrying,
        Connecting,
        Connected,
    };

    void TestLocalNewHiveGeneration(ELocalNewHivePipeState pipeState) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        auto waitFor = [&](const TString& description, auto&& condition, TDuration timeout) {
            const TInstant deadline = runtime.GetCurrentTime() + timeout;
            while (!condition() && runtime.GetCurrentTime() < deadline) {
                runtime.SimulateSleep(Min(TDuration::MilliSeconds(10), deadline - runtime.GetCurrentTime()));
            }
            UNIT_ASSERT_C(condition(), description);
        };
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor();

        ui32 initialHiveGeneration = 0;
        TActorId initialHive;
        NKikimrLocal::TEvPing initialPing;
        auto firstPing = runtime.AddObserver<TEvLocal::TEvPing>([&](auto& ev) {
            if (ev->Get()->Record.GetHiveId() == hiveTablet) {
                initialHiveGeneration = ev->Get()->Record.GetHiveGeneration();
                initialHive = ev->Sender;
                initialPing.CopyFrom(ev->Get()->Record);
            }
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        UNIT_ASSERT(initialHiveGeneration > 0);
        firstPing.Remove();
        const TActorId registrar = runtime.GetLocalServiceId(
            MakeLocalRegistrarID(runtime.GetNodeId(0), hiveTablet), 0);
        auto runningGeneration = [&]() {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(tabletId, false));
            TAutoPtr<IEventHandle> handle;
            const auto* info = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(info->Record.TabletsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(info->Record.GetTablets(0).GetVolatileState()),
                static_cast<ui32>(NKikimrHive::TABLET_VOLATILE_STATE_RUNNING));
            return info->Record.GetTablets(0).GetGeneration();
        };
        const auto originalTabletGeneration = runningGeneration();

        // Capture the registrar's first new pipe after the old Hive is killed.
        TActorId firstPipe;
        auto capturePipe = runtime.AddObserver<IEventHandle>([&](auto& ev) {
            if (!firstPipe && ev->Sender == registrar
                    && ev->Type == TEvLocal::EvRegisterNode
                    && ev->GetTypeRewrite() == TEvTabletPipe::EvSend) {
                firstPipe = ev->GetRecipientRewrite();
                runtime.EnableScheduleForActor(firstPipe, true);
            }
        });
        // Retry timers have no sender, which the verbose TBlockEvents logger
        // cannot name. Keep their original handles without changing the timer.
        std::deque<TEvTabletPipe::TEvClientRetry::TPtr> oldRetry;
        auto holdOldRetry = runtime.AddObserver<TEvTabletPipe::TEvClientRetry>([&](auto& ev) {
            if (pipeState == ELocalNewHivePipeState::Retrying
                    && firstPipe && ev->GetRecipientRewrite() == firstPipe) {
                oldRetry.emplace_back(ev.Release());
            }
        });
        auto rejectConnect = runtime.AddObserver<TEvTabletPipe::TEvConnect>([&](auto& ev) {
            if (pipeState == ELocalNewHivePipeState::Retrying
                    && firstPipe && ev->Sender == firstPipe
                    && ev->Get()->Record.GetTabletId() == hiveTablet) {
                runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                    new TEvTabletPipe::TEvConnectResult(NKikimrProto::TRYLATER,
                        hiveTablet, ev->Sender, {}, true, 0, {}), 0, ev->Cookie));
                ev.Reset();
            }
        });
        TBlockEvents<TEvLocal::TEvPing> newPing(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == registrar
                && ev->Get()->Record.GetHiveId() == hiveTablet
                && ev->Get()->Record.GetHiveGeneration() > initialHiveGeneration;
        });

        TBlockEvents<TEvTabletPipe::TEvConnectResult> newConnectResult(runtime, [&](const auto& ev) {
            return pipeState == ELocalNewHivePipeState::Connecting
                && firstPipe && ev->GetRecipientRewrite() == firstPipe
                && ev->Get()->Record.GetTabletId() == hiveTablet
                && ev->Get()->Record.GetStatus() == NKikimrProto::OK
                && ev->Get()->Record.GetGeneration() > initialHiveGeneration;
        });
        TBlockEvents<TEvTabletPipe::TEvClientConnected> newConnected(runtime, [&](const auto& ev) {
            return pipeState == ELocalNewHivePipeState::Connected
                && firstPipe && ev->GetRecipientRewrite() == registrar
                && ev->Get()->ClientId == firstPipe && ev->Get()->Status == NKikimrProto::OK
                && ev->Get()->Generation > initialHiveGeneration;
        });

        RebootTablet(runtime, hiveTablet, sender);
        waitFor("new Hive Ping and the controlled pipe state", [&] {
            if (newPing.empty()) {
                return false;
            }
            switch (pipeState) {
            case ELocalNewHivePipeState::Retrying:
                return !oldRetry.empty();
            case ELocalNewHivePipeState::Connecting:
                return !newConnectResult.empty();
            case ELocalNewHivePipeState::Connected:
                return !newConnected.empty();
            }
            return false;
        }, TDuration::Seconds(10));
        const TActorId newHive = newPing.front()->Sender;
        const auto currentPing = newPing.front()->Get()->Record;
        UNIT_ASSERT_UNEQUAL(initialHive, newHive);
        rejectConnect.Remove();
        capturePipe.Remove();

        ui32 closedFirstPipe = 0;
        ui32 additionalRegistrations = 0;
        TActorId synchronizingPipe;
        auto preservePipe = runtime.AddObserver<IEventHandle>([&](auto& ev) {
            if (ev->Sender != registrar) {
                return;
            }
            if (ev->GetTypeRewrite() == TEvents::TEvPoisonPill::EventType
                    && ev->GetRecipientRewrite() == firstPipe) {
                ++closedFirstPipe;
            }
            if (ev->GetTypeRewrite() == TEvTabletPipe::EvSend) {
                additionalRegistrations += ev->Type == TEvLocal::EvRegisterNode;
                if (ev->Type == TEvLocal::EvSyncTablets) {
                    synchronizingPipe = ev->GetRecipientRewrite();
                }
            }
        });

        ui32 readyStatuses = 0;
        ui32 outdatedStatuses = 0;
        auto status = runtime.AddObserver<TEvLocal::TEvStatus>([&](auto& ev) {
            if (ev->Sender == registrar && ev->GetRecipientRewrite() == newHive
                    && ev->Get()->Record.GetStatus() == TEvLocal::TEvStatus::StatusOk) {
                ++readyStatuses;
            }
            if (ev->Sender == registrar && ev->GetRecipientRewrite() == initialHive
                    && ev->Get()->Record.GetStatus() == TEvLocal::TEvStatus::StatusOutdated) {
                ++outdatedStatuses;
            }
        });
        newPing.Stop().Unblock();
        if (pipeState != ELocalNewHivePipeState::Retrying) {
            // The pipe has already reached the new Hive. Processing its Ping
            // must preserve that handshake, even before the owner notification.
            runtime.SimulateSleep(TDuration::MilliSeconds(10));
            UNIT_ASSERT_VALUES_EQUAL_C(closedFirstPipe, 0, "new Hive Ping closed its in-progress pipe");
            UNIT_ASSERT_VALUES_EQUAL_C(additionalRegistrations, 0, "new Hive Ping created a replacement pipe");
            newConnectResult.Stop().Unblock();
            newConnected.Stop().Unblock();
        }
        waitFor("registrar available to new Hive before releasing the old retry", [&] {
            return readyStatuses > 0;
        }, TDuration::Seconds(1));
        if (pipeState == ELocalNewHivePipeState::Retrying) {
            UNIT_ASSERT(!oldRetry.empty());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(closedFirstPipe, 0);
            UNIT_ASSERT_VALUES_EQUAL(additionalRegistrations, 0);
            UNIT_ASSERT_VALUES_EQUAL(synchronizingPipe, firstPipe);
        }
        preservePipe.Remove();

        // The new Hive must have reconciled the surviving tablet, preserving its
        // running instance rather than requiring an unrelated retry to finish.
        UNIT_ASSERT_VALUES_EQUAL(runningGeneration(), originalTabletGeneration);

        ui32 registrations = 0;
        ui32 synchronizations = 0;
        auto protocol = runtime.AddObserver<IEventHandle>([&](auto& ev) {
            if (ev->Sender == registrar && ev->GetTypeRewrite() == TEvTabletPipe::EvSend) {
                registrations += ev->Type == TEvLocal::EvRegisterNode;
                synchronizations += ev->Type == TEvLocal::EvSyncTablets;
            }
        });
        auto replayPing = [&](const TActorId& hive, const NKikimrLocal::TEvPing& record) {
            auto ping = MakeHolder<TEvLocal::TEvPing>();
            ping->Record.CopyFrom(record);
            runtime.Send(new IEventHandle(registrar, hive, ping.Release()));
        };

        // A genuine earlier Ping may arrive late. Its recorded sender and
        // generation must be rejected without disturbing the new connection.
        replayPing(initialHive, initialPing);
        waitFor("outdated reply to the former Hive", [&] {
            return outdatedStatuses == 1;
        }, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(registrations, 0);
        UNIT_ASSERT_VALUES_EQUAL(synchronizations, 0);
        UNIT_ASSERT_VALUES_EQUAL(runningGeneration(), originalTabletGeneration);

        // Repeating the actual new Hive's Ping remains a status refresh, not a
        // reason to recreate a healthy pipe or replay the tablet synchronization.
        const auto readyBeforeDuplicate = readyStatuses;
        replayPing(newHive, currentPing);
        waitFor("status refresh after the duplicate current Ping", [&] {
            return readyStatuses > readyBeforeDuplicate;
        }, TDuration::Seconds(1));
        runtime.SimulateSleep(TDuration::MilliSeconds(10));
        UNIT_ASSERT_VALUES_EQUAL(registrations, 0);
        UNIT_ASSERT_VALUES_EQUAL(synchronizations, 0);
        UNIT_ASSERT_VALUES_EQUAL(runningGeneration(), originalTabletGeneration);
        holdOldRetry.Remove();
        while (!oldRetry.empty()) {
            runtime.Send(oldRetry.front().Release(), 0, true);
            oldRetry.pop_front();
        }
    }

    Y_UNIT_TEST(TestLocalReconnectsToNewHiveBeforeOldPipeRetry) {
        TestLocalNewHiveGeneration(ELocalNewHivePipeState::Retrying);
    }

    Y_UNIT_TEST(TestLocalKeepsPipeConnectingToNewHive) {
        TestLocalNewHiveGeneration(ELocalNewHivePipeState::Connecting);
    }

    Y_UNIT_TEST(TestLocalKeepsPipeConnectedToNewHiveBeforeNotification) {
        TestLocalNewHiveGeneration(ELocalNewHivePipeState::Connected);
    }

    Y_UNIT_TEST(TestLocalNewHivePingInvalidatesOldBootBeforePipeNotification) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        auto waitFor = [&](const TString& description, auto&& condition) {
            const TInstant deadline = runtime.GetCurrentTime() + TDuration::Seconds(10);
            while (!condition() && runtime.GetCurrentTime() < deadline) {
                runtime.SimulateSleep(Min(TDuration::MilliSeconds(10), deadline - runtime.GetCurrentTime()));
            }
            UNIT_ASSERT_C(condition(), description);
        };
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor();
        ui32 initialHiveGeneration = 0;
        TActorId initialHive;
        auto firstPing = runtime.AddObserver<TEvLocal::TEvPing>([&](auto& ev) {
            if (ev->Get()->Record.GetHiveId() == hiveTablet) {
                initialHiveGeneration = ev->Get()->Record.GetHiveGeneration();
                initialHive = ev->Sender;
            }
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        const ui64 onlineTabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, onlineTabletId, 0);
        UNIT_ASSERT(initialHiveGeneration > 0);
        firstPing.Remove();
        const TActorId registrar = runtime.GetLocalServiceId(
            MakeLocalRegistrarID(runtime.GetNodeId(0), hiveTablet), 0);
        auto runningGeneration = [&]() {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(onlineTabletId, false));
            TAutoPtr<IEventHandle> handle;
            const auto* info = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(info->Record.TabletsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(info->Record.GetTablets(0).GetVolatileState()),
                static_cast<ui32>(NKikimrHive::TABLET_VOLATILE_STATE_RUNNING));
            return info->Record.GetTablets(0).GetGeneration();
        };
        const auto originalGeneration = runningGeneration();

        ui64 pendingTabletId = 0;
        auto identifyPendingBoot = runtime.AddObserver<TEvLocal::TEvBootTablet>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == registrar && ev->Sender == initialHive
                    && ev->Get()->Record.GetInfo().GetTabletID() != onlineTabletId) {
                pendingTabletId = ev->Get()->Record.GetInfo().GetTabletID();
            }
        });
        TBlockEvents<TEvTablet::TEvReady> oldReady(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == registrar && ev->Get()->TabletID == pendingTabletId;
        });
        const ui64 requestedTabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100501, TTabletTypes::Dummy, BINDED_CHANNELS), 0, false);
        waitFor("the second tablet is booting with its real Ready held", [&] { return !oldReady.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(pendingTabletId, requestedTabletId);
        const TActorId oldBootActor = oldReady.front()->Sender;
        identifyPendingBoot.Remove();

        // The pipe can die before Local sees its notification. Keep Local's
        // previous connected state until after the new Hive's Ping is handled.
        TBlockEvents<TEvTabletPipe::TEvClientDestroyed> oldDestroyed(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == registrar && ev->Get()->TabletId == hiveTablet;
        });
        TBlockEvents<TEvLocal::TEvPing> newPing(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == registrar && ev->Get()->Record.GetHiveId() == hiveTablet
                && ev->Get()->Record.GetHiveGeneration() > initialHiveGeneration;
        });
        // A replacement boot must not independently remove the old attempt
        // and mask whether Ping itself invalidates Local's in-boot state.
        TBlockEvents<TEvLocal::TEvBootTablet> replacementBoot(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == registrar && ev->Sender != initialHive
                && ev->Get()->Record.GetInfo().GetTabletID() == pendingTabletId;
        });
        ui32 poisonedOldBoot = 0;
        auto poison = runtime.AddObserver<TEvents::TEvPoisonPill>([&](auto& ev) {
            if (ev->Sender == registrar && ev->GetRecipientRewrite() == oldBootActor) {
                ++poisonedOldBoot;
            }
        });

        RebootTablet(runtime, hiveTablet, sender);
        waitFor("new Hive Ping before the old pipe notification", [&] {
            return !newPing.empty() && !oldDestroyed.empty();
        });
        const TActorId newHive = newPing.front()->Sender;
        std::vector<NKikimrLocal::TEvSyncTablets> syncs;
        auto sync = runtime.AddObserver<TEvLocal::TEvSyncTablets>([&](auto& ev) {
            if (ev->Sender == registrar && ev->GetRecipientRewrite() == newHive) {
                syncs.emplace_back(ev->Get()->Record);
            }
        });
        ui32 readyStatuses = 0;
        auto status = runtime.AddObserver<TEvLocal::TEvStatus>([&](auto& ev) {
            if (ev->Sender == registrar && ev->GetRecipientRewrite() == newHive
                    && ev->Get()->Record.GetStatus() == TEvLocal::TEvStatus::StatusOk) {
                ++readyStatuses;
            }
        });

        newPing.Stop().Unblock();
        waitFor("new Hive Ping invalidates the old boot before pipe notification", [&] {
            return poisonedOldBoot > 0;
        });
        UNIT_ASSERT(!oldDestroyed.empty());
        oldDestroyed.Stop().Unblock();
        waitFor("the new Hive receives Local's cleaned synchronization", [&] {
            return !syncs.empty() && readyStatuses > 0;
        });
        for (const auto& record : syncs) {
            for (const auto& tablet : record.GetInbootTablets()) {
                UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletId(), pendingTabletId);
            }
            for (const auto& tablet : record.GetOnlineTablets()) {
                UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletId(), pendingTabletId);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(runningGeneration(), originalGeneration);
    }

    Y_UNIT_TEST(TestLimitedNodeList) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // Kill local on node 1
        SendKillLocal(runtime, 1);
        // Create the tablet
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.AddAllowedNodeIDs(runtime.GetNodeId(1));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);
        // Make sure the tablet is down
        MakeSureTabletIsDown(runtime, tabletId, 0);
        // Re-create the local on node 1
        CreateLocal(runtime, 1);
        // Make sure the tablet is created OK on node 1
        MakeSureTabletIsUp(runtime, tabletId, 1);
    }

    Y_UNIT_TEST(TestCreateTabletAndReassignGroups) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        SendReassignTablet(runtime, hiveTablet, tabletId);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestCreateTabletWithWrongSPoolsAndReassignGroupsFailButDeletionIsOk) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TChannelsBindings channlesBinds = {GetDefaultChannelBind("NoExistStoragePool"),
                                           GetDefaultChannelBind("NoExistStoragePool")};
        auto ev = new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, channlesBinds);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, THolder(ev), 0, false);

        MakeSureTabletIsDown(runtime, tabletId, 0);

        SendReassignTablet(runtime, hiveTablet, tabletId);

        /*{
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvBlobStorage::EvControllerSelectGroupsResult));
            runtime.DispatchEvents(options);
        }*/

        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        MakeSureTheTabletIsDeleted(runtime, hiveTablet, tabletId);
    }

    Y_UNIT_TEST(TestCreateTabletAndReassignGroups3) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        SendReassignTablet(runtime, hiveTablet, tabletId);
        SendReassignTablet(runtime, hiveTablet, tabletId);
        SendReassignTablet(runtime, hiveTablet, tabletId);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        {
            TDispatchOptions options;
            //options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvBlobStorage::EvControllerSelectGroups));
            runtime.DispatchEvents(options);
        }
    }

    Y_UNIT_TEST(TestCreateTabletAndMixedReassignGroups3) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        TActorId sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
            .TabletId = tabletId,
            .ReturnChannelHistory = true,
        }));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        std::unordered_set<ui32> tabletGroups;
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            for (const NKikimrHive::TTabletChannelInfo& channel : tablet.GetTabletChannels()) {
                for (const NKikimrHive::TTabletChannelGenInfo& history : channel.GetHistory()) {
                    tabletGroups.insert(history.GetGroup());
                }
            }
        }

        auto updateDiskStatus = MakeHolder<TEvBlobStorage::TEvControllerUpdateDiskStatus>();

        for (ui32 groupId = 0x80000000; groupId < 0x8000000a; ++groupId) {
            NKikimrBlobStorage::TVDiskMetrics* vdiskMetrics = updateDiskStatus->Record.AddVDisksMetrics();

            vdiskMetrics->MutableVDiskId()->SetGroupID(groupId);
            vdiskMetrics->MutableVDiskId()->SetGroupGeneration(1);
            vdiskMetrics->MutableVDiskId()->SetRing(0);
            vdiskMetrics->MutableVDiskId()->SetDomain(0);
            vdiskMetrics->MutableVDiskId()->SetVDisk(0);

            if (tabletGroups.contains(groupId)) {
                vdiskMetrics->SetNormalizedOccupancy(1.0);
            } else {
                vdiskMetrics->SetNormalizedOccupancy(0.8);
            }
        }

        runtime.SendToPipe(MakeBSControllerID(), sender, updateDiskStatus.Release(), 0, GetPipeConfigWithRetries());

        SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);
        }
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TChannelsBindings newBindings = BINDED_CHANNELS;
        newBindings.push_back(GetChannelBind(STORAGE_POOL + "3")); // add one more channel

        // re-create tablet to apply new channel bindings
        SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, newBindings), 0, true);

        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestReassignGroupsWithRecreateTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime,
                                             hiveTablet,
                                             testerTablet,
                                             MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS),
                                             0,
                                             true);

        MakeSureTabletIsUp(runtime, tabletId, 0);

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvLookupChannelInfo(tabletId));
        TAutoPtr<IEventHandle> handle1;
        TEvHive::TEvChannelInfo* channelInfo1 = runtime.GrabEdgeEventRethrow<TEvHive::TEvChannelInfo>(handle1);
        TVector<ui32> channels = {1, 2};

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvInvalidateStoragePools(), 0, GetPipeConfigWithRetries());

        SendReassignTablet(runtime, hiveTablet, tabletId, channels);

        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvBlobStorage::EvControllerSelectGroups));
            runtime.DispatchEvents(options);
        }

        tabletId = SendCreateTestTablet(runtime,
                                        hiveTablet,
                                        testerTablet,
                                        MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS),
                                        0,
                                        true,
                                        NKikimrProto::OK);

        MakeSureTabletIsUp(runtime, tabletId, 0);

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvLookupChannelInfo(tabletId));
        TAutoPtr<IEventHandle> handle2;
        TEvHive::TEvChannelInfo* channelInfo2 = runtime.GrabEdgeEventRethrow<TEvHive::TEvChannelInfo>(handle2);
        UNIT_ASSERT_VALUES_EQUAL(channelInfo1->Record.ChannelInfoSize(), channelInfo2->Record.ChannelInfoSize());
        int size = channelInfo1->Record.ChannelInfoSize();
        for (int channel = 0; channel < size; ++channel) {
            if (std::find(channels.begin(), channels.end(), channel) != channels.end())
                continue;
            const auto& history1 = channelInfo1->Record.GetChannelInfo(channel).GetHistory();
            const auto& history2 = channelInfo2->Record.GetChannelInfo(channel).GetHistory();
            UNIT_ASSERT_VALUES_EQUAL_C(history1.size(), history2.size(), "For channel " << channel);
        }
    }

    Y_UNIT_TEST(TestCreateTabletAndReassignGroupsWithReboots) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 bsControllerTablet = MakeBSControllerID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        THiveInitialEventsFilter initialEventsFilter;

        RunTestWithReboots({hiveTablet, bsControllerTablet, testerTablet}, [&]() {
            return initialEventsFilter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime;
            Setup(runtime, true);
            setup(runtime);
            TActorId sender = runtime.AllocateEdgeActor();

            CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);

            ui64 tabletId = 0;
            TTabletTypes::EType tabletType = TTabletTypes::Dummy;

            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            UNIT_ASSERT(createTabletReply);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetStatus(), NKikimrProto::OK,
                (ui32)createTabletReply->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
            UNIT_ASSERT_EQUAL_C(createTabletReply->Record.GetOwner(), testerTablet,
                createTabletReply->Record.GetOwner() << " != " << testerTablet);
            tabletId = createTabletReply->Record.GetTabletID();

            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvReassignTablet(tabletId), 0, GetPipeConfigWithRetries());

            activeZone = true;
            {
                bool allowIncompleteResult = (dispatchName != INITIAL_TEST_DISPATCH_NAME);
                try {
                    TAutoPtr<IEventHandle> handle;
                    auto tabletCreationResult = runtime.GrabEdgeEventRethrow<TEvHive::TEvTabletCreationResult>(handle);
                    UNIT_ASSERT(tabletCreationResult);
                    UNIT_ASSERT_EQUAL_C(tabletCreationResult->Record.GetStatus(), NKikimrProto::OK,
                        (ui32)tabletCreationResult->Record.GetStatus() << " != " << (ui32)NKikimrProto::OK);
                    UNIT_ASSERT_EQUAL_C(tabletCreationResult->Record.GetTabletID(), tabletId,
                        tabletCreationResult->Record.GetTabletID() << " != " << tabletId);
                } catch (TEmptyEventQueueException&) {
                    Ctest << "Event queue is empty at dispatch " << dispatchName << "\n";
                    if (!allowIncompleteResult)
                        throw;
                }
            }
            activeZone = false;
        });
    }

    Y_UNIT_TEST(TestReassignUseRelativeSpace) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 5);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId sender = runtime.AllocateEdgeActor();
        std::unordered_set<ui32> unusedGroups;
        auto getGroup = [&runtime, sender, hiveTablet](ui64 tabletId) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
                .TabletId = tabletId,
                .ReturnChannelHistory = true,
            }));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

            const auto& tablet = response->Record.GetTablets().Get(0);
            const auto& channel = tablet.GetTabletChannels().Get(0);
            const auto& history = channel.GetHistory();
            return history.Get(history.size() - 1).GetGroup();
        };

        {
            THolder<TEvBlobStorage::TEvControllerSelectGroups> selectGroups = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
            NKikimrBlobStorage::TEvControllerSelectGroups& record = selectGroups->Record;
            record.SetReturnAllMatchingGroups(true);
            record.AddGroupParameters()->MutableStoragePoolSpecifier()->SetName("def1");
            runtime.SendToPipe(MakeBSControllerID(), sender, selectGroups.Release());
            TAutoPtr<IEventHandle> handle;
            TEvBlobStorage::TEvControllerSelectGroupsResult* response = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerSelectGroupsResult>(handle);
            for (const auto& matchingGroups : response->Record.GetMatchingGroups()) {
                for (const auto& group : matchingGroups.GetGroups()) {
                    unusedGroups.insert(group.GetGroupID());
                }
            }
        }

        auto getFreshGroup = [&unusedGroups]() {
            UNIT_ASSERT(!unusedGroups.empty());
            ui32 group = *unusedGroups.begin();
            unusedGroups.erase(unusedGroups.begin());
            return group;
        };

        ui32 initialGroup = getGroup(tabletId);
        unusedGroups.erase(initialGroup);
        ui32 badGroup = getFreshGroup();
        ui32 goodGroup = getFreshGroup();
        Ctest << "Tablet is now in group " << initialGroup << ", should later move to " << goodGroup << Endl;

        struct TTestGroupInfo {
            ui32 Id;
            double Occupancy;
        };

        auto groupMetricsExchange = MakeHolder<TEvBlobStorage::TEvControllerGroupMetricsExchange>();
        std::vector<TTestGroupInfo> groups = {{initialGroup, 0.9},
                                              {badGroup, 0.91},
                                              {goodGroup, 0.89}};
        for (const auto& group : groups) {
            NKikimrBlobStorage::TGroupMetrics* metrics = groupMetricsExchange->Record.AddGroupMetrics();

            metrics->SetGroupId(group.Id);
            metrics->MutableGroupParameters()->SetGroupID(group.Id);
            metrics->MutableGroupParameters()->SetStoragePoolName("def1");
            metrics->MutableGroupParameters()->MutableCurrentResources()->SetOccupancy(group.Occupancy);
            // If assured space is not set, usage is always set to 1
            metrics->MutableGroupParameters()->MutableAssuredResources()->SetSpace(100000);
        }

        runtime.SendToPipe(MakeBSControllerID(), sender, groupMetricsExchange.Release(), 0, GetPipeConfigWithRetries());
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvBlobStorage::EvControllerGroupMetricsExchange));
            runtime.DispatchEvents(options);
        }

        SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.push_back(TDispatchOptions::TFinalEventCondition(TEvTablet::EvBoot));
            runtime.DispatchEvents(options);
        }
        MakeSureTabletIsUp(runtime, tabletId, 0);
        UNIT_ASSERT_VALUES_EQUAL(getGroup(tabletId), goodGroup);
    }

    Y_UNIT_TEST(TestSpaceReassignTooSoonAfterHiveRestart) {
        // After a Hive restart every tablet left in GroupAssignment state is reassigned by a single
        // reassign actor, one tablet at a time. That actor waits for a notification per tablet, so a
        // reassign that is silently dropped (here - a space reassign rejected as "too soon") used to
        // block the whole queue and leave the remaining tablets in GroupAssignment forever.
        static constexpr ui64 NUM_TABLETS = 3;
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            // every reassign following the first one is "too soon"
            app.HiveConfig.SetMinPeriodBetweenReassign(3600);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
                MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
            tablets.push_back(tabletId);
        }

        TActorId sender = runtime.AllocateEdgeActor();
        auto getTabletInfo = [&runtime, sender, hiveTablet](ui64 tabletId) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
                .TabletId = tabletId,
                .ReturnChannelHistory = true,
            }));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
            return response->Record.GetTablets(0);
        };

        // The first space reassign goes through and becomes the "last change" every following
        // space reassign of these tablets is compared against.
        for (ui64 tabletId : tablets) {
            SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
        }
        runtime.SimulateSleep(TDuration::Seconds(1));
        for (ui64 tabletId : tablets) {
            const auto tablet = getTabletInfo(tabletId);
            UNIT_ASSERT_VALUES_EQUAL_C(tablet.GetState(), static_cast<ui32>(NHive::ETabletState::ReadyToWork), tabletId);
            UNIT_ASSERT_VALUES_EQUAL_C(tablet.GetTabletChannels(0).GetHistory().size(), 2, tabletId);
        }

        {
            // Hold group assignment back, so that the tablets are still in GroupAssignment state
            // by the time Hive restarts.
            TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> blockGroups(runtime);
            for (ui64 tabletId : tablets) {
                SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
            }
            runtime.SimulateSleep(TDuration::Seconds(1));
            for (ui64 tabletId : tablets) {
                UNIT_ASSERT_VALUES_EQUAL_C(getTabletInfo(tabletId).GetState(),
                    static_cast<ui32>(NHive::ETabletState::GroupAssignment), tabletId);
            }
            blockGroups.Stop(); // the blocked results are dropped, Hive is about to die anyway
        }

        runtime.Register(CreateTabletKiller(hiveTablet));
        runtime.SimulateSleep(TDuration::Seconds(10));

        for (ui64 tabletId : tablets) {
            const auto tablet = getTabletInfo(tabletId);
            // every reassign is rejected as "too soon", so no tablet gets a new group ...
            UNIT_ASSERT_VALUES_EQUAL_C(tablet.GetTabletChannels(0).GetHistory().size(), 2, tabletId);
            // ... but every tablet must still leave GroupAssignment
            UNIT_ASSERT_VALUES_EQUAL_C(tablet.GetState(), static_cast<ui32>(NHive::ETabletState::ReadyToWork), tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
    }

    Y_UNIT_TEST(TestTabletDeathDuringUnchangedReassign) {
        // A tablet that dies while in GroupAssignment state must be restarted,
        // even if the reassign ends up not changing any groups
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            // every reassign following the first one is "too soon"
            app.HiveConfig.SetMinPeriodBetweenReassign(3600);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // The first space reassign goes through and becomes the "last change"
        SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
        runtime.SimulateSleep(TDuration::Seconds(1));
        MakeSureTabletIsUp(runtime, tabletId, 0);

        bool tabletDeathReported = false;
        auto statusObserver = runtime.AddObserver<TEvLocal::TEvTabletStatus>([&](auto&& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTabletID() == tabletId && record.GetStatus() != TEvLocal::TEvTabletStatus::StatusOk) {
                tabletDeathReported = true;
            }
        });

        {
            // Hold group assignment back, so that the tablet dies in GroupAssignment state
            TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> blockGroups(runtime);
            SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
            runtime.WaitFor("select groups result", [&] { return !blockGroups.empty(); });

            runtime.Register(CreateTabletKiller(tabletId));
            runtime.WaitFor("tablet death report", [&] { return tabletDeathReported; });
            runtime.SimulateSleep(TDuration::MilliSeconds(100));

            // the reassign is rejected as "too soon", so no groups are changed
            blockGroups.Stop().Unblock();
        }
        runtime.SimulateSleep(TDuration::Seconds(1));

        TActorId sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
            .TabletId = tabletId,
            .ReturnChannelHistory = true,
        }));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
        const auto& tablet = response->Record.GetTablets(0);
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetTabletChannels(0).GetHistory().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetState(), static_cast<ui32>(NHive::ETabletState::ReadyToWork));

        WaitForTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestBootQueueDuringUnchangedReassign) {
        // A tablet that is processed by the boot queue while in GroupAssignment state must be booted,
        // even if the reassign ends up not changing any groups
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            // every reassign following the first one is "too soon"
            app.HiveConfig.SetMinPeriodBetweenReassign(3600);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // The first space reassign goes through and becomes the "last change"
        SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
        runtime.SimulateSleep(TDuration::Seconds(1));
        MakeSureTabletIsUp(runtime, tabletId, 0);

        bool tabletDeathReported = false;
        auto statusObserver = runtime.AddObserver<TEvLocal::TEvTabletStatus>([&](auto&& ev) {
            const auto& record = ev->Get()->Record;
            if (record.GetTabletID() == tabletId && record.GetStatus() != TEvLocal::TEvTabletStatus::StatusOk) {
                tabletDeathReported = true;
            }
        });

        {
            // Hold the boot queue back, so that the tablet stays there after its death
            TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue> blockBootQueue(runtime);
            runtime.Register(CreateTabletKiller(tabletId));
            runtime.WaitFor("tablet death report", [&] { return tabletDeathReported; });
            runtime.WaitFor("boot queue processing", [&] { return !blockBootQueue.empty(); });

            // Hold group assignment back, so that the boot queue is processed in GroupAssignment state
            TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> blockGroups(runtime);
            SendReassignTabletSpace(runtime, hiveTablet, tabletId, {}, 0);
            runtime.WaitFor("select groups result", [&] { return !blockGroups.empty(); });

            blockBootQueue.Stop().Unblock();
            runtime.SimulateSleep(TDuration::MilliSeconds(100));

            // the reassign is rejected as "too soon", so no groups are changed
            blockGroups.Stop().Unblock();
        }
        runtime.SimulateSleep(TDuration::Seconds(1));

        TActorId sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
            .TabletId = tabletId,
            .ReturnChannelHistory = true,
        }));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
        const auto& tablet = response->Record.GetTablets(0);
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetTabletChannels(0).GetHistory().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetState(), static_cast<ui32>(NHive::ETabletState::ReadyToWork));

        WaitForTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestAsyncReassign) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 5);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        const TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        const TActorId sender = runtime.AllocateEdgeActor();
        auto getTabletInfo = [&runtime, sender, hiveTablet](ui64 tabletId) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
                .TabletId = tabletId,
                .ReturnChannelHistory = true,
            }));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

            return response->Record.GetTablets().Get(0);
        };

        const TVector<ui32> channels = {0};
        const TVector<ui32> forcedGroups;
        SendReassignTablet(runtime, hiveTablet, tabletId, channels, forcedGroups, /*async*/ true);

        const auto oldTabletInfo = getTabletInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(oldTabletInfo.GetTabletChannels(0).GetHistory().size(), 1);

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvDrainNode(oldTabletInfo.GetNodeID()));

        {
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle);
        }
        const auto newTabletInfo = getTabletInfo(tabletId);
        Cerr << newTabletInfo.ShortDebugString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL(newTabletInfo.GetTabletChannels(0).GetHistory().size(), 2);
    }

    Y_UNIT_TEST(TestAsyncReassignForExternalTablet) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 5);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(
            runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
            &CreateDefaultHive);

        const TTabletTypes::EType tabletType = TTabletTypes::Dummy;

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(
            testerTablet, 0, tabletType, BINDED_CHANNELS));
        ev->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        const ui64 tabletId = SendCreateTestTablet(
            runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        const TActorId sender = runtime.AllocateEdgeActor();
        const auto getTabletInfo = [&runtime, sender, hiveTablet](ui64 tabletId) {
            runtime.SendToPipe(hiveTablet, sender,
                            new TEvHive::TEvRequestHiveInfo({
                                .TabletId = tabletId,
                                .ReturnChannelHistory = true,
                            }));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo *response =
                runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

            return response->Record.GetTablets().Get(0);
        };

        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvInitiateTabletExternalBoot(tabletId));

            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<TEvLocal::TEvBootTablet>(handle, TDuration::Seconds(1));
            UNIT_ASSERT(result);
        }
        {
            const auto tabletInfo = getTabletInfo(tabletId);
            UNIT_ASSERT_VALUES_EQUAL(
                tabletInfo.GetTabletChannels(0).GetHistory().size(), 1);
        }

        const TVector<ui32> channels = {0};
        const TVector<ui32> forcedGroups;
        SendReassignTablet(runtime, hiveTablet, tabletId, channels, forcedGroups,
                            /*async*/ true);
        runtime.DispatchEvents();

        {
            while (1) {
                runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvInitiateTabletExternalBoot(tabletId));

                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEventsRethrow<TEvHive::TEvBootTabletReply, TEvLocal::TEvBootTablet>(handle, TDuration::Seconds(1));
                if (handle->GetTypeRewrite() == TEvLocal::TEvBootTablet::EventType) {
                    break;
                }
            }
        }
        {
            const auto tabletInfo = getTabletInfo(tabletId);
            Cerr << tabletInfo.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(
                tabletInfo.GetTabletChannels(0).GetHistory().size(), 2);
        }

        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvInitiateTabletExternalBoot(tabletId));

            TAutoPtr<IEventHandle> handle;
            auto* result = runtime.GrabEdgeEvent<TEvLocal::TEvBootTablet>(handle, TDuration::Seconds(1));
            UNIT_ASSERT(result);
        }
        {
            const auto tabletInfo = getTabletInfo(tabletId);
            Cerr << tabletInfo.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(
                tabletInfo.GetTabletChannels(0).GetHistory().size(), 2);
        }
    }

    Y_UNIT_TEST(TestDeleteTabletError) {
        static constexpr ui64 NUM_TABLETS = 4;
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxDeleteTabletInProgress(1);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        auto bootstrapper = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        runtime.EnableScheduleForActor(bootstrapper);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS), 0, true);
            tablets.push_back(tabletId);
        }

        ui64 deleteCount = 0;
        ui64 blockCount = 0;
        auto deleteCounter = runtime.AddObserver<TEvTabletBase::TEvDeleteTabletResult>([&](auto&&) { ++deleteCount; });
        auto blockObserver = runtime.AddObserver<TEvBlobStorage::TEvBlockResult>([&](auto&& ev) {
            if (blockCount++ % 10 == 0) {
                ev->Get()->Status = NKikimrProto::ERROR;
            }
        });

        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 100500 + i, 0));
        }

        runtime.WaitFor("everything is deleted", [&] { return deleteCount == NUM_TABLETS; }, TDuration::Minutes(1));

        UNIT_ASSERT_VALUES_EQUAL(deleteCount, NUM_TABLETS);
    }

    Y_UNIT_TEST(TestDeleteTabletWithRestartAndRetry) {
        static constexpr ui64 NUM_TABLETS = 3;
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxDeleteTabletInProgress(1);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        auto bootstrapper = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        runtime.EnableScheduleForActor(bootstrapper);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS), 0, true);
            tablets.push_back(tabletId);
        }

        ui64 deleteCount = 0;
        auto deleteCounter = runtime.AddObserver<TEvTabletBase::TEvDeleteTabletResult>([&](auto&&) { ++deleteCount; });

        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 100500 + i, 0), 0, std::nullopt);
        }

        runtime.Register(CreateTabletKiller(hiveTablet));

        for (int iter = 0; iter < 10; ++iter) {
            for (ui64 i = 0; i < NUM_TABLETS; ++i) {
                SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 100500 + i, 0), 0, std::nullopt);
            }
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            if (deleteCount == NUM_TABLETS) {
                break;
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(deleteCount, NUM_TABLETS);
    }

    Y_UNIT_TEST(TestStorageBalancer) {
        static constexpr ui64 NUM_TABLETS = 4;
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetMinPeriodBetweenReassign(0);
            app.HiveConfig.SetStorageInfoRefreshFrequency(200);
            app.HiveConfig.SetMinStorageScatterToBalance(0.5);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        auto syncReassign = runtime.AddObserver<TEvHive::TEvReassignTablet>([] (auto&& ev) { ev->Get()->Record.SetAsync(false); });

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
        ui64 tabletBase = tablets.front();

        TActorId sender = runtime.AllocateEdgeActor();
        auto getGroup = [&runtime, sender, hiveTablet](ui64 tabletId) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
                .TabletId = tabletId,
                .ReturnChannelHistory = true,
            }));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

            const auto& tablet = response->Record.GetTablets().Get(0);
            const auto& channel = tablet.GetTabletChannels().Get(0);
            const auto& history = channel.GetHistory();
            return history.Get(history.size() - 1).GetGroup();
        };

        std::unordered_map<ui64, std::vector<ui64>> groupToTablets;
        for (auto tablet : tablets) {
            groupToTablets[getGroup(tablet)].push_back(tablet);
        }
        ui64 tabletA;
        ui64 tabletB;
        for (const auto& [group, tablets] : groupToTablets) {
            if (tablets.size() >= 2) {
                tabletA = tablets[0];
                tabletB = tablets[1];
            }
        }

        // If assured space is not set, usage is always set to 1
        auto updateDiskStatus = MakeHolder<TEvBlobStorage::TEvControllerUpdateDiskStatus>();

        for (ui32 groupId = 0x80000000; groupId < 0x8000000a; ++groupId) {
            NKikimrBlobStorage::TVDiskMetrics* vdiskMetrics = updateDiskStatus->Record.AddVDisksMetrics();

            vdiskMetrics->MutableVDiskId()->SetGroupID(groupId);
            vdiskMetrics->MutableVDiskId()->SetGroupGeneration(1);
            vdiskMetrics->MutableVDiskId()->SetRing(0);
            vdiskMetrics->MutableVDiskId()->SetDomain(0);
            vdiskMetrics->MutableVDiskId()->SetVDisk(0);
            vdiskMetrics->SetAvailableSize(30'000'000);

        }

        runtime.SendToPipe(MakeBSControllerID(), sender, updateDiskStatus.Release(), 0, GetPipeConfigWithRetries());

        TChannelsBindings channels = BINDED_CHANNELS;
        channels[0].SetSize(500'000'000);
        for (auto tablet : {tabletA, tabletB}) {
            TAutoPtr<TEvHive::TEvCreateTablet> updateTablet(new TEvHive::TEvCreateTablet(testerTablet, 100500 + (tablet - tabletBase), tabletType, channels));
            SendCreateTestTablet(runtime, hiveTablet, testerTablet, updateTablet, 0, true);
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvStorageBalancerOut);
            runtime.DispatchEvents(options, TDuration::Minutes(1));
        }

        UNIT_ASSERT_VALUES_UNEQUAL(getGroup(tabletA), getGroup(tabletB));
    }

    Y_UNIT_TEST(TestStorageBalancerDeleteTablet) {
        static constexpr ui64 NUM_TABLETS = 3;
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMinPeriodBetweenReassign(0);
            app.HiveConfig.SetStorageInfoRefreshFrequency(200);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        TActorId sender = runtime.AllocateEdgeActor();

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> block(runtime);

        runtime.SendToPipe(hiveTablet, sender, new NHive::TEvPrivate::TEvStartStorageBalancer({.NumReassigns = NUM_TABLETS, .MaxInFlight = 1}), 0, GetPipeConfigWithRetries());

        while (block.empty()) {
            runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        }


        for (ui64 i = 0; i < NUM_TABLETS; ++i) {
            SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 100500 + i, 0), 0, std::nullopt);
        }

        block.Stop().Unblock();

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvStorageBalancerOut);
            runtime.DispatchEvents(options, TDuration::Minutes(1));
        }

    }

//    Y_UNIT_TEST(TestCreateTabletAndChangeProfiles) {
//        TTestBasicRuntime runtime(1, false);
//        Setup(runtime, true);
//        TActorId sender = runtime.AllocateEdgeActor();
//        CreatePDiskAndGroup(runtime, sender);
//        const ui64 hiveTablet = MakeDefaultHiveID();
//        const ui64 testerTablet = MakeTabletID(false, 1);
//        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

//        ui32 tabletType = 0;
//        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
//            new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, 0), 0, true);
//        MakeSureTabletIsUp(runtime, tabletId, 0);

//        { // setup channel profiles
//            TIntrusivePtr<TChannelProfiles> channelProfiles = new TChannelProfiles;
//            channelProfiles->Profiles.emplace_back();
//            TChannelProfiles::TProfile &profile = channelProfiles->Profiles.back();
//            for (ui32 channelIdx = 0; channelIdx < 4; ++channelIdx) {
//                profile.Channels.emplace_back(TBlobStorageGroupType::Erasure4Plus2Block, 0, NKikimrBlobStorage::TVDiskKind::Default);
//            }
//            runtime.GetAppData().ChannelProfiles = channelProfiles;
//        }

//        tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
//            new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, 0), 0, true);
//        MakeSureTabletIsUp(runtime, tabletId, 0);
//    }

    // FIXME: Hive does not pass this test.
    // Commented to remove noise from the unit-test logs
    /*
    Y_UNIT_TEST(topTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, 0), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        SendStopTablet(runtime, hiveTablet, tabletId, 0);
        MakeSureTabletIsDown(runtime, tabletId, 0);
    }
    */

    // FIXME: Hive does not pass this test.
    // Commented to remove noise from the unit-test logs
    /*
    Y_UNIT_TEST(TestStopAndRestartTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        TVector<ui64> tabletIds;
        TAutoPtr<ITabletScheduledEventsGuard> guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, sender);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, 0), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        SendStopTablet(runtime, hiveTablet, tabletId, 0);
        MakeSureTabletIsDown(runtime, tabletId, 0);
        ui64 tabletId2 = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, 0), 0, true, NKikimrProto::ALREADY);
        UNIT_ASSERT_C(tabletId2 == tabletId, tabletId2 << " != " << tabletId);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }
    */

    /*
    Y_UNIT_TEST(TestFailureNotification) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        TActorId senderA = runtime.AllocateEdgeActor();
        TAutoPtr<ITabletScheduledEventsGuard> guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, senderA);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // Kill local on node 1
        SendKillLocal(runtime, 1);
        // Create the tablet
        ui32 tabletType = 0;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, 0));
        TVector<ui32> allowedNodes;
        allowedNodes.push_back(runtime.GetNodeId(1));
        ev->SetStartupOptions(TEvHive::TEvCreateTablet::FlagLimitAllowedNodes, &allowedNodes, 0, 0);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, ev.Release(), 0);
        // Make sure the tablet is down
        MakeSureTabletIsDown(runtime, tabletId, 0);
        // Re-create the local on node 1
        CreateLocal(runtime, 1);
        // Make sure the tablet is created OK on node 1
        MakeSureTabletIsUp(runtime, tabletId, 1);
    }
    */

    Y_UNIT_TEST(TestLocalIgnoresObsoleteTabletNotifications) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TActorId oldTablet;
        TActorId local;
        auto readyObserver = runtime.AddObserver<TEvTablet::TEvReady>([&](auto& ev) {
            if (ev->Get()->TabletID != hiveTablet) {
                oldTablet = ev->Sender;
                local = ev->GetRecipientRewrite();
            }
        });
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        UNIT_ASSERT(oldTablet);
        UNIT_ASSERT(local);
        readyObserver.Remove();

        TBlockEvents<TEvTablet::TEvReady> blockReady(runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == tabletId && ev->Sender != oldTablet;
        });
        runtime.Send(new IEventHandle(oldTablet, runtime.AllocateEdgeActor(), new TEvents::TEvPoisonPill()));
        runtime.WaitFor("replacement tablet ready", [&] { return !blockReady.empty(); });
        const ui32 generation = blockReady.front()->Get()->Generation;
        UNIT_ASSERT(blockReady.front()->Sender != oldTablet);

        size_t statuses = 0;
        auto statusObserver = runtime.AddObserver<TEvLocal::TEvTabletStatus>([&](auto& ev) {
            if (ev->Get()->Record.GetTabletID() == tabletId) {
                ++statuses;
            }
        });
        auto sendObsoleteNotifications = [&] {
            // Use the current generation so only actor identity protects the
            // replacement, both while booting and after it becomes online.
            runtime.Send(new IEventHandle(local, oldTablet,
                new TEvTablet::TEvReady(tabletId, generation, TActorId())));
            runtime.Send(new IEventHandle(local, oldTablet,
                new TEvTablet::TEvTabletDead(tabletId, TEvTablet::TEvTabletDead::ReasonPill, generation)));
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
        };
        sendObsoleteNotifications();
        UNIT_ASSERT_VALUES_EQUAL(statuses, 0);

        blockReady.Stop().Unblock();
        runtime.WaitFor("replacement reported online", [&] { return statuses != 0; });
        UNIT_ASSERT_VALUES_EQUAL(statuses, 1);
        sendObsoleteNotifications();
        UNIT_ASSERT_VALUES_EQUAL(statuses, 1);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestFollowers) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(2);
        followerGroup->SetRequireDifferentNodes(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;

        MakeSureTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        MakeSureTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        MakeSureTabletIsUp(runtime, tabletId, 2, &pipeConfig);
    }

    Y_UNIT_TEST(TestFollowersReconfiguration) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        TActorId senderA = runtime.AllocateEdgeActor();
        //TAutoPtr<ITabletScheduledEventsGuard> guard = CreateTabletScheduledEventsGuard(tabletIds, runtime, senderA);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(2);
        followerGroup->SetRequireDifferentNodes(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 2, &pipeConfig);

        ev.Reset(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetFollowerCount(1);
        runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvTabletDead);
            runtime.DispatchEvents(options);
        }

        ev.Reset(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetFollowerCount(2);
        runtime.SendToPipe(hiveTablet, senderA, ev.Release(), 0, GetPipeConfigWithRetries());

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvTabletActive);
            runtime.DispatchEvents(options);
        }
    }

    void TestFollowerPromotion(bool killDuringPromotion) {
        constexpr int NODES = 3;
        TTestBasicRuntime runtime(NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            // Do not postpone the final leader boot in this test:
            // Gen 1. Initial boot
            // Gen 2. Blocked follower promotion
            // Gen 3. Direct leader reboot
            app.HiveConfig.SetTabletRestartsMaxCount(3);
        });

        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(2);
        followerGroup->SetAllowLeaderPromotion(true);

        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;
        std::array<bool, NODES> tabletRolesBefore = {};
        for (int i = 0; i < NODES; ++i) {
            MakeSureTabletIsUp(runtime, tabletId, i, &pipeConfig, &tabletRolesBefore[i]);
        }
        int leaders = std::accumulate(tabletRolesBefore.begin(), tabletRolesBefore.end(), 0, [](int a, bool b) -> int { return b ? a + 1 : a; });
        int leaderNode = std::find(tabletRolesBefore.begin(), tabletRolesBefore.end(), true) - tabletRolesBefore.begin();
        UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
        {
            TBlockEvents<TEvTablet::TEvPromoteToLeader> blockPromote(runtime);
            // killing leader
            SendKillLocal(runtime, leaderNode);

            while (blockPromote.empty()) {
                runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
            }

            if (killDuringPromotion) {
                NTabletPipe::TClientConfig poisonPipeConfig;
                poisonPipeConfig.ForceLocal = true;
                poisonPipeConfig.ForceFollower = true;

                for (int i = 0; i < NODES; ++i) {
                    if (i == leaderNode) {
                        continue;
                    }

                    TActorId sender = runtime.AllocateEdgeActor(i);
                    runtime.SendToPipe(tabletId, sender, new TEvents::TEvPoisonPill, i, poisonPipeConfig);
                }

                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvTablet::EvTabletDead, NODES - 1);
                UNIT_ASSERT(runtime.DispatchEvents(options, TDuration::MilliSeconds(100)));
            }

            blockPromote.Stop().Unblock();
        }
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus, killDuringPromotion ? 3 : 2);
            runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
        }
        std::unordered_set<std::pair<TTabletId, TFollowerId>> activeTablets;
        TActorId senderA = runtime.AllocateEdgeActor();
        for (int i = 0; i < NODES; ++i) {
            if (i == leaderNode) {
                continue;
            }
            TActorId whiteboard = NNodeWhiteboard::MakeNodeWhiteboardServiceId(runtime.GetNodeId(i));
            runtime.Send(new IEventHandle(whiteboard, senderA, new NNodeWhiteboard::TEvWhiteboard::TEvTabletStateRequest()));
            TAutoPtr<IEventHandle> handle;
            NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse* response = runtime.GrabEdgeEventRethrow<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse>(handle);
            for (const NKikimrWhiteboard::TTabletStateInfo& tabletInfo : response->Record.GetTabletStateInfo()) {
                if (tabletInfo.GetTabletId() == tabletId && (
                        tabletInfo.GetState() == NKikimrWhiteboard::TTabletStateInfo::Active ||
                        tabletInfo.GetState() == NKikimrWhiteboard::TTabletStateInfo::ResolveLeader))
                {
                    activeTablets.insert({tabletInfo.GetTabletId(), tabletInfo.GetFollowerId()});
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(activeTablets.size(), 3);
        leaders = std::count_if(activeTablets.begin(), activeTablets.end(), [](auto&& p) { return p.second == 0; });
        UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
    }

    Y_UNIT_TEST(TestFollowerPromotion) {
        TestFollowerPromotion(false);
    }

    Y_UNIT_TEST(TestFollowerPromotionFollowerDies) {
        TestFollowerPromotion(true);
    }

    Y_UNIT_TEST(TestManyFollowersOnOneNode) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TVector<ui64> tabletIds;
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(3);
        followerGroup->SetAllowLeaderPromotion(true);
        SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        /*{
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus, 4);
            runtime.DispatchEvents(options);
        }*/
        // checking distribution, should be equal number of tablets on every node
        {
            std::array<int, 2> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo(true));
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < 2),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 2);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 2);
        }
    }

    Y_UNIT_TEST(TestRestartsWithFollower) {
        static constexpr ui64 NUM_NODES = 3;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 3, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxBootBatchSize(1);
        });
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId bootstrapper = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(bootstrapper);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(3);
        followerGroup->SetAllowLeaderPromotion(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        for (unsigned i = 1; i < 10; ++i) {
            auto nodeIdx = 1 + (i % 2);
            Ctest << "Killing node " << nodeIdx << Endl;
            SendKillLocal(runtime, nodeIdx);
            MakeSureTabletIsUp(runtime, tabletId, 0);
            CreateLocal(runtime, nodeIdx);
        }
        for (unsigned i = 0; i < NUM_NODES; ++i) {
            SendKillLocal(runtime, i);
        }
        CreateLocal(runtime, 0);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestStartTabletTwiceInARow) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, false);
        SendKillLocal(runtime, 0);
        CreateLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvBootTablet);
            runtime.DispatchEvents(options);
        }
        SendKillLocal(runtime, 0);
        CreateLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvBootTablet);
            runtime.DispatchEvents(options);
        }
        Y_UNUSED(tabletId);
    }

    Y_UNIT_TEST(TestMonRebalanceFromScratchConfirmation) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const auto hiveActor = GetHiveActor(runtime, hiveTablet);
        runtime.EnableScheduleForActor(hiveActor);
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TBlockEvents<TEvLocal::TEvBootTablet> boots(runtime);
        auto request = [&](const TString& tenant, HTTP_METHOD method) {
            runtime.Send(new IEventHandle(hiveActor, sender,
                new NMon::TEvRemoteHttpInfo("/app?page=RebalanceFromScratch&tenantName=" + tenant, method)));
            auto response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(sender);
            return response->Get()->Blob;
        };

        // Setup initializes the root Hive's known domain path to /dc-1.
        const auto mismatch = request("/dc-1-typo", HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(mismatch, "400 Bad Request");
        UNIT_ASSERT_STRING_CONTAINS(mismatch, "Tenant name does not match");
        UNIT_ASSERT_VALUES_EQUAL(GetTabletTxCompleted(runtime, hiveTablet, "Hive/TxRestartTablet"), 0);
        UNIT_ASSERT(boots.empty());

        const auto get = request("/dc-1", HTTP_METHOD_GET);
        UNIT_ASSERT_STRING_CONTAINS(get, "400 Bad Request");
        UNIT_ASSERT_STRING_CONTAINS(get, "Must use POST request");
        UNIT_ASSERT_VALUES_EQUAL(GetTabletTxCompleted(runtime, hiveTablet, "Hive/TxRestartTablet"), 0);
        UNIT_ASSERT(boots.empty());

        const auto accepted = request("/dc-1", HTTP_METHOD_POST);
        UNIT_ASSERT_STRING_CONTAINS(accepted, "HTTP/1.1 200 ");
        UNIT_ASSERT_STRING_CONTAINS(accepted, R"({"status":"ACCEPTED"})");
        runtime.WaitFor("tablet restart after accepted rebalance", [&] { return !boots.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(boots.front()->Get()->Record.GetInfo().GetTabletID(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(GetTabletTxCompleted(runtime, hiveTablet, "Hive/TxRestartTablet"), 1);
        boots.Stop().Unblock();
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestHiveBalancer) {
        static const int NUM_NODES = 3;
        static const int NUM_TABLETS = NUM_NODES * 3;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        for (int nodeIdx = 0; nodeIdx < NUM_NODES; ++nodeIdx) {
            TActorId senderLocal = runtime.AllocateEdgeActor(nodeIdx);
            THolder<TEvHive::TEvTabletMetrics> ev = MakeHolder<TEvHive::TEvTabletMetrics>();
            ev->Record.MutableTotalResourceUsage()->SetCPU(999); // KIKIMR-9870
            runtime.SendToPipe(hiveTablet, senderLocal, ev.Release(), nodeIdx, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            TEvLocal::TEvTabletMetricsAck* response = runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
            Y_UNUSED(response);
        }

        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // checking distribution, should be equal number of tablets on every node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                    Ctest << "tablet " << tablet.GetTabletID() << " on node " << tablet.GetNodeID() << Endl;
                }
            }
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.first, nodeTablets.begin());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.second, nodeTablets.end() - 1);
        }

        THashMap<ui64, ui64> tabletMetrics;

        // reporting uneven metrics for tablets
        {
            int i = 1;
            for (ui64 tabletId : tablets) {
                THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
                metric->SetTabletID(tabletId);
                metric->MutableResourceUsage()->SetNetwork(100000 * i);
                tabletMetrics[tabletId] = 100000 * i;
                i *= 2;
                runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
            }
        }

        // killing all tablets
        for (ui64 tabletId : tablets) {
            runtime.Register(CreateTabletKiller(tabletId));

            // wait for tablet to stop and start back up again
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus, 2);
            runtime.DispatchEvents(options);
        }

        // checking distribution, should be almost all tablets on one node and two other tablets on two other nodes (7,1,1)
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    ui32 nodeId = tablet.GetNodeID() - nodeBase;
                    nodeTablets[nodeId]++;
                }
            }
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(1, *mmElements.first);
            UNIT_ASSERT_VALUES_EQUAL(7, *mmElements.second);
        }

        // creating NUM_TABLETS more tablets (with empty metrics)
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 200500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(NUM_TABLETS + i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
        }

        // checking distribution, new tablets should go to less loaded nodes (7,6,5)
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                TEvHive::TEvRequestHiveInfo* request = new TEvHive::TEvRequestHiveInfo();
                request->Record.SetReturnMetrics(true);
                runtime.SendToPipe(hiveTablet, senderA, request);
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    ui32 nodeId = tablet.GetNodeID() - nodeBase;
                    nodeTablets[nodeId]++;
                }
            }
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(2, *mmElements.first);
            UNIT_ASSERT_VALUES_EQUAL(11, *mmElements.second);
        }
    }

    TNodeLocation GetLocation(ui32 nodeId) {
        NActorsInterconnect::TNodeLocation location;
        location.SetDataCenter(ToString(nodeId / 2 + 1));
        location.SetModule("1");
        location.SetRack("1");
        location.SetUnit("1");
        return TNodeLocation(location); // DC = [1,1,2,2,3,3]
    }

    Y_UNIT_TEST(TestHiveBalancerWithPrefferedDC1) {
        static const int NUM_NODES = 6;
        static const int NUM_TABLETS = NUM_NODES * 3;
        TTestBasicRuntime runtime(NUM_NODES, false);

        runtime.LocationCallback = GetLocation;

        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetFollowerCount(3);
            ev->Record.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter(ToString(1));
            ev->Record.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter(ToString(2));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // checking distribution, all leaders should be on the first node
        {
            std::array<int, NUM_NODES> nodeLeaders = {};
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                request->Record.SetReturnFollowers(true);
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetFollowerID() == 0) {
                        nodeLeaders[tablet.GetNodeID() - nodeBase]++;
                    }
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                    Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID() << Endl;
                }
            }
            UNIT_ASSERT_GT(nodeLeaders[0], 0);
            UNIT_ASSERT_GT(nodeLeaders[1], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeLeaders[2], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeLeaders[3], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeLeaders[4], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeLeaders[5], 0);
            UNIT_ASSERT_GT(nodeTablets[0], 0);
            UNIT_ASSERT_GT(nodeTablets[1], 0);
            UNIT_ASSERT_GT(nodeTablets[2], 0);
            UNIT_ASSERT_GT(nodeTablets[3], 0);
            UNIT_ASSERT_GT(nodeTablets[4], 0);
            UNIT_ASSERT_GT(nodeTablets[5], 0);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerWithPrefferedDC2) {
        static const int NUM_NODES = 6;
        static const int NUM_TABLETS = NUM_NODES * 3;
        TTestBasicRuntime runtime(NUM_NODES, false);

        runtime.LocationCallback = GetLocation;

        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetFollowerCount(3);
            auto* group = ev->Record.MutableDataCentersPreference()->AddDataCentersGroups();
            group->AddDataCenter(ToString(1));
            group->AddDataCenter(ToString(2));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // checking distribution, all leaders should be on the first node
        {
            std::array<int, NUM_NODES> nodeLeaders = {};
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                request->Record.SetReturnFollowers(true);
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetFollowerID() == 0) {
                        nodeLeaders[tablet.GetNodeID() - nodeBase]++;
                    }
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                    Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID() << Endl;
                }
            }
            UNIT_ASSERT_GT(nodeLeaders[0], 0);
            UNIT_ASSERT_GT(nodeLeaders[1], 0);
            UNIT_ASSERT_GT(nodeLeaders[2], 0);
            UNIT_ASSERT_GT(nodeLeaders[3], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeLeaders[4], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeLeaders[5], 0);
            UNIT_ASSERT_GT(nodeTablets[0], 0);
            UNIT_ASSERT_GT(nodeTablets[1], 0);
            UNIT_ASSERT_GT(nodeTablets[2], 0);
            UNIT_ASSERT_GT(nodeTablets[3], 0);
            UNIT_ASSERT_GT(nodeTablets[4], 0);
            UNIT_ASSERT_GT(nodeTablets[5], 0);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerWithPreferredDC3) {
        // Tablet prefers DC 1, but the nodes there are constantly crashing
        // Test that it will be eventually launched in DC 2
        static const int NUM_NODES = 4;
        TTestBasicRuntime runtime(NUM_NODES, false);

        runtime.LocationCallback = GetLocation;

        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetFollowerCount(3);
        auto* group = ev->Record.MutableDataCentersPreference()->AddDataCentersGroups();
        group->AddDataCenter(ToString(1));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        auto getTabletDC = [&]() -> std::optional<TString> {
            std::unique_ptr<TEvHive::TEvRequestHiveInfo> request = std::make_unique<TEvHive::TEvRequestHiveInfo>();
            runtime.SendToPipe(hiveTablet, senderA, request.release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                if (tablet.GetTabletID() == tabletId) {
                    ui32 nodeId = tablet.GetNodeID();
                    if (nodeId == 0) {
                        return std::nullopt;
                    }
                    auto location = GetLocation(nodeId - nodeBase);
                    return location.GetDataCenterId();
                }
            }
            return std::nullopt;
        };

        UNIT_ASSERT_VALUES_EQUAL(getTabletDC(), "1");
        for (ui32 i = 0;; ++i) {
            // restart node in DC 1
            SendKillLocal(runtime, i % 2);
            CreateLocal(runtime, i % 2);
            auto dc = getTabletDC();
            Ctest << "tablet is in dc" << dc << Endl;
            if (dc == "2") {
                break;
            }
        }
    }

    // DC = [1,1,2,2,3,3], the nodes of the third data center are down while the tablets start.
    // Returns the tablets in each data center, the tablets preferring the first data center separately.
    std::pair<std::map<TString, std::vector<ui64>>, std::vector<ui64>> RunDataCenterBalancer(bool enabled) {
        static constexpr int NUM_NODES = 6;
        static constexpr int NUM_TABLETS = 24;
        static constexpr int NUM_PREFERRING_TABLETS = 2;
        TTestBasicRuntime runtime(NUM_NODES, false);
        runtime.LocationCallback = GetLocation;
        Setup(runtime, true, 1, [enabled](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMetricsWindowSize(1);
            if (!enabled) {
                app.HiveConfig.SetDataCenterImbalanceToBalance(1); // the imbalance never exceeds 1
            }
            app.HiveConfig.SetMaxMovementsOnDataCenterBalancer(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        auto setDown = [&](bool down) {
            for (int i = 4; i < NUM_NODES; ++i) {
                runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvSetDown(runtime.GetNodeId(i), down));
                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
            }
        };
        setDown(true);

        std::vector<ui64> tablets;
        std::vector<ui64> preferringTablets;
        for (int i = 0; i < NUM_TABLETS + NUM_PREFERRING_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Dummy, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            if (i >= NUM_TABLETS) {
                ev->Record.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter(ToString(1));
            }
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
            (i >= NUM_TABLETS ? preferringTablets : tablets).push_back(tabletId);
        }

        // Tablets with metrics are not balanced by count between nodes,
        // and the usage is too low for balancing by resources
        auto reportMetricsAndWaitForBalancer = [&]() {
            for (ui64 tabletId : tablets) {
                THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
                metric->SetTabletID(tabletId);
                metric->MutableResourceUsage()->SetCPU(1000);
                runtime.SendToPipe(hiveTablet, sender, metrics.Release());
            }
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        };
        reportMetricsAndWaitForBalancer();

        setDown(false);

        auto getDistribution = [&]() {
            std::map<TString, std::vector<ui64>> dataCenterTablets;
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                if (tablet.GetNodeID() == 0) {
                    continue; // the tablet is being moved, it is counted on the next check
                }
                UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                        "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                TString dataCenter = GetLocation(tablet.GetNodeID() - nodeBase).GetDataCenterId();
                dataCenterTablets[dataCenter].push_back(tablet.GetTabletID());
            }
            return dataCenterTablets;
        };

        auto isBalanced = [&](const auto& distribution) {
            if (!distribution.contains("1") || !distribution.contains("2") || !distribution.contains("3")) {
                return false;
            }
            constexpr i64 ideal = NUM_TABLETS / 3;
            const i64 first = static_cast<i64>(distribution.at("1").size()) - NUM_PREFERRING_TABLETS;
            const i64 second = distribution.at("2").size();
            const i64 third = distribution.at("3").size();
            return first + second + third == NUM_TABLETS
                && std::abs(first - ideal) <= 1
                && std::abs(second - ideal) <= 1
                && std::abs(third - ideal) <= 1;
        };

        auto distribution = getDistribution();
        for (int i = 0; i < 20; ++i) {
            if (isBalanced(distribution)) {
                break;
            }
            reportMetricsAndWaitForBalancer();
            distribution = getDistribution();
        }
        for (const auto& [dataCenter, dataCenterTablets] : distribution) {
            Ctest << "DC " << dataCenter << ": " << dataCenterTablets.size() << " tablets" << Endl;
        }
        if (enabled) {
            UNIT_ASSERT_C(isBalanced(distribution), "Expected each DC to be within one tablet of its balanced share");
        }
        return {distribution, preferringTablets};
    }

    Y_UNIT_TEST(TestDataCenterBalancer) {
        auto [distribution, preferringTablets] = RunDataCenterBalancer(true);
        // the tablets preferring the first data center are neither counted nor moved
        for (ui64 tabletId : preferringTablets) {
            UNIT_ASSERT(std::ranges::find(distribution["1"], tabletId) != distribution["1"].end());
        }
    }

    Y_UNIT_TEST(TestDataCenterBalancerDisabled) {
        // without the data center balancer nothing moves the busy tablets to the new data center
        auto [distribution, preferringTablets] = RunDataCenterBalancer(false);
        UNIT_ASSERT_VALUES_EQUAL(distribution["3"].size(), 0);
    }

    Y_UNIT_TEST(TestHiveFollowersWithChangingDC) {
        static const int NUM_NODES = 6;
        static const int NUM_TABLETS = 1;
        TTestBasicRuntime runtime(NUM_NODES, false);

        runtime.LocationCallback = GetLocation;

        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetDataCenterChangeReactionPeriod(0);
        });
        //const int nodeBase = runtime.GetNodeId(0);
        CreateLocal(runtime, 0);
        CreateLocal(runtime, 1);
        SendKillLocal(runtime, 2);
        SendKillLocal(runtime, 3);
        SendKillLocal(runtime, 4);
        SendKillLocal(runtime, 5);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }


        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetCrossDataCenterFollowerCount(1);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // checking distribution, all leaders should be on the first node
        {
            int leaders = 0;
            int tablets = 0;
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                request->Record.SetReturnFollowers(true);
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetFollowerID() == 0) {
                        leaders++;
                    }
                    tablets++;
                    Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID() << Endl;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(tablets, 2);
        }

        CreateLocal(runtime, 2);
        CreateLocal(runtime, 3);

        // no need to kill all tablets, hive must update followers on its own
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus);
            runtime.DispatchEvents(options);
        }
        /*
        for (ui64 tabletId : tablets) {
            runtime.Register(CreateTabletKiller(tabletId));

            // wait for tablet to stop and start back up again
            TDispatchOptions options;
             // leader (death, start) + new extra follower
            options.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvTabletStatus, 3));
            runtime.DispatchEvents(options);
        }*/

        {
            int leaders = 0;
            int tablets = 0;
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                request->Record.SetReturnFollowers(true);
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetFollowerID() == 0) {
                        leaders++;
                    }
                    tablets++;
                    Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID() << Endl;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(tablets, 3);
        }

        CreateLocal(runtime, 4);
        CreateLocal(runtime, 5);

        /*
        for (ui64 tabletId : tablets) {
            runtime.Register(CreateTabletKiller(tabletId));

            // wait for tablet to stop and start back up again
            TDispatchOptions options;
             // leader (death, start) + new extra follower
            options.FinalEvents.emplace_back(TDispatchOptions::TFinalEventCondition(TEvLocal::EvTabletStatus, 3));
            runtime.DispatchEvents(options);
        }
        */
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus);
            runtime.DispatchEvents(options);
        }

        {
            int leaders = 0;
            int tablets = 0;
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                request->Record.SetReturnFollowers(true);
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetFollowerID() == 0) {
                        leaders++;
                    }
                    tablets++;
                    Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID() << Endl;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(tablets, 4);
        }

        SendKillLocal(runtime, 2);
        SendKillLocal(runtime, 3);
        SendKillLocal(runtime, 4);
        SendKillLocal(runtime, 5);

        {
            int leaders = 0;
            int tablets = 0;
            int iterations = 100;
            while (--iterations > 0) {
                leaders = 0;
                tablets = 0;
                {
                    THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                    request->Record.SetReturnFollowers(true);
                    runtime.SendToPipe(hiveTablet, senderA, request.Release());
                    TAutoPtr<IEventHandle> handle;
                    TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                    for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                        if (tablet.GetFollowerID() == 0) {
                            leaders++;
                        }
                        tablets++;
                        Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID() << Endl;
                    }
                }
                if (leaders == 1 && tablets == 2) {
                    break;
                }
                runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
            }
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(tablets, 2);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerWithSystemTablets) {
        static const int NUM_NODES = 6;
        static const int NUM_TABLETS = 12;
        TTestBasicRuntime runtime(NUM_NODES, false);

        runtime.LocationCallback = GetLocation;

        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Mediator;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // checking distribution, all leaders should be on the first node
        {
            std::unordered_map<TString, ui64> dcTablets;
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    dcTablets[runtime.LocationCallback(tablet.GetNodeID() - nodeBase).GetDataCenterId()]++;
                    Ctest << "tablet " << tablet.GetTabletID() << "." << tablet.GetFollowerID() << " on node " << tablet.GetNodeID()
                          << " on DC " << runtime.LocationCallback(tablet.GetNodeID() - nodeBase).GetDataCenterId() << Endl;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(dcTablets.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(dcTablets.begin()->second, NUM_TABLETS);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerWithFollowers) {
        static const int NUM_NODES = 8;
        static const int NUM_TABLETS = 24;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        // create NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(1);
            ev->Record.SetFollowerCount(3);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // check leader distribution, should be equal number of tablets on every node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    Ctest << tablet.ShortDebugString() << Endl;
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.first, nodeTablets.begin());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.second, nodeTablets.end() - 1);
        }

        // check total distribution, should be equal number of tablets on every node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
                request->Record.SetReturnFollowers(true);
                runtime.SendToPipe(hiveTablet, senderA, request.Release());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    Ctest << tablet.ShortDebugString() << Endl;
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.first, nodeTablets.begin());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.second, nodeTablets.end() - 1);
        }

        THashMap<ui64, ui64> tabletMetrics;

        // report metrics for leaders only
        {
            for (ui64 tabletId : tablets) {
                THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
                metric->SetTabletID(tabletId);
                metric->MutableResourceUsage()->SetCPU(5000);
                runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
            }
        }

        // kill all tablets
        for (ui64 tabletId : tablets) {
            runtime.Register(CreateTabletKiller(tabletId));

            // wait for tablet to stop and start back up again
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus, 2);
            runtime.DispatchEvents(options);
        }

        // check distribution, should be equal number of tablets on every node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.first, nodeTablets.begin());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.second, nodeTablets.end() - 1);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerWithLimit) {
        static const int NUM_NODES = 3;
        static const int NUM_TABLETS = NUM_NODES * 3;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true);
        SendKillLocal(runtime, 0);
        SendKillLocal(runtime, 1);
        TLocalConfig::TPtr local0 = new TLocalConfig();
        {
            local0->TabletClassInfo[TTabletTypes::Dummy].SetupInfo = new TTabletSetupInfo(&CreateFlatDummyTablet,
                TMailboxType::Simple, 0,
                TMailboxType::Simple, 0);
            local0->TabletClassInfo[TTabletTypes::Dummy].MaxCount = 2;
        }
        CreateLocal(runtime, 0, local0); // max 2 dummies on 0
        TLocalConfig::TPtr local1 = new TLocalConfig();
        {
            // it can't be empty, otherwise it will fallback to default behavior
            local1->TabletClassInfo[TTabletTypes::Unknown].SetupInfo = nullptr;
        }
        CreateLocal(runtime, 1, local1); // no tablets on 1
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        for (int nodeIdx = 0; nodeIdx < NUM_NODES; ++nodeIdx) {
            TActorId senderLocal = runtime.AllocateEdgeActor(nodeIdx);
            THolder<TEvHive::TEvTabletMetrics> ev = MakeHolder<TEvHive::TEvTabletMetrics>();
            ev->Record.MutableTotalResourceUsage()->SetCPU(999); // KIKIMR-9870
            runtime.SendToPipe(hiveTablet, senderLocal, ev.Release(), nodeIdx, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            TEvLocal::TEvTabletMetricsAck* response = runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
            Y_UNUSED(response);
        }

        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // checking distribution, should be equal number of tablets on every node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 2);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 0);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[2], NUM_TABLETS - 2);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerIgnoreTablet) {
        // Test plan:
        // - create configuration where:
        //  - there is single node which run several tablets with different BalancerPolicy
        //  - and all tablets report very high resource usage
        //  (so that balancer wants to unload the node but have no space to move tablets to)
        // - then add enough empty nodes
        // - test that balancer moved out all tablets except those with BalancerPolicy=BALANCER_IGNORE
        // - change BalancerPolicy to BALANCER_BALANCE for all remaining tablets
        // - test that balancer also moved out former BALANCER_IGNORE tablets
        //
        static const int NUM_NODES = 6;
        static const int NUM_TABLETS = 6;
        static const ui64 SINGLE_TABLET_NETWORK_USAGE = 5'000'000;

        TTestBasicRuntime runtime(NUM_NODES, false);

        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxMovementsOnEmergencyBalancer(100);
            app.HiveConfig.SetMinPeriodBetweenBalance(0.1);
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            // this value of MaxNodeUsageToKick is selected specifically to make test scenario work
            // in link with number of tablets and values of network usage metrics used below
            app.HiveConfig.SetMaxNodeUsageToKick(0.01);
            app.HiveConfig.SetNodeUsageRangeToKick(0);
            app.HiveConfig.SetEmergencyBalancerInflight(1); // to ensure fair distribution
            app.HiveConfig.SetResourceOvercommitment(1);
        });

        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        // stop all but one local services to emulate single node configuration
        for (int i = 1; i < NUM_NODES; ++i) {
            SendKillLocal(runtime, i);
        }

        struct TTabletMiniInfo {
            ui64 TabletId;
            ui64 ObjectId;
            ui32 NodeIndex;
            NKikimrHive::EBalancerPolicy BalancerPolicy;
        };
        auto getTabletInfos = [&runtime, senderA] (ui64 hiveTablet) {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            const int nodeBase = runtime.GetNodeId(0);
            std::vector<TTabletMiniInfo> tabletInfos;
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                int nodeIndex = (int)tablet.GetNodeID() - nodeBase;
                UNIT_ASSERT_C(nodeIndex >= 0 && nodeIndex < NUM_NODES, "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                tabletInfos.push_back({tablet.GetTabletID(), tablet.GetObjectId(), tablet.GetNodeID() - nodeBase, tablet.GetBalancerPolicy()});
            }
            std::reverse(tabletInfos.begin(), tabletInfos.end());
            return tabletInfos;
        };
        auto reportTabletMetrics = [&runtime, senderA, hiveTablet](ui64 tabletId, ui64 network, bool sync) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tabletId);
            metric->MutableResourceUsage()->SetNetwork(network);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());

            if (sync) {
                TAutoPtr<IEventHandle> handle;
                auto* response = runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
                Y_UNUSED(response);
            }
        };

        const ui64 testerTablet = MakeTabletID(false, 1);
        const TTabletTypes::EType tabletType = TTabletTypes::Dummy;

        Ctest << "Step A: create tablets" << Endl;

        // create NUM_TABLETS tablets, some with BalancerPolicy set to "ignore"
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            switch (i % 3) {
                case 0: // policy not explicitly set
                    break;
                case 1: // policy explicitly set to default value
                    ev->Record.SetBalancerPolicy(NKikimrHive::EBalancerPolicy::POLICY_BALANCE);
                    break;
                case 2: // policy explicitly set to ignore
                    ev->Record.SetBalancerPolicy(NKikimrHive::EBalancerPolicy::POLICY_IGNORE);
                    break;
            }
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        Ctest << "Step A: get tablets info" << Endl;
        auto tabletInfos_A = getTabletInfos(hiveTablet);

        // check that tablets retain their BalancerPolicy flags...
        for (const auto& i : tabletInfos_A) {
            Ctest << "Step A: tablet index " << i.ObjectId << ", tablet id " << i.TabletId << ", node index " << i.NodeIndex << ", balancer policy " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy) << Endl;
            switch (i.ObjectId % 3) {
                case 0:
                case 1:
                    UNIT_ASSERT_EQUAL_C(i.BalancerPolicy, NKikimrHive::EBalancerPolicy::POLICY_BALANCE, "objectId# " << i.ObjectId << " value# " << (ui64)i.BalancerPolicy << " name# " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy));
                    break;
                case 2:
                    UNIT_ASSERT_EQUAL_C(i.BalancerPolicy, NKikimrHive::EBalancerPolicy::POLICY_IGNORE, "value# " << (ui64)i.BalancerPolicy << " name# " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy));
                    break;
            }
        }
        // ...and that all tablets are distributed on a single node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            for (auto& i : tabletInfos_A) {
                ++nodeTablets[i.NodeIndex];
            }
            Ctest << "Step A: tablet distribution";
            for (auto i : nodeTablets) {
                Ctest << " " << i;
            }
            Ctest << Endl;
            auto minmax = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(*minmax.first, 0);
            UNIT_ASSERT_VALUES_EQUAL(*minmax.second, NUM_TABLETS);
        }

        Ctest << "Step B: report tablets metrics" << Endl;

        // report raised tablet metrics (to kickoff the balancer)
        for (const auto& i: tabletInfos_A) {
            reportTabletMetrics(i.TabletId, SINGLE_TABLET_NETWORK_USAGE, true);
        }

        Ctest << "Step B: wait for balancer to complete" << Endl;
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        Ctest << "Step B: get tablets info" << Endl;
        auto tabletInfos_B = getTabletInfos(hiveTablet);

        // check that all tablet are still on a single node
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            for (auto& i : tabletInfos_B) {
                ++nodeTablets[i.NodeIndex];
            }
            Ctest << "Step B: tablet distribution";
            for (auto i : nodeTablets) {
                Ctest << " " << i;
            }
            Ctest << Endl;
            auto minmax = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(*minmax.first, 0);
            UNIT_ASSERT_VALUES_EQUAL(*minmax.second, NUM_TABLETS);
        }

        Ctest << "Step C: add empty nodes" << Endl;
        for (int i = 1; i < NUM_NODES; ++i) {
            CreateLocal(runtime, i);
        }
        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES - 1);
            runtime.DispatchEvents(options);
        }

        Ctest << "Step C: touch tablets metrics" << Endl;
        // touch tablet metrics (to kickoff the balancer)
        for (const auto& i: tabletInfos_B) {
            reportTabletMetrics(i.TabletId, 0, true);
        }

        Ctest << "Step C: wait for balancer to complete" << Endl;
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        Ctest << "Step C: get tablets info" << Endl;
        auto tabletInfos_C = getTabletInfos(hiveTablet);

        // check that ignored tablets stayed as they are...
        for (const auto& i : tabletInfos_C) {
            Ctest << "Step C: tablet index " << i.ObjectId << ", tablet id " << i.TabletId << ", node index " << i.NodeIndex << ", balancer policy " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy) << Endl;
            switch (i.ObjectId % NUM_TABLETS) {
                case 0:
                case 1:
                    break;
                case 2:
                    UNIT_ASSERT_EQUAL_C(i.BalancerPolicy, NKikimrHive::EBalancerPolicy::POLICY_IGNORE, "value# " << (ui64)i.BalancerPolicy << " name# " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy));
                    ui32 oldNodeIndex = tabletInfos_B[i.ObjectId].NodeIndex;
                    ui32 newNodeIndex = i.NodeIndex;
                    UNIT_ASSERT_VALUES_EQUAL(oldNodeIndex, newNodeIndex);
                    break;
            }
        }
        // ...but ordinary tablets did move out to other nodes
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            for (auto& i : tabletInfos_C) {
                ++nodeTablets[i.NodeIndex];
            }
            Ctest << "Step C: tablet distribution";
            for (auto i : nodeTablets) {
                Ctest << " " << i;
            }
            Ctest << Endl;
            auto minmax = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(*minmax.first, 0);
            UNIT_ASSERT_VALUES_EQUAL(*minmax.second, NUM_TABLETS / 3);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], NUM_TABLETS / 3);
        }

        Ctest << "Step D: change tablets BalancerPolicy" << Endl;

        // set all tablets with BalancerPolicy "ignore" back to "balance"
        for (int i = 0; i < NUM_TABLETS; ++i) {
            switch(i % 3) {
                case 0:
                case 1:
                    break;
                case 2:
                    THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
                    ev->Record.SetObjectId(i);
                    ev->Record.SetBalancerPolicy(NKikimrHive::EBalancerPolicy::POLICY_BALANCE);
                    ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);
                    Y_UNUSED(tabletId);
                    break;
            }
        }

        Ctest << "Step D: get tablets info" << Endl;
        auto tabletInfos_D = getTabletInfos(hiveTablet);

        // check that all BalancerPolicy "ignore" flags are dropped
        for (const auto& i : tabletInfos_D) {
            Ctest << "Step D: tablet index " << i.ObjectId << ", tablet id " << i.TabletId << ", node index " << i.NodeIndex << ", balancer policy " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy) << Endl;
            UNIT_ASSERT_EQUAL_C(i.BalancerPolicy, NKikimrHive::EBalancerPolicy::POLICY_BALANCE, "objectId# " << i.ObjectId << " value# " << (ui64)i.BalancerPolicy << " name# " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy));
        }

        Ctest << "Step D: raise metrics for previously ignored tablets" << Endl;
        for (const auto& i: tabletInfos_D) {
            switch(i.ObjectId % 3) {
                case 0:
                case 1:
                    break;
                case 2:
                    reportTabletMetrics(i.TabletId, 2 * SINGLE_TABLET_NETWORK_USAGE, true);
                    break;
            }
        }

        Ctest << "Step D: wait for balancer to complete" << Endl;
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        Ctest << "Step E: get tablets info" << Endl;
        auto tabletInfos_E = getTabletInfos(hiveTablet);

        // check that (some) former ignored tablets have moved now...
        {
            bool ignoredTabletsAreMoved = false;
            for (const auto& i : tabletInfos_E) {
                Ctest << "Step E: tablet index " << i.ObjectId << ", tablet id " << i.TabletId << ", node index " << i.NodeIndex << ", balancer policy " << NKikimrHive::EBalancerPolicy_Name(i.BalancerPolicy) << Endl;
                switch (i.ObjectId % 3) {
                    case 0:
                    case 1:
                        break;
                    case 2:
                        ui32 oldNodeIndex = tabletInfos_A[i.ObjectId].NodeIndex;
                        ui32 newNodeIndex = i.NodeIndex;
                        if (oldNodeIndex != newNodeIndex) {
                            ignoredTabletsAreMoved = true;
                        }
                        break;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(ignoredTabletsAreMoved, true);
        }
        // ...and that the original node has only one tablet left
        {
            std::array<int, NUM_NODES> nodeTablets = {};
            for (auto& i : tabletInfos_E) {
                ++nodeTablets[i.NodeIndex];
            }
            Ctest << "Step E: tablet distribution";
            for (auto i : nodeTablets) {
                Ctest << " " << i;
            }
            Ctest << Endl;
            auto minmax = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(*minmax.first, 1);
            UNIT_ASSERT_VALUES_EQUAL(*minmax.second, 1);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 1);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerNodeRestarts) {
        static const int NUM_NODES = 5;
        static const int TABLETS_PER_NODE = 5;
        static const int NUM_TABLETS = NUM_NODES * TABLETS_PER_NODE;

        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetWarmUpEnabled(true);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto check_distribution = [hiveTablet, nodeBase, senderA, &runtime]() {
            std::array<int, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            Ctest << "Tablets distribution: ";
            for (const auto& i : nodeTablets) {
                Ctest << i << " ";
            }
            Ctest << Endl;
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.first, nodeTablets.begin());
            UNIT_ASSERT_VALUES_EQUAL(mmElements.second, nodeTablets.end() - 1);
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        // create NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // check that the initial distribution is correct
        check_distribution();

        // first kill everything
        for (int i = 0; i < NUM_NODES; ++i) {
            SendKillLocal(runtime, i);
        }
        runtime.Register(CreateTabletKiller(hiveTablet));


        // then restart
        for (int i = 0; i < NUM_NODES; ++i) {
            CreateLocal(runtime, i);
        }

        // wait for tablets
        for (const auto& tablet : tablets) {
            WaitForTabletIsUp(runtime, tablet, 0);
        }

        // Note: trying to call balancer here would be useless because of cooldown

        // check distribution
        check_distribution();
    }

    Y_UNIT_TEST(TestHiveBalancerManyRestarts) {
        static constexpr int NUM_NODES = 3;
        static constexpr int NUM_TABLETS = NUM_NODES * (NUM_NODES - 1);

        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1);
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto check_distribution = [hiveTablet, nodeBase, senderA, &runtime](size_t numNodes) {
            std::vector<unsigned> nodeTablets(numNodes, 0);
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < numNodes),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase]++;
                }
            }
            Ctest << "Tablets distribution: ";
            for (const auto& i : nodeTablets) {
                Ctest << i << " ";
            }
            Ctest << Endl;
            auto mmElements = std::minmax_element(nodeTablets.begin(), nodeTablets.end());
            UNIT_ASSERT_VALUES_EQUAL(*mmElements.first, *mmElements.second);
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        // create NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // check that the initial distribution is correct
        check_distribution(NUM_NODES);

        // Do a lot of node restarts of all nodes except last, unevenly spread between remaining nodes
        for (int i = 0; i < 3; ++i) {
            for (int j = 0; j < NUM_NODES; ++j) {
                for (int k = 0; k < j; ++k) {
                    TDispatchOptions options;
                    options.FinalEvents.emplace_back(TEvLocal::EvStatus);
                    SendKillLocal(runtime, k);
                    runtime.DispatchEvents(options);
                    CreateLocal(runtime, k);
                    runtime.DispatchEvents(options);
                }
            }
        }

        // kill the last node
        SendKillLocal(runtime, NUM_NODES - 1);

        // wait for tablets
        for (const auto& tablet : tablets) {
            WaitForTabletIsUp(runtime, tablet, 0);
        }

        // check distribution
        check_distribution(NUM_NODES - 1);
    }

    Y_UNIT_TEST(TestSpreadNeighboursWithUpdateTabletsObject) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetMinNodeUsageToBalance(0);
            app.HiveConfig.SetMinScatterToBalance(0.4);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, 2> {
            std::array<std::vector<ui64>, 2> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < 2),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            // Check even distribution: each node must have 4 tablets
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0].size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1].size(), 4);
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < 8; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(0);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // make metrics empty to turn neighbour-balancing on
        runtime.AdvanceCurrentTime(TDuration::Hours(24));
        for (auto tablet : tablets) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablet);
            metric->MutableResourceUsage()->SetMemory(0);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        // update objects, so that distribution of objects on nodes becomes {0, 0, 0, 1}, {0, 1, 1, 1}
        auto initialDistribution = getDistribution();
        TVector<ui64> tabletsToUpdate = {initialDistribution[0][0], initialDistribution[1][0], initialDistribution[1][1], initialDistribution[1][2]};
        auto wasTabletUpdated = [&tabletsToUpdate](ui64 tablet) {
            return std::find(tabletsToUpdate.begin(), tabletsToUpdate.end(), tablet) != tabletsToUpdate.end();
        };
        {
            auto ev = new TEvHive::TEvUpdateTabletsObject;
            ev->Record.SetObjectId(1);
            for (auto tablet : tabletsToUpdate) {
                ev->Record.AddTabletIds(tablet);
            }
            runtime.SendToPipe(hiveTablet, senderA, ev);
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvUpdateTabletsObjectReply* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvUpdateTabletsObjectReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        }
        Ctest << "Reassigned objects\n";

        // we want the distribution to become {0, 0, 0, 1}, {0, 0, 0, 1}

        // touch metrics to alert balancer
        {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablets[0]);
            metric->MutableResourceUsage()->SetCounter(0);
            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
            Y_UNUSED(response);
        }
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options);
        }

        /*
        for (ui64 node = 0; node < 2; ++node) {
            for (auto tablet : initialDistribution[node]) {
                runtime.Register(CreateTabletKiller(tablet, runtime.GetNodeId(node)));
                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvLocal::EvDeadTabletAck);
                runtime.DispatchEvents(options);
                Ctest << "Killed tablet " << tablet << "\n";
            }
        }

        for (auto tablet : tablets) {
            WaitForTabletIsUp(runtime, tablet, 0);
            Ctest << "Tablet " << tablet << " is up\n";
        }
        */

        auto newDistribution = getDistribution();
        ui64 updatedOnFirstNode = 0;
        for (auto tablet : newDistribution[0]) {
            updatedOnFirstNode += wasTabletUpdated(tablet);
        }
        UNIT_ASSERT_VALUES_EQUAL(updatedOnFirstNode, 2);
    }

    Y_UNIT_TEST(TestSpreadNeighboursDifferentOwners) {
        static constexpr ui64 TABLETS_PER_OWNER = 6;
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }

        struct TTestOwner {
            const ui64 Id;
            ui64 Idx = 0;

            TTestOwner(ui64 id) : Id(id) {}

            ui64 CreateNewTablet(TTestBasicRuntime& runtime, ui64 hiveTablet) {
                auto ev = MakeHolder<TEvHive::TEvCreateTablet>(Id, ++Idx, TTabletTypes::Dummy, BINDED_CHANNELS);
                ev->Record.SetObjectId(1);
                return SendCreateTestTablet(runtime, hiveTablet, Id, std::move(ev), 0, true);
            }
        };

        TTestOwner owner1(MakeTabletID(false, 1));
        TTestOwner owner2(MakeTabletID(false, 2));

        for (ui64 i = 0; i < TABLETS_PER_OWNER; ++i) {
            ui64 tablet1;
            ui64 tablet2;
            if (i * 2 < TABLETS_PER_OWNER) {
                tablet1 = owner1.CreateNewTablet(runtime, hiveTablet);
                tablet2 = owner2.CreateNewTablet(runtime, hiveTablet);
            } else {
                tablet1 = owner2.CreateNewTablet(runtime, hiveTablet);
                tablet2 = owner1.CreateNewTablet(runtime, hiveTablet);
            }
            MakeSureTabletIsUp(runtime, tablet1, 0);
            MakeSureTabletIsUp(runtime, tablet2, 0);
        }

        runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

        struct TTestTabletInfo {
            ui64 OwnerId;
            ui64 NodeId;

            bool operator<(const TTestTabletInfo& other) const {
                return std::tie(OwnerId, NodeId) < std::tie(other.OwnerId, other.NodeId);
            }
        };
        std::map<TTestTabletInfo, ui64> distribution;

        for (const auto& tablet : response->Record.GetTablets()) {
            distribution[{tablet.GetTabletOwner().GetOwner(), tablet.GetNodeID()}]++;
        }

        // Each node should have half tablet from each owner
        for (const auto& p : distribution) {
            UNIT_ASSERT_VALUES_EQUAL(p.second, TABLETS_PER_OWNER / 2);
        }
    }

    // Each node has a movable 1% probe and ignored tablets supplying the rest of
    // its load. AllowedNodes gives every probe a different destination, so a
    // source selected in error is observable even when normal balancing would
    // decide that moving its tablet is not useful.
    void TestHiveScatterThresholdSource(
            NHive::EResourceToBalance resource,
            const std::vector<ui32>& percentages,
            double minUsage,
            double minScatter,
            const std::vector<ui32>& expectedSources,
            bool expectBalancer = true,
            bool ignoreLastNode = false,
            bool reportHigherNodeTotals = false) {
        constexpr ui64 MAX_RESOURCE = 1'000'000;
        constexpr ui64 RESOURCE_PER_PERCENT = MAX_RESOURCE / 100;
        const ui32 numNodes = percentages.size();
        UNIT_ASSERT_GE(numNodes, 2);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        TTestBasicRuntime runtime(numNodes, false);
        Setup(runtime, true, 1, [&](TAppPrepare& app) {
            app.HiveConfig.SetMaxResourceCPU(MAX_RESOURCE);
            app.HiveConfig.SetMaxResourceCounter(resource == NHive::EResourceToBalance::Counter ? 100 : MAX_RESOURCE);
            app.HiveConfig.SetMaxResourceMemory(MAX_RESOURCE * 1'000);
            app.HiveConfig.SetMaxResourceNetwork(MAX_RESOURCE);
            app.HiveConfig.SetMinNodeUsageToBalance(minUsage);
            app.HiveConfig.SetMinCounterScatterToBalance(1);
            app.HiveConfig.SetMinCPUScatterToBalance(1);
            app.HiveConfig.SetMinMemoryScatterToBalance(1);
            app.HiveConfig.SetMinNetworkScatterToBalance(1);
            switch (resource) {
            case NHive::EResourceToBalance::Counter: {
                app.HiveConfig.SetMinCounterScatterToBalance(minScatter);
                // The default resource profile seeds each tablet with memory.
                // Use the normal counter-only configuration before creation.
                using TAllowedMetrics = NKikimrConfig::THiveConfig::THiveTabletAllowedMetrics;
                auto* allowed = app.HiveConfig.AddDefaultTabletAllowedMetrics();
                allowed->AddTabletType(TTabletTypes::Dummy);
                allowed->SetCPU(TAllowedMetrics::Disabled);
                allowed->SetMemory(TAllowedMetrics::Disabled);
                allowed->SetNetwork(TAllowedMetrics::Disabled);
                break;
            }
            case NHive::EResourceToBalance::CPU:
                app.HiveConfig.SetMinCPUScatterToBalance(minScatter);
                break;
            case NHive::EResourceToBalance::Memory:
                app.HiveConfig.SetMinMemoryScatterToBalance(minScatter);
                break;
            case NHive::EResourceToBalance::Network:
                app.HiveConfig.SetMinNetworkScatterToBalance(minScatter);
                break;
            default:
                UNIT_FAIL("unsupported test resource");
            }
            app.HiveConfig.SetMaxNodeUsageToKick(1);
            app.HiveConfig.SetSpreadNeighbours(false);
            app.HiveConfig.SetWarmUpEnabled(false);
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(86'400);
            app.HiveConfig.SetMetricsWindowSize(3'600'000);
            app.HiveConfig.SetMaxMovementsOnAutoBalancer(100);
            app.HiveConfig.SetContinueAutoBalancer(false);
            app.HiveConfig.SetBalancerInflight(1);
            app.HiveConfig.SetCheckMoveExpediency(false);
            app.HiveConfig.SetUseTabletUsageEstimate(false);
            app.HiveConfig.SetNodeBalanceStrategy(NKikimrConfig::THiveConfig::HIVE_NODE_BALANCE_STRATEGY_HEAVIEST);
        });
        THashMap<ui64, ui64> tabletUsage;
        auto setResource = [resource](NKikimrTabletBase::TMetrics& metrics, ui64 value) {
            metrics.Clear();
            switch (resource) {
            case NHive::EResourceToBalance::Counter:
                // Tablets without compute metrics contribute one to Counter.
                metrics.SetCPU(0);
                metrics.SetMemory(0);
                metrics.SetNetwork(0);
                break;
            case NHive::EResourceToBalance::CPU:
                metrics.SetCPU(value);
                break;
            case NHive::EResourceToBalance::Memory:
                metrics.SetMemory(value * 1'000);
                break;
            case NHive::EResourceToBalance::Network:
                metrics.SetNetwork(value);
                break;
            default:
                UNIT_FAIL("unsupported test resource");
            }
        };
        auto limitsObserver = runtime.AddObserver<TEvLocal::TEvStatus>([](auto&& ev) {
            ev->Get()->Record.ClearResourceMaximum();
        });
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, numNodes);
            runtime.DispatchEvents(options);
        }
        const TActorId hiveActor = ResolveTablet(runtime, hiveTablet);
        auto blockBalancer = runtime.AddObserver<NHive::TEvPrivate::TEvProcessTabletBalancer>([hiveActor](auto& ev) {
            // Other actors can reuse private event IDs.
            if (ev->Recipient == hiveActor) {
                ev.Reset();
            }
        });
        const TActorId sender = runtime.AllocateEdgeActor();
        std::vector<std::vector<ui64>> initial(numNodes);
        THashMap<ui64, ui32> tabletNodes;
        std::vector<ui64> probes(numNodes);
        ui64 ownerIdx = 100500;
        for (ui32 node = 0; node < numNodes; ++node) {
            UNIT_ASSERT_GE(percentages[node], 1);
            const ui32 numTablets = resource == NHive::EResourceToBalance::Counter ? percentages[node] : 2;
            for (ui32 part = 0; part < numTablets; ++part, ++ownerIdx) {
                const bool ignored = part != 0 || (ignoreLastNode && node == numNodes - 1);
                auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, ownerIdx, TTabletTypes::Dummy, BINDED_CHANNELS);
                create->Record.SetObjectId(ownerIdx);
                create->Record.AddAllowedNodeIDs(runtime.GetNodeId(node));
                create->Record.SetBalancerPolicy(ignored ? NKikimrHive::POLICY_IGNORE : NKikimrHive::POLICY_BALANCE);
                const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
                MakeSureTabletIsUp(runtime, tabletId, 0);
                initial[node].push_back(tabletId);
                tabletNodes.emplace(tabletId, node);
                tabletUsage.emplace(tabletId, (part == 0 ? 1 : percentages[node] - 1) * RESOURCE_PER_PERCENT);
                if (part == 0) {
                    probes[node] = tabletId;
                }
                if (!ignored) {
                    auto update = MakeHolder<TEvHive::TEvCreateTablet>(owner, ownerIdx, TTabletTypes::Dummy, BINDED_CHANNELS);
                    update->Record.SetObjectId(ownerIdx);
                    update->Record.SetBalancerPolicy(NKikimrHive::POLICY_BALANCE);
                    update->Record.AddAllowedNodeIDs(runtime.GetNodeId(node == 0 ? 1 : 0));
                    UNIT_ASSERT_VALUES_EQUAL(SendCreateTestTablet(runtime, hiveTablet, owner, std::move(update), 0, false), tabletId);
                }
            }
        }
        auto getTabletNodes = [&]() {
            auto request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
            if (resource == NHive::EResourceToBalance::Counter) {
                request->Record.SetReturnMetrics(true);
            }
            runtime.SendToPipe(hiveTablet, sender, request.Release());
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            THashMap<ui64, ui32> result;
            for (const auto& tablet : response->Record.GetTablets()) {
                if (tabletNodes.contains(tablet.GetTabletID())) {
                    if (resource == NHive::EResourceToBalance::Counter) {
                        UNIT_ASSERT_VALUES_EQUAL_C(tablet.GetMetrics().GetCounter(), 1, tablet.GetTabletID());
                    }
                    const ui32 node = tablet.GetNodeID() - runtime.GetNodeId(0);
                    UNIT_ASSERT_LT(node, numNodes);
                    result.emplace(tablet.GetTabletID(), node);
                }
            }
            return result;
        };
        UNIT_ASSERT_EQUAL(getTabletNodes(), tabletNodes);
        const auto initialTabletNodes = tabletNodes;

        for (ui32 node = 0; node < numNodes; ++node) {
            const TActorId localSender = runtime.AllocateEdgeActor(node);
            const ui32 samples = reportHigherNodeTotals ? 20 : 1;
            for (ui32 sample = 0; sample < samples; ++sample) {
                auto metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                auto* maximum = metrics->Record.MutableResourceMaximum();
                maximum->SetCPU(MAX_RESOURCE);
                maximum->SetMemory(MAX_RESOURCE * 1'000);
                maximum->SetNetwork(MAX_RESOURCE);
                if (reportHigherNodeTotals) {
                    // Node totals are deliberately inconsistent with tablet sums;
                    // source selection must use the same sums as the scatter check.
                    setResource(*metrics->Record.MutableTotalResourceUsage(), 80 * RESOURCE_PER_PERCENT);
                }
                for (ui64 tabletId : initial[node]) {
                    auto* metric = metrics->Record.AddTabletMetrics();
                    metric->SetTabletID(tabletId);
                    setResource(*metric->MutableResourceUsage(), tabletUsage.at(tabletId));
                }
                runtime.SendToPipe(hiveTablet, localSender, metrics.Release(), node, GetPipeConfigWithRetries());
                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
            }
        }
        UNIT_ASSERT_EQUAL(getTabletNodes(), initialTabletNodes);
        std::vector<ui32> departures(numNodes, 0);
        auto movesObserver = runtime.AddObserver<TEvLocal::TEvBootTablet>([&](auto&& ev) {
            const ui64 tabletId = ev->Get()->Record.GetInfo().GetTabletID();
            auto it = tabletNodes.find(tabletId);
            if (it == tabletNodes.end()) {
                return;
            }
            const ui32 target = ev->Recipient.NodeId() - runtime.GetNodeId(0);
            if (it->second != target) {
                UNIT_ASSERT_VALUES_EQUAL(tabletId, probes[it->second]);
                ++departures[it->second];
                it->second = target;
            }
        });
        bool finished = false;
        bool balancerStarted = false;
        auto completionObserver = runtime.AddObserver<NHive::TEvPrivate::TEvBalancerOut>([&](auto&& ev) {
            if (ev->Recipient == hiveActor) {
                finished = true;
                // A check that does not create a balancer sends this event to
                // itself; a completed balancer sends it from its own actor ID.
                balancerStarted = ev->Sender != hiveActor;
            }
        });
        blockBalancer.Remove();
        BalanceTablets(runtime, hiveTablet, sender);
        runtime.WaitFor("scatter balancer to finish", [&] { return finished; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(balancerStarted, expectBalancer);
        std::vector<ui32> expectedDepartures(numNodes, 0);
        for (ui32 source : expectedSources) {
            UNIT_ASSERT_LT(source, numNodes);
            expectedDepartures[source] = 1;
        }
        UNIT_ASSERT_EQUAL(departures, expectedDepartures);
        const auto finalTabletNodes = getTabletNodes();
        for (ui32 node = 0; node < numNodes; ++node) {
            for (ui32 part = 1; part < initial[node].size(); ++part) {
                UNIT_ASSERT_VALUES_EQUAL(finalTabletNodes.at(initial[node][part]), node);
            }
            UNIT_ASSERT_VALUES_EQUAL(finalTabletNodes.at(probes[node]), expectedDepartures[node] ? (node == 0 ? 1 : 0) : node);
        }
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceBelowHalf) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {10, 15, 20, 25, 30}, 0.1, 0.2, {1, 2, 3, 4});
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceUsesActualMinimum) {
        // The 60% node is exactly on the threshold and must not donate.
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {30, 40, 50, 60, 70}, 0.1, 0.5, {4});
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceAppliesUsageFloor) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {1, 2, 3, 4, 5}, 0.0175, 0.5, {3, 4});
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceMemory) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::Memory, {30, 40, 50, 60, 70}, 0.1, 0.5, {4});
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceNetwork) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::Network, {30, 40, 50, 60, 70}, 0.1, 0.5, {4});
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceUsesTabletMetricsSnapshot) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {30, 40, 50, 60, 70}, 0.1, 0.5, {4}, true, false, true);
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceAllowsEmptyRun) {
        // Only the 70% node passes the source threshold; both its tablets are
        // ignored. Other nodes still have movable probes, which must stay put.
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {30, 40, 50, 60, 70}, 0.1, 0.5, {}, true, true);
    }

    Y_UNIT_TEST(TestHiveScatterThresholdDoesNotExpandSourcesToFillBudget) {
        // MaxMovements=100 must not expand the original source list after the
        // two eligible probes have moved. Node 6 has no movable tablet.
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {1, 2, 3, 4, 5, 6}, 0.0175, 0.5, {3, 4}, true, true);
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceEmptyFilterDoesNotMeanAllNodes) {
        // In double arithmetic (.04 - .03) / .04 > .25, while .03 / .75
        // rounds to .04. No source passes the strict threshold. Never pass an
        // empty filter to the balancer: it means all live nodes there.
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {3, 4}, 0.03, 0.25, {}, false);
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceRejectsNegativeScatter) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {10, 15, 20, 25, 30}, 0.1, -0.2, {}, false);
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceDoesNotStartAtUnitScatter) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {10, 15, 20, 25, 30}, 0.1, 1.0, {}, false);
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceZeroScatter) {
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::CPU, {10, 15, 20, 25, 30}, 0.1, 0.0, {1, 2, 3, 4});
    }

    Y_UNIT_TEST(TestHiveScatterThresholdSourceCounterIgnoresUsageFloor) {
        // Counter loads are the counts of tablets. The compute-resource floor
        // of 90% must not suppress a Counter balancer or change its sources.
        TestHiveScatterThresholdSource(NHive::EResourceToBalance::Counter, {3, 4, 5, 6, 7}, 0.9, 0.5, {4});
    }

    Y_UNIT_TEST(TestHiveBalancerDifferentResources) {
        static constexpr ui64 TABLETS_PER_NODE = 4;
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, 2> {
            std::array<std::vector<ui64>, 2> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < 2),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            // Check even distribution
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0].size(), TABLETS_PER_NODE);
            UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1].size(), TABLETS_PER_NODE);
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (size_t i = 0; i < 2 * TABLETS_PER_NODE; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        auto initialDistribution = getDistribution();

        // report metrics: CPU for the first node, network for the second
        for (size_t i = 0; i < TABLETS_PER_NODE; ++i) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* cpu = metrics->Record.AddTabletMetrics();
            cpu->SetTabletID(initialDistribution[0][i]);
            cpu->MutableResourceUsage()->SetCPU(7'000'000 / TABLETS_PER_NODE);
            NKikimrHive::TTabletMetrics* network = metrics->Record.AddTabletMetrics();
            network->SetTabletID(initialDistribution[1][i]);
            network->MutableResourceUsage()->SetNetwork(700'000'000 / TABLETS_PER_NODE);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check that balancer made some movements
        auto newDistribution = getDistribution();
        ui64 movedToFirstNode = 0;
        for (auto tablet : newDistribution[0]) {
            if (std::find(initialDistribution[0].begin(), initialDistribution[0].end(), tablet) == initialDistribution[0].end()) {
                ++movedToFirstNode;
            }
        }
        UNIT_ASSERT_GT(movedToFirstNode, 0);
        UNIT_ASSERT_LE(movedToFirstNode, TABLETS_PER_NODE / 2);
    }

    using ENamedBalanceMode = NKikimrConfig::THiveConfig::TNamedResourceSettings::EBalanceMode;

    struct TNamedUsage {
        ui64 Value = 1;
        bool Transferable = true;
        ui64 CPU = 0;
    };
    static constexpr TNamedUsage NAMED_WAITING{.Value = 1, .Transferable = true};
    static constexpr TNamedUsage NAMED_RUNNING{.Value = 1, .Transferable = false};

    struct TNamedResourceBalancingResult {
        std::vector<ui64> Transferable; // tablets of the first node with transferable usage
        std::vector<ui64> NotTransferable; // tablets of the first node with usage which is not transferable
        std::vector<ui64> Other; // tablets of the first node without usage
        std::vector<ui64> MovedFromFirstNode;
        std::vector<ui64> MovedFromSecondNode;
    };

    struct TNamedResourceBalancingOptions {
        ENamedBalanceMode Mode = NKikimrConfig::THiveConfig::TNamedResourceSettings::SATURATION;
        // usage of the named resource (capacity of 2 on each node) by the tablets of each node, the rest have none
        std::vector<TNamedUsage> FirstNode;
        std::vector<TNamedUsage> SecondNode;
        // CPU of the tablets without the named resource
        ui64 FirstNodeOtherCPU = 0;
        ui64 SecondNodeOtherCPU = 0;
        bool BalanceCPU = false;
    };

    TNamedResourceBalancingResult RunNamedResourceBalancing(const TNamedResourceBalancingOptions& opts) {
        static constexpr ui64 TABLETS_PER_NODE = 4;
        UNIT_ASSERT(opts.FirstNode.size() <= TABLETS_PER_NODE);
        UNIT_ASSERT(opts.SecondNode.size() <= TABLETS_PER_NODE);
        const TString resource = NResourceBroker::MakeQueueResourceName("queue_cdc_initial_scan");
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [&](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            // only the named resource is balanced, unless asked otherwise
            app.HiveConfig.SetMinCounterScatterToBalance(1);
            app.HiveConfig.SetMinCPUScatterToBalance(opts.BalanceCPU ? 0.5 : 1);
            app.HiveConfig.SetMinMemoryScatterToBalance(1);
            app.HiveConfig.SetMinNetworkScatterToBalance(1);
            auto* settings = app.HiveConfig.AddNamedResources();
            settings->SetName(resource);
            settings->SetBalanceMode(opts.Mode);
            settings->SetMinScatterToBalance(0.4);
            settings->SetDefaultMaximum(2);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [&]() -> std::array<std::vector<ui64>, 2> {
            std::array<std::vector<ui64>, 2> nodeTablets = {};
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                UNIT_ASSERT(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < 2));
                nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }

        for (size_t i = 0; i < 2 * TABLETS_PER_NODE; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Dummy, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        auto initialDistribution = getDistribution();
        UNIT_ASSERT_VALUES_EQUAL(initialDistribution[0].size(), TABLETS_PER_NODE);
        UNIT_ASSERT_VALUES_EQUAL(initialDistribution[1].size(), TABLETS_PER_NODE);

        TNamedResourceBalancingResult result;
        {
            // hive accepts named resources only from the node of the tablet
            std::array<THolder<TEvHive::TEvTabletMetrics>, 2> nodeMetrics = {
                MakeHolder<TEvHive::TEvTabletMetrics>(), MakeHolder<TEvHive::TEvTabletMetrics>()};
            auto addUsage = [&](size_t nodeIndex, ui64 tabletId, std::optional<TNamedUsage> usage, ui64 otherCPU) {
                auto* tabletMetrics = nodeMetrics[nodeIndex]->Record.AddTabletMetrics();
                tabletMetrics->SetTabletID(tabletId);
                if (!usage) {
                    if (otherCPU) {
                        tabletMetrics->MutableResourceUsage()->SetCPU(otherCPU);
                    }
                    return;
                }
                if (usage->CPU) {
                    tabletMetrics->MutableResourceUsage()->SetCPU(usage->CPU);
                }
                auto* named = tabletMetrics->MutableResourceUsage()->AddNamedResources();
                named->SetName(resource);
                named->SetValue(usage->Value);
                if (!usage->Transferable) {
                    named->SetTransferable(false);
                }
            };
            for (size_t i = 0; i < TABLETS_PER_NODE; ++i) {
                ui64 tabletId = initialDistribution[0][i];
                if (i < opts.FirstNode.size()) {
                    addUsage(0, tabletId, opts.FirstNode[i], 0);
                    (opts.FirstNode[i].Transferable ? result.Transferable : result.NotTransferable).push_back(tabletId);
                } else {
                    addUsage(0, tabletId, std::nullopt, opts.FirstNodeOtherCPU);
                    result.Other.push_back(tabletId);
                }
            }
            for (size_t i = 0; i < TABLETS_PER_NODE; ++i) {
                ui64 tabletId = initialDistribution[1][i];
                if (i < opts.SecondNode.size()) {
                    addUsage(1, tabletId, opts.SecondNode[i], 0);
                } else {
                    addUsage(1, tabletId, std::nullopt, opts.SecondNodeOtherCPU);
                }
            }
            for (ui32 nodeIndex = 0; nodeIndex < 2; ++nodeIndex) {
                TActorId nodeSender = runtime.AllocateEdgeActor(nodeIndex);
                // the second time is a periodic resend by local, it must not change anything
                for (int attempt = 0; attempt < 2; ++attempt) {
                    auto ev = MakeHolder<TEvHive::TEvTabletMetrics>();
                    ev->Record = nodeMetrics[nodeIndex]->Record;
                    runtime.SendToPipe(hiveTablet, nodeSender, ev.Release(), nodeIndex, GetPipeConfigWithRetries());
                    TAutoPtr<IEventHandle> handle;
                    runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
                }
            }
        }

        for (int i = 0; i < 5; ++i) {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        auto newDistribution = getDistribution();
        for (auto tablet : initialDistribution[0]) {
            if (std::find(newDistribution[0].begin(), newDistribution[0].end(), tablet) == newDistribution[0].end()) {
                result.MovedFromFirstNode.push_back(tablet);
            }
        }
        for (auto tablet : initialDistribution[1]) {
            if (std::find(newDistribution[1].begin(), newDistribution[1].end(), tablet) == newDistribution[1].end()) {
                result.MovedFromSecondNode.push_back(tablet);
            }
        }
        return result;
    }

    static bool Contains(const std::vector<ui64>& tablets, ui64 tablet) {
        return std::find(tablets.begin(), tablets.end(), tablet) != tablets.end();
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceSaturation) {
        // first node: 2 running + 2 waiting with capacity of 2, second node is idle
        auto result = RunNamedResourceBalancing({
            .FirstNode = {NAMED_RUNNING, NAMED_RUNNING, NAMED_WAITING, NAMED_WAITING},
        });
        // exactly the waiting tablets are moved, running ones stay
        auto moved = result.MovedFromFirstNode;
        auto waiting = result.Transferable;
        std::sort(moved.begin(), moved.end());
        std::sort(waiting.begin(), waiting.end());
        UNIT_ASSERT_VALUES_EQUAL(moved, waiting);
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceSaturationPartialCapacity) {
        // second node has room for one more task only
        auto result = RunNamedResourceBalancing({
            .FirstNode = {NAMED_RUNNING, NAMED_RUNNING, NAMED_WAITING, NAMED_WAITING},
            .SecondNode = {NAMED_RUNNING},
        });
        UNIT_ASSERT_VALUES_EQUAL(result.MovedFromFirstNode.size(), 1);
        UNIT_ASSERT(Contains(result.Transferable, result.MovedFromFirstNode[0]));
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceSaturationPartialOverflow) {
        // 4 of 2 on the first node, 1 of 2 on the second: moving the tablet with 2 waiting tasks
        // overfills the second node, but reduces the total amount of waiting work
        auto result = RunNamedResourceBalancing({
            .FirstNode = {NAMED_RUNNING, NAMED_RUNNING, TNamedUsage{.Value = 2, .Transferable = true}},
            .SecondNode = {NAMED_RUNNING},
        });
        UNIT_ASSERT_VALUES_EQUAL(result.MovedFromFirstNode, result.Transferable);
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceMixedNotMoved) {
        // a tablet with both running and waiting work is not moved, it would interrupt the running one
        auto result = RunNamedResourceBalancing({
            .FirstNode = {TNamedUsage{.Value = 2, .Transferable = false}, TNamedUsage{.Value = 2, .Transferable = false}, NAMED_WAITING},
        });
        UNIT_ASSERT_VALUES_EQUAL(result.MovedFromFirstNode, result.Transferable);
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceAllSaturated) {
        // second node is fully busy as well: nowhere to move
        auto result = RunNamedResourceBalancing({
            .FirstNode = {NAMED_RUNNING, NAMED_RUNNING, NAMED_WAITING, NAMED_WAITING},
            .SecondNode = {NAMED_RUNNING, NAMED_RUNNING},
        });
        UNIT_ASSERT(result.MovedFromFirstNode.empty());
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceNoBalance) {
        auto result = RunNamedResourceBalancing({
            .Mode = NKikimrConfig::THiveConfig::TNamedResourceSettings::NO_BALANCE,
            .FirstNode = {NAMED_RUNNING, NAMED_RUNNING, NAMED_WAITING, NAMED_WAITING},
        });
        UNIT_ASSERT(result.MovedFromFirstNode.empty());
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceScatter) {
        // first node: 1 running + 3 waiting, usage 2.0 vs 0.0 on the second node
        auto result = RunNamedResourceBalancing({
            .Mode = NKikimrConfig::THiveConfig::TNamedResourceSettings::SCATTER,
            .FirstNode = {NAMED_RUNNING, NAMED_WAITING, NAMED_WAITING, NAMED_WAITING},
        });
        // moves stop once the usage is even: 1 + 3 -> 2 + 2
        UNIT_ASSERT_VALUES_EQUAL(result.MovedFromFirstNode.size(), 2);
        for (auto tablet : result.MovedFromFirstNode) {
            UNIT_ASSERT(Contains(result.Transferable, tablet));
        }
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerNamedResourceKeepsCPUBalance) {
        // the second node has free slots, but is busy with CPU: moving the waiting tablets there would worsen
        // the CPU balance, which the named resource balancer must not do
        auto result = RunNamedResourceBalancing({
            .FirstNode = {NAMED_RUNNING, NAMED_RUNNING, TNamedUsage{.Value = 1, .Transferable = true, .CPU = 1'000'000}},
            .SecondNodeOtherCPU = 2'000'000,
        });
        UNIT_ASSERT(result.MovedFromFirstNode.empty());
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerCPUKeepsNamedResourceBalance) {
        // CPU is unbalanced, but the only tablets with CPU on the first node wait in the queue
        // which is full on the second node: moving them there would make them wait there as well
        auto result = RunNamedResourceBalancing({
            .FirstNode = {
                TNamedUsage{.Value = 1, .Transferable = true, .CPU = 2'000'000},
                TNamedUsage{.Value = 1, .Transferable = true, .CPU = 2'000'000},
            },
            .SecondNode = {NAMED_RUNNING, NAMED_RUNNING},
            .BalanceCPU = true,
        });
        UNIT_ASSERT(result.MovedFromFirstNode.empty());
        UNIT_ASSERT(result.MovedFromSecondNode.empty());
    }

    Y_UNIT_TEST(TestHiveBalancerCPUIgnoresUnrelatedNamedResource) {
        // tablets without the named resource are balanced by CPU even if the queue on the target is full
        auto result = RunNamedResourceBalancing({
            .SecondNode = {NAMED_RUNNING, NAMED_RUNNING},
            .FirstNodeOtherCPU = 2'000'000,
            .BalanceCPU = true,
        });
        UNIT_ASSERT_GT(result.MovedFromFirstNode.size(), 0);
    }

    // Three nodes with capacity of 2 for the named resource: up to 2 tablets of the first node wait in the queue,
    // the queue of the second node is full, the queue of the third one is full or idle.
    // Drains the first node and returns the tablets which waited, with the indexes of the nodes they moved to.
    std::vector<std::pair<ui64, int>> RunNamedResourceDrain(bool thirdNodeFull) {
        static constexpr int NUM_NODES = 3;
        static constexpr int NUM_TABLETS = 9;
        const TString resource = NResourceBroker::MakeQueueResourceName("queue_cdc_initial_scan");
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [&](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMinCounterScatterToBalance(1);
            app.HiveConfig.SetMinCPUScatterToBalance(1);
            app.HiveConfig.SetMinMemoryScatterToBalance(1);
            app.HiveConfig.SetMinNetworkScatterToBalance(1);
            auto* settings = app.HiveConfig.AddNamedResources();
            settings->SetName(resource);
            settings->SetBalanceMode(NKikimrConfig::THiveConfig::TNamedResourceSettings::SATURATION);
            settings->SetDefaultMaximum(2);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [&]() -> std::array<std::vector<ui64>, NUM_NODES> {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                int index = (int)tablet.GetNodeID() - nodeBase;
                UNIT_ASSERT(index >= 0 && index < NUM_NODES);
                nodeTablets[index].push_back(tablet.GetTabletID());
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Dummy, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        auto initialDistribution = getDistribution();
        for (int i = 0; i < NUM_NODES; ++i) {
            UNIT_ASSERT_GE(initialDistribution[i].size(), 2);
        }
        std::vector<ui64> waiting;
        {
            // hive accepts named resources only from the node of the tablet
            std::array<THolder<TEvHive::TEvTabletMetrics>, NUM_NODES> nodeMetrics;
            for (auto& metrics : nodeMetrics) {
                metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            }
            auto addUsage = [&](size_t nodeIndex, ui64 tabletId, bool transferable) {
                auto* tabletMetrics = nodeMetrics[nodeIndex]->Record.AddTabletMetrics();
                tabletMetrics->SetTabletID(tabletId);
                auto* named = tabletMetrics->MutableResourceUsage()->AddNamedResources();
                named->SetName(resource);
                named->SetValue(1);
                if (!transferable) {
                    named->SetTransferable(false);
                }
            };
            for (int i = 0; i < 2; ++i) {
                waiting.push_back(initialDistribution[0][i]);
                addUsage(0, initialDistribution[0][i], true);
                addUsage(1, initialDistribution[1][i], false);
                if (thirdNodeFull) {
                    addUsage(2, initialDistribution[2][i], false);
                }
            }
            for (ui32 nodeIndex = 0; nodeIndex < NUM_NODES; ++nodeIndex) {
                TActorId nodeSender = runtime.AllocateEdgeActor(nodeIndex);
                runtime.SendToPipe(hiveTablet, nodeSender, nodeMetrics[nodeIndex].Release(), nodeIndex, GetPipeConfigWithRetries());
                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
            }
        }

        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvDrainNode(runtime.GetNodeId(0)));
            TAutoPtr<IEventHandle> handle;
            auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
        }

        auto newDistribution = getDistribution();
        UNIT_ASSERT_VALUES_EQUAL(newDistribution[0].size(), 0);
        std::vector<std::pair<ui64, int>> result;
        for (ui64 tabletId : waiting) {
            for (int i = 0; i < NUM_NODES; ++i) {
                if (Contains(newDistribution[i], tabletId)) {
                    result.emplace_back(tabletId, i);
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(result.size(), waiting.size());
        return result;
    }

    Y_UNIT_TEST(TestDrainNamedResourcePrefersFreeQueue) {
        // the waiting tablets go to the node with free slots in the queue
        for (const auto& [tabletId, nodeIndex] : RunNamedResourceDrain(false)) {
            UNIT_ASSERT_VALUES_EQUAL_C(nodeIndex, 2, "tablet " << tabletId);
        }
    }

    Y_UNIT_TEST(TestDrainNamedResourceAllQueuesFull) {
        // full queues do not prevent the drain, see RunNamedResourceDrain
        RunNamedResourceDrain(true);
    }

    Y_UNIT_TEST(TestNamedResourcesPersistence) {
        const TString resource = NResourceBroker::MakeQueueResourceName("queue_cdc_initial_scan");
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 1);
            runtime.DispatchEvents(options);
        }
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        auto reportUsage = [&](ui64 value, bool transferable) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            auto* tabletMetrics = metrics->Record.AddTabletMetrics();
            tabletMetrics->SetTabletID(tabletId);
            auto* named = tabletMetrics->MutableResourceUsage()->AddNamedResources();
            named->SetName(resource);
            named->SetValue(value);
            if (!transferable) {
                named->SetTransferable(false);
            }
            runtime.SendToPipe(hiveTablet, sender, metrics.Release());
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
            // let the metrics be persisted
            runtime.SimulateSleep(TDuration::Seconds(1));
        };

        auto getUsage = [&]() -> std::optional<NKikimrTabletBase::TNamedResource> {
            THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
            request->Record.SetTabletID(tabletId);
            request->Record.SetReturnMetrics(true);
            runtime.SendToPipe(hiveTablet, sender, request.Release());
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
            for (const auto& named : response->Record.GetTablets(0).GetMetrics().GetNamedResources()) {
                if (named.GetName() == resource) {
                    return named;
                }
            }
            return std::nullopt;
        };

        // the first report is persisted along with the rest of the new tablet metrics, the second one
        // changes the named resource only
        reportUsage(1, true);
        reportUsage(3, false);
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));
        {
            auto usage = getUsage();
            UNIT_ASSERT(usage);
            UNIT_ASSERT_VALUES_EQUAL(usage->GetValue(), 3);
            UNIT_ASSERT_VALUES_EQUAL(usage->GetTransferable(), false);
            UNIT_ASSERT(!usage->HasEstimateDeadline());
        }

        // a restart carries the whole value over as an estimate, which survives a reboot of hive as well
        RebootTablet(runtime, tabletId, runtime.AllocateEdgeActor(0));
        MakeSureTabletIsUp(runtime, tabletId, 0);
        runtime.SimulateSleep(TDuration::Seconds(1));
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));
        {
            auto usage = getUsage();
            UNIT_ASSERT(usage);
            UNIT_ASSERT_VALUES_EQUAL(usage->GetValue(), 3);
            UNIT_ASSERT_VALUES_EQUAL(usage->GetTransferable(), false);
            UNIT_ASSERT(usage->HasEstimateDeadline());
        }
        // nobody reports it: the estimate expires
        runtime.SimulateSleep(NHive::NAMED_RESOURCE_ESTIMATE_TIMEOUT + TDuration::Seconds(10));
        UNIT_ASSERT(!getUsage());
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));
        UNIT_ASSERT(!getUsage());

        reportUsage(3, true);
        {
            auto usage = getUsage();
            UNIT_ASSERT(usage);
            UNIT_ASSERT_VALUES_EQUAL(usage->GetTransferable(), true);
        }
        reportUsage(0, true);
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));
        UNIT_ASSERT(!getUsage());
    }

    Y_UNIT_TEST(TestNamedResourcesReportedByLocal) {
        // resource broker -> local -> hive
        const TString resource = NResourceBroker::MakeQueueResourceName("queue_cdc_initial_scan");
        TTestBasicRuntime runtime(1, false);
        // Local polls the broker and sends metrics on schedule, but schedules are enabled for Local only after
        // it has registered its child actors: enable them for all actors registered by Local and its descendants
        THashSet<TActorId> localActors;
        auto prevObserver = runtime.SetRegistrationObserverFunc([&localActors](TTestActorRuntimeBase& rt, const TActorId& parentId, const TActorId& actorId) {
            TTestActorRuntimeBase::DefaultRegistrationObserver(rt, parentId, actorId);
            if (parentId == rt.GetLocalServiceId(MakeLocalID(rt.GetNodeId(0)), 0) || localActors.contains(parentId)) {
                localActors.insert(actorId);
                rt.EnableScheduleForActor(actorId, true);
            }
        });
        Y_UNUSED(prevObserver);
        Setup(runtime, true);
        {
            // hive tests do not set up a resource broker by default
            TActorId brokerId = runtime.Register(NResourceBroker::CreateResourceBrokerActor(
                NResourceBroker::MakeDefaultConfig(), runtime.GetDynamicCounters(0)), 0);
            runtime.RegisterService(NResourceBroker::MakeResourceBrokerID(), brokerId, 0);
        }
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 1);
            runtime.DispatchEvents(options);
        }
        std::vector<ui64> tabletIds;
        for (ui64 i = 0; i < 2; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Dummy, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
            tabletIds.push_back(tabletId);
        }

        auto getUsage = [&](ui64 tabletId) -> std::optional<NKikimrTabletBase::TNamedResource> {
            THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
            request->Record.SetTabletID(tabletId);
            request->Record.SetReturnMetrics(true);
            runtime.SendToPipe(hiveTablet, sender, request.Release());
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
            for (const auto& named : response->Record.GetTablets(0).GetMetrics().GetNamedResources()) {
                if (named.GetName() == resource) {
                    return named;
                }
            }
            return std::nullopt;
        };

        // the queue runs 2 tasks at a time by default: the first tablet runs 2 tasks and has one more waiting,
        // the task of the second tablet waits
        TActorId taskOwner = runtime.AllocateEdgeActor(0);
        const std::vector<ui64> taskTablets = {tabletIds[0], tabletIds[0], tabletIds[1], tabletIds[0]};
        for (ui64 taskId = 1; taskId <= taskTablets.size(); ++taskId) {
            auto submit = MakeHolder<NResourceBroker::TEvResourceBroker::TEvSubmitTask>(
                taskId, TStringBuilder() << "scan-" << taskId, NResourceBroker::TResourceValues{{1, 0}}, "cdc_initial_scan", 10, nullptr);
            submit->SetOwner(taskTablets[taskId - 1]);
            runtime.Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), taskOwner, submit.Release()), 0);
        }

        std::optional<NKikimrTabletBase::TNamedResource> usage;
        std::optional<NKikimrTabletBase::TNamedResource> waitingUsage;
        for (int i = 0; i < 30 && !(usage && waitingUsage); ++i) {
            runtime.SimulateSleep(TDuration::Seconds(1));
            usage = getUsage(tabletIds[0]);
            waitingUsage = getUsage(tabletIds[1]);
        }
        UNIT_ASSERT_C(usage && waitingUsage, "queue usage was not reported to hive");
        // running work makes the tablet not transferable
        UNIT_ASSERT_VALUES_EQUAL(usage->GetValue(), 3);
        UNIT_ASSERT_VALUES_EQUAL(usage->GetTransferable(), false);
        UNIT_ASSERT_VALUES_EQUAL(waitingUsage->GetValue(), 1);
        UNIT_ASSERT_VALUES_EQUAL(waitingUsage->GetTransferable(), true);

        // the work is gone: usage disappears
        runtime.Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), taskOwner, new NResourceBroker::TEvResourceBroker::TEvNotifyActorDied), 0);
        for (int i = 0; i < 30 && (usage || waitingUsage); ++i) {
            runtime.SimulateSleep(TDuration::Seconds(1));
            usage = getUsage(tabletIds[0]);
            waitingUsage = getUsage(tabletIds[1]);
        }
        UNIT_ASSERT_C(!usage && !waitingUsage, "queue usage was not removed in hive");

        // a lost update, e.g. a zero acked by hive but not persisted before its restart: local resends
        // the names it has reported, zeros included, and repairs it
        {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            auto* tabletMetrics = metrics->Record.AddTabletMetrics();
            tabletMetrics->SetTabletID(tabletIds[0]);
            auto* named = tabletMetrics->MutableResourceUsage()->AddNamedResources();
            named->SetName(resource);
            named->SetValue(3);
            runtime.SendToPipe(hiveTablet, sender, metrics.Release());
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
        }
        usage = getUsage(tabletIds[0]);
        UNIT_ASSERT_C(usage, "stale value was not accepted by hive");
        UNIT_ASSERT_VALUES_EQUAL(usage->GetValue(), 3);
        for (int i = 0; i < 90 && usage; ++i) {
            runtime.SimulateSleep(TDuration::Seconds(1));
            usage = getUsage(tabletIds[0]);
        }
        UNIT_ASSERT_C(!usage, "lost update was not repaired by local");
    }

    // resource broker -> local -> hive, with the tracking controlled by THiveConfig.TrackResourceBrokerUsage
    struct TNamedResourcesTrackingTest {
        const TString Resource = NResourceBroker::MakeQueueResourceName("queue_cdc_initial_scan");
        const ui64 HiveTablet = MakeDefaultHiveID();
        const ui64 TesterTablet = MakeTabletID(false, 1);
        TTestBasicRuntime Runtime{1, false};
        THashSet<TActorId> LocalActors;
        NHive::TTestHive* LiveHive = nullptr;
        TActorId Sender;
        TActorId TaskOwner;
        ui64 TabletId = 0;
        ui32 QueueUsageRequests = 0;
        TTestActorRuntime::TEventObserverHolder QueueUsageRequestObserver;

        explicit TNamedResourcesTrackingTest(bool trackResourceBrokerUsage)
            : QueueUsageRequestObserver(Runtime.AddObserver<NResourceBroker::TEvResourceBroker::TEvQueueUsageRequest>([this](auto&) {
                ++QueueUsageRequests;
            }))
        {
            // see TestNamedResourcesReportedByLocal
            Runtime.SetRegistrationObserverFunc([this](TTestActorRuntimeBase& rt, const TActorId& parentId, const TActorId& actorId) {
                TTestActorRuntimeBase::DefaultRegistrationObserver(rt, parentId, actorId);
                if (parentId == rt.GetLocalServiceId(MakeLocalID(rt.GetNodeId(0)), 0) || LocalActors.contains(parentId)) {
                    LocalActors.insert(actorId);
                    rt.EnableScheduleForActor(actorId, true);
                }
            });
            Setup(Runtime, true, 1, [trackResourceBrokerUsage](TAppPrepare& app) {
                app.HiveConfig.SetTrackResourceBrokerUsage(trackResourceBrokerUsage);
            });
            TActorId brokerId = Runtime.Register(NResourceBroker::CreateResourceBrokerActor(
                NResourceBroker::MakeDefaultConfig(), Runtime.GetDynamicCounters(0)), 0);
            Runtime.RegisterService(NResourceBroker::MakeResourceBrokerID(), brokerId, 0);
            Sender = Runtime.AllocateEdgeActor();
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive),
                [this](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                    LiveHive = new NHive::TTestHive(info, tablet);
                    return LiveHive;
                });
            {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvLocal::EvStatus, 1);
                Runtime.DispatchEvents(options);
            }
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(TesterTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
            TabletId = SendCreateTestTablet(Runtime, HiveTablet, TesterTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(Runtime, TabletId, 0);

            // more tasks than the queue runs at a time: some run, some wait
            TaskOwner = Runtime.AllocateEdgeActor(0);
            for (ui64 taskId = 1; taskId <= 3; ++taskId) {
                auto submit = MakeHolder<NResourceBroker::TEvResourceBroker::TEvSubmitTask>(
                    taskId, TStringBuilder() << "scan-" << taskId, NResourceBroker::TResourceValues{{1, 0}}, "cdc_initial_scan", 10, nullptr);
                submit->SetOwner(TabletId);
                Runtime.Send(new IEventHandle(NResourceBroker::MakeResourceBrokerID(), TaskOwner, submit.Release()), 0);
            }
        }

        // non-zero usage of the queue by the tablet, as known to hive
        ui64 GetUsage() {
            THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
            request->Record.SetTabletID(TabletId);
            request->Record.SetReturnMetrics(true);
            Runtime.SendToPipe(HiveTablet, Sender, request.Release());
            TAutoPtr<IEventHandle> handle;
            auto* response = Runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
            for (const auto& named : response->Record.GetTablets(0).GetMetrics().GetNamedResources()) {
                if (named.GetName() == Resource) {
                    return named.GetValue();
                }
            }
            return 0;
        }

        bool HasMaximum() {
            return Runtime.RunCall([&] {
                return LiveHive->Node(Runtime.GetNodeId(0)).NamedResourceMaximum.contains(Resource);
            });
        }

        void SetTracking(bool trackResourceBrokerUsage) {
            // a restarted hive takes its config from AppData
            Runtime.GetAppData(0).HiveConfig.SetTrackResourceBrokerUsage(trackResourceBrokerUsage);
            Runtime.RunCall([&] {
                LiveHive->UpdateConfig([&](auto& config) { config.SetTrackResourceBrokerUsage(trackResourceBrokerUsage); });
                return 0;
            });
        }

        void WaitFor(const TString& description, std::function<bool()> condition) {
            for (int i = 0; i < 30 && !condition(); ++i) {
                Runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_ASSERT_C(condition(), description);
        }
    };

    Y_UNIT_TEST(TestNamedResourcesTrackingDisabled) {
        TNamedResourcesTrackingTest test(false);
        // the poll made on startup, before the settings arrive from hive, is not reported: see below
        const ui32 requests = test.QueueUsageRequests;
        test.Runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(test.GetUsage(), 0);
        UNIT_ASSERT(!test.HasMaximum());
        UNIT_ASSERT_VALUES_EQUAL(test.QueueUsageRequests, requests);
    }

    Y_UNIT_TEST(TestNamedResourcesTrackingToggled) {
        TNamedResourcesTrackingTest test(true);
        test.WaitFor("queue usage was not reported to hive", [&] { return test.GetUsage() == 3 && test.HasMaximum(); });
        UNIT_ASSERT_GT(test.QueueUsageRequests, 0); // the observer sees the polls

        // the tasks are still there, but the reported usage and maximum are reset and the broker is not polled
        test.SetTracking(false);
        test.WaitFor("queue usage was not reset in hive", [&] { return test.GetUsage() == 0 && !test.HasMaximum(); });
        const ui32 requests = test.QueueUsageRequests;
        test.Runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(test.QueueUsageRequests, requests);
        UNIT_ASSERT_VALUES_EQUAL(test.GetUsage(), 0);

        // a zero acked by hive, but lost on its restart before persisted (TTxProcessTabletMetrics):
        // nothing repairs the stale value while connected, local resends the zeros on reconnect
        {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            auto* tabletMetrics = metrics->Record.AddTabletMetrics();
            tabletMetrics->SetTabletID(test.TabletId);
            auto* named = tabletMetrics->MutableResourceUsage()->AddNamedResources();
            named->SetName(test.Resource);
            named->SetValue(3);
            test.Runtime.SendToPipe(test.HiveTablet, test.Sender, metrics.Release());
            TAutoPtr<IEventHandle> handle;
            test.Runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
        }
        test.Runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(test.GetUsage(), 3);
        RebootTablet(test.Runtime, test.HiveTablet, test.Sender);
        test.WaitFor("stale queue usage was not reset after hive restart", [&] { return test.GetUsage() == 0; });
        UNIT_ASSERT_VALUES_EQUAL(test.QueueUsageRequests, requests);

        test.SetTracking(true);
        test.WaitFor("queue usage was not reported to hive again", [&] { return test.GetUsage() == 3 && test.HasMaximum(); });
    }

    Y_UNIT_TEST(TestExcludeSharedCacheFromNodeMemoryUsage) {
        constexpr ui64 allocated = 10ull << 30;
        constexpr ui64 sharedCache = 4ull << 30;
        const ui64 hiveTablet = MakeDefaultHiveID();
        TTestBasicRuntime runtime(1, false);
        THashSet<TActorId> localActors;
        NHive::TTestHive* liveHive = nullptr;
        ui64 reportedMemory = 0;
        double reportedNodeUsage = 0;
        auto systemUsage = runtime.AddObserver<NNodeWhiteboard::TEvWhiteboard::TEvSystemStateResponse>([&](auto& ev) {
            for (auto& info : *ev->Get()->Record.MutableSystemStateInfo()) {
                info.SetMemoryUsedInAlloc(allocated);
                info.SetMemoryLimit(64ull << 30);
                info.MutableSharedCacheStats()->SetUsedBytes(sharedCache);
                for (auto& pool : *info.MutablePoolStats()) {
                    pool.set_usage(0);
                }
            }
        });
        auto capture = runtime.AddObserver<TEvHive::TEvTabletMetrics>([&](auto& ev) {
            reportedMemory = ev->Get()->Record.GetTotalResourceUsage().GetMemory();
            reportedNodeUsage = ev->Get()->Record.GetTotalNodeUsage();
        });
        // see TestNamedResourcesReportedByLocal
        runtime.SetRegistrationObserverFunc([&](TTestActorRuntimeBase& rt, const TActorId& parentId, const TActorId& actorId) {
            TTestActorRuntimeBase::DefaultRegistrationObserver(rt, parentId, actorId);
            if (parentId == rt.GetLocalServiceId(MakeLocalID(rt.GetNodeId(0)), 0) || localActors.contains(parentId)) {
                localActors.insert(actorId);
                rt.EnableScheduleForActor(actorId, true);
            }
        });
        Setup(runtime, true, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
            [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                liveHive = new NHive::TTestHive(info, tablet);
                return liveHive;
            });
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 1);
            runtime.DispatchEvents(options);
        }
        auto setExclude = [&](bool exclude) {
            runtime.RunCall([&] {
                liveHive->UpdateConfig([&](auto& config) { config.SetExcludeSharedCacheFromNodeMemoryUsage(exclude); });
                return 0;
            });
        };
        auto waitFor = [&](ui64 memory) {
            for (int i = 0; i < 30 && reportedMemory != memory; ++i) {
                runtime.SimulateSleep(TDuration::Seconds(1));
            }
            UNIT_ASSERT_VALUES_EQUAL(reportedMemory, memory);
            UNIT_ASSERT_DOUBLES_EQUAL(reportedNodeUsage, static_cast<double>(memory) / (64ull << 30), 1e-9);
        };

        waitFor(allocated);
        setExclude(true);
        waitFor(allocated - sharedCache);
        setExclude(false);
        waitFor(allocated);
    }

    Y_UNIT_TEST(TestNamedResourcesIgnoredFromOtherNode) {
        const TString resource = NResourceBroker::MakeQueueResourceName("queue_cdc_initial_scan");
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        ui32 tabletNodeIndex = 0;
        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.TabletsSize(), 1);
            tabletNodeIndex = response->Record.GetTablets(0).GetNodeID() - runtime.GetNodeId(0);
            UNIT_ASSERT(tabletNodeIndex < 2);
        }

        auto reportUsage = [&](ui32 nodeIndex) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            auto* tabletMetrics = metrics->Record.AddTabletMetrics();
            tabletMetrics->SetTabletID(tabletId);
            auto* named = tabletMetrics->MutableResourceUsage()->AddNamedResources();
            named->SetName(resource);
            named->SetValue(3);
            TActorId nodeSender = runtime.AllocateEdgeActor(nodeIndex);
            runtime.SendToPipe(hiveTablet, nodeSender, metrics.Release(), nodeIndex, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
        };
        auto getValue = [&]() -> ui64 {
            THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
            request->Record.SetTabletID(tabletId);
            request->Record.SetReturnMetrics(true);
            runtime.SendToPipe(hiveTablet, sender, request.Release());
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const auto& named : response->Record.GetTablets(0).GetMetrics().GetNamedResources()) {
                if (named.GetName() == resource) {
                    return named.GetValue();
                }
            }
            return 0;
        };

        // e.g. a late report from the previous node of a moved tablet
        reportUsage(1 - tabletNodeIndex);
        UNIT_ASSERT_VALUES_EQUAL(getValue(), 0);
        reportUsage(tabletNodeIndex);
        UNIT_ASSERT_VALUES_EQUAL(getValue(), 3);
    }

    Y_UNIT_TEST(TestHiveBalancerDifferentResources2) {
        // Tablets on node 1 report high network usage but cannot be moved
        // other tablets have default low metrics
        // Nothing should be moved!
        static constexpr ui64 TABLETS_PER_NODE = 5;
        static constexpr ui64 NUM_NODES = 3;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, NUM_NODES> {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < 3),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            for (auto& tablets : nodeTablets) {
                std::sort(tablets.begin(), tablets.end());
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (size_t i = 0; i < NUM_NODES * TABLETS_PER_NODE; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            if (i % NUM_NODES == 0) {
                ev->Record.AddAllowedNodeIDs(nodeBase);
            }
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // Check initial distribution
        auto initialDistribution = getDistribution();
        for (size_t i = 0; i < NUM_NODES; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(initialDistribution[i].size(), TABLETS_PER_NODE);
        }

        for (auto tabletId : initialDistribution[0]) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* cpu = metrics->Record.AddTabletMetrics();
            cpu->SetTabletID(tabletId);
            cpu->MutableResourceUsage()->SetCPU(1'500'000);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check nothing happened
        auto newDistribution = getDistribution();
        UNIT_ASSERT_EQUAL(initialDistribution, newDistribution);
    }

    Y_UNIT_TEST(TestHiveNoBalancingWithLowResourceUsage) {
        static constexpr ui64 NUM_NODES = 5;
        static constexpr ui64 NUM_TABLETS = 100;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMetricsWindowSize(1);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, NUM_NODES> {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        tablets.reserve(NUM_TABLETS);
        for (size_t i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
            tablets.push_back(tabletId);
        }

        auto initialDistribution = getDistribution();

        // report small metrics for some tablets
        auto rand = CreateDeterministicRandomProvider(777);
        for (auto tablet : tablets) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablet);
            if (rand->GenRand() % 2) {
                metric->MutableResourceUsage()->SetCPU(1001); // 1% core
                metric->MutableResourceUsage()->SetMemory(150'000); // 150kb
            } else {
                metric->MutableResourceUsage()->SetCPU(999);
                metric->MutableResourceUsage()->SetMemory(100'000);
            }

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check that balancer moved no tablets
        auto newDistribution = getDistribution();

        UNIT_ASSERT_EQUAL(initialDistribution, newDistribution);

        {
            auto request = std::make_unique<TEvHive::TEvRequestHiveDomainStats>();
            request->Record.SetReturnMetrics(true);
            runtime.SendToPipe(hiveTablet, senderA, request.release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveDomainStats* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveDomainStats>(handle);
            ui64 totalCounter = response->Record.GetDomainStats(0).GetMetrics().GetCounter();
            UNIT_ASSERT_VALUES_EQUAL(totalCounter, 0);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerUselessNeighbourMoves) {
        // 7 tablets of same object, 3 nodes, one of nodes cannot run them
        // distribution should be (4, 3, 0)
        // this should trigger balancer, but not lead to any moves
        static constexpr ui64 NUM_NODES = 3;
        static constexpr ui64 NUM_TABLETS = 7;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMetricsWindowSize(1);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, NUM_NODES> {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        tablets.reserve(NUM_TABLETS);
        for (size_t i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(1);
            ev->Record.AddAllowedNodeIDs(nodeBase);
            ev->Record.AddAllowedNodeIDs(nodeBase + 1);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
            tablets.push_back(tabletId);
        }

        auto initialDistribution = getDistribution();

        for (auto tablet : tablets) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablet);
            metric->MutableResourceUsage()->SetCPU(0);
            metric->MutableResourceUsage()->SetMemory(0);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check that balancer moved no tablets
        auto newDistribution = getDistribution();

        UNIT_ASSERT_EQUAL(initialDistribution, newDistribution);
    }

    Y_UNIT_TEST(TestHiveBalancerWithImmovableTablets) {
        static constexpr ui64 TABLETS_PER_NODE = 10;
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            // Loads are 150%, 30%, and nearly 0%. Keep the 30% donor above
            // the source threshold: 0.1 / (1 - 0.5) = 20%.
            app.HiveConfig.SetMinNodeUsageToBalance(0.1);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, 3> {
            std::array<std::vector<ui64>, 3> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < 3),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, 2);
            runtime.DispatchEvents(options);
        }

        // every 3rd tablet is tied to the first node
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (size_t i = 0; i < 3 * TABLETS_PER_NODE; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            if (i % 3 == 0) {
                ev->Record.AddAllowedNodeIDs(nodeBase);
            }
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        // Check initial distribution
        auto initialDistribution = getDistribution();
        for (size_t i = 0; i < 3; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(initialDistribution[i].size(), TABLETS_PER_NODE);
        }

        // report metrics for all tablets on first node, and two tablets on second node
        std::vector<ui64> tabletsWithMetrics = initialDistribution[0];
        tabletsWithMetrics.push_back(initialDistribution[1][0]);
        tabletsWithMetrics.push_back(initialDistribution[1][1]);
        for (auto tabletId : tabletsWithMetrics) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* cpu = metrics->Record.AddTabletMetrics();
            cpu->SetTabletID(tabletId);
            cpu->MutableResourceUsage()->SetCPU(1'500'000);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvRestartComplete);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check that a tablet was moved from the second node to the third
        auto newDistribution = getDistribution();
        UNIT_ASSERT_VALUES_EQUAL(newDistribution[0].size(), TABLETS_PER_NODE);
        UNIT_ASSERT_VALUES_EQUAL(newDistribution[1].size(), TABLETS_PER_NODE - 1);
        UNIT_ASSERT_VALUES_EQUAL(newDistribution[2].size(), TABLETS_PER_NODE + 1);
    }

    Y_UNIT_TEST(TestHiveBalancerHighUsage) {
        static constexpr ui64 NUM_NODES = 2;
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, NUM_NODES> {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (size_t i = 0; i < 2; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        auto initialDistribution = getDistribution();

        std::array<double, NUM_NODES> usages = {.89, .91};
        for (ui32 i = 0; i < 2; ++i) {
            for (ui32 node = 0; node < NUM_NODES; ++node) {
                TActorId sender = runtime.AllocateEdgeActor(node);
                THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                metrics->Record.SetTotalNodeUsage(usages[node]);

                runtime.SendToPipe(hiveTablet, sender, metrics.Release(), node);
            }
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check that balancer moved no tablets
        auto newDistribution = getDistribution();

        UNIT_ASSERT_EQUAL(initialDistribution, newDistribution);
    }

    Y_UNIT_TEST(TestHiveBalancerHighUsageAndColumnShards) {
        static constexpr ui64 NUM_NODES = 2;
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> std::array<std::vector<ui64>, NUM_NODES> {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        SendKillLocal(runtime, 1);

        TTabletTypes::EType tabletType = TTabletTypes::ColumnShard;
        for (size_t i = 0; i < 2; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        {
            TActorId sender = runtime.AllocateEdgeActor(0);
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            metrics->Record.SetTotalNodeUsage(.95);

            runtime.SendToPipe(hiveTablet, sender, metrics.Release(), 0);
        }
        CreateLocal(runtime, 1);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut, 2);
            runtime.DispatchEvents(options, TDuration::Seconds(10));
        }

        // Check that balancer moved a tablet
        auto newDistribution = getDistribution();

        UNIT_ASSERT_VALUES_EQUAL(newDistribution[0].size(), newDistribution[1].size());
    }

    Y_UNIT_TEST(TestHiveBalancerOneTabletHighUsage) {
        static constexpr ui64 NUM_NODES = 4;
        static constexpr ui64 NUM_TABLETS = NUM_NODES * NUM_NODES;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(3);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMinPeriodBetweenEmergencyBalance(0);
            app.HiveConfig.SetMinPeriodBetweenBalance(0);
            app.HiveConfig.SetMinNetworkScatterToBalance(0.1);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        using TDistribution = std::array<std::vector<ui64>, NUM_NODES>;
        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> TDistribution {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetNodeID() == 0) {
                        continue;
                    }
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        auto tabletNode = [](const TDistribution& distribution, ui64 tabletId) -> std::optional<size_t> {
            auto hasTablet = [tabletId](const std::vector<ui64>& tablets) {
                return std::find(tablets.begin(), tablets.end(), tabletId) != tablets.end();
            };
            auto it = std::find_if(distribution.begin(), distribution.end(), hasTablet);
            if (it == distribution.end()) {
                return std::nullopt;
            }
            return it - distribution.begin();
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        tablets.reserve(NUM_TABLETS);
        for (size_t i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.push_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        const ui64 overloadingTablet = tablets.front();
        auto distribution = getDistribution();
        auto nodeWithTablet = tabletNode(distribution, overloadingTablet);
        Ctest << "picked tablet " << overloadingTablet << Endl;
        unsigned moves = 0;

        for (int i = 0; i < 20; ++i) {
            for (int j = 0; j < 5; ++j) {
                for (ui32 node = 0; node < NUM_NODES; ++node) {
                    TActorId sender = runtime.AllocateEdgeActor(node);
                    THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                    metrics->Record.SetTotalNodeUsage(node == nodeWithTablet ? .99 : .05);
                    for (ui64 tablet : distribution[node]) {
                        auto* tabletMetric = metrics->Record.AddTabletMetrics();
                        tabletMetric->SetTabletID(tablet);
                        tabletMetric->MutableResourceUsage()->SetNetwork(100'000'000ull);
                    }

                    runtime.SendToPipe(hiveTablet, sender, metrics.Release(), node);
                }
            }

            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
            runtime.AdvanceCurrentTime(TDuration::MilliSeconds(500));

            distribution = getDistribution();
            auto newNodeWithTablet = tabletNode(distribution, overloadingTablet);
            if (newNodeWithTablet != nodeWithTablet) {
                nodeWithTablet = newNodeWithTablet;
                if (newNodeWithTablet) {
                    ++moves;
                }
            }

            Ctest << "distribution: ";
            for (size_t i = 0; i < NUM_NODES; ++i) {
                if (i == nodeWithTablet) {
                    Ctest << "*";
                }
                Ctest << distribution[i].size() << " ";
            }
            Ctest << Endl;
        }

        UNIT_ASSERT_LE(moves, 2);

        std::set<size_t> tabletsOnNodes;
        Ctest << "Final distribution: ";
        for (size_t i = 0; i < NUM_NODES; ++i) {
            Ctest << distribution[i].size() << " ";
            if (i != nodeWithTablet) {
                tabletsOnNodes.insert(distribution[i].size());
            }
        }
        Ctest << Endl;
        UNIT_ASSERT_VALUES_EQUAL(distribution[*nodeWithTablet].size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tabletsOnNodes.size(), 1);
    }

    Y_UNIT_TEST(TestHiveBalancerIsolatesHighImpactTablet) {
        // Same shape as TestHiveBalancerOneTabletHighUsage, except the tablet only pushes its node over
        // the limit some of the time. The usage estimate alone is then not enough to make every other
        // node look unavailable, so isolation has to come from the balancer treating the tablet as
        // high-impact rather than from the placement arithmetic.
        static constexpr ui64 NUM_NODES = 4;
        static constexpr ui64 NUM_TABLETS = NUM_NODES * NUM_NODES;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(3);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMinPeriodBetweenEmergencyBalance(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        using TDistribution = std::array<std::vector<ui64>, NUM_NODES>;
        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> TDistribution {
            std::array<std::vector<ui64>, NUM_NODES> nodeTablets = {};
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetNodeID() == 0) {
                        continue;
                    }
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        auto tabletNode = [](const TDistribution& distribution, ui64 tabletId) -> std::optional<size_t> {
            auto hasTablet = [tabletId](const std::vector<ui64>& tablets) {
                return std::find(tablets.begin(), tablets.end(), tabletId) != tablets.end();
            };
            auto it = std::find_if(distribution.begin(), distribution.end(), hasTablet);
            if (it == distribution.end()) {
                return std::nullopt;
            }
            return it - distribution.begin();
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // wait for creation of nodes
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;
        tablets.reserve(NUM_TABLETS);
        for (size_t i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.push_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        const ui64 highImpactTablet = tablets.front();
        auto distribution = getDistribution();
        auto nodeWithTablet = tabletNode(distribution, highImpactTablet);
        Ctest << "picked tablet " << highImpactTablet << Endl;
        unsigned moves = 0;

        for (int i = 0; i < 20; ++i) {
            // over the limit every other round only
            double highImpactNodeUsage = (i % 2 == 0) ? .95 : .7;
            for (int j = 0; j < 5; ++j) {
                for (ui32 node = 0; node < NUM_NODES; ++node) {
                    TActorId sender = runtime.AllocateEdgeActor(node);
                    THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                    metrics->Record.SetTotalNodeUsage(node == nodeWithTablet ? highImpactNodeUsage : .05);
                    for (ui64 tablet : distribution[node]) {
                        auto* tabletMetric = metrics->Record.AddTabletMetrics();
                        tabletMetric->SetTabletID(tablet);
                        tabletMetric->MutableResourceUsage()->SetNetwork(100'000'000ull);
                    }

                    runtime.SendToPipe(hiveTablet, sender, metrics.Release(), node);
                }
            }

            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::MilliSeconds(100));
            runtime.AdvanceCurrentTime(TDuration::MilliSeconds(500));

            distribution = getDistribution();
            auto newNodeWithTablet = tabletNode(distribution, highImpactTablet);
            if (newNodeWithTablet != nodeWithTablet) {
                nodeWithTablet = newNodeWithTablet;
                if (newNodeWithTablet) {
                    ++moves;
                }
            }

            Ctest << "distribution: ";
            for (size_t i = 0; i < NUM_NODES; ++i) {
                if (i == nodeWithTablet) {
                    Ctest << "*";
                }
                Ctest << distribution[i].size() << " ";
            }
            Ctest << Endl;
        }

        UNIT_ASSERT_LE(moves, 2);
        UNIT_ASSERT_VALUES_EQUAL(distribution[*nodeWithTablet].size(), 1);
    }

    Y_UNIT_TEST(TestHiveBalancerPinnedTabletStaysPut) {
        // A high-impact tablet already alone on a node that is still over the limit. There is nothing
        // left to evict and moving it would only relocate the load, so the balancer should leave it be
        // instead of bouncing it between nodes.
        static constexpr ui64 NUM_NODES = 3;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMinPeriodBetweenEmergencyBalance(0);
        });
        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        auto tabletNode = [hiveTablet, nodeBase, senderA, &runtime](ui64 tabletId) -> std::optional<size_t> {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                if (tablet.GetTabletID() == tabletId && tablet.GetNodeID() != 0) {
                    return tablet.GetNodeID() - nodeBase;
                }
            }
            return std::nullopt;
        };

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        ui64 highImpactTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, highImpactTablet, 0);

        const size_t loadedNode = *tabletNode(highImpactTablet);
        Ctest << "tablet " << highImpactTablet << " is on node " << loadedNode << Endl;

        for (int i = 0; i < 10; ++i) {
            for (int j = 0; j < 5; ++j) {
                for (ui32 node = 0; node < NUM_NODES; ++node) {
                    TActorId sender = runtime.AllocateEdgeActor(node);
                    THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
                    metrics->Record.SetTotalNodeUsage(node == loadedNode ? .95 : .05);

                    runtime.SendToPipe(hiveTablet, sender, metrics.Release(), node);
                }
            }

            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options, TDuration::MilliSeconds(10));
            runtime.AdvanceCurrentTime(TDuration::MilliSeconds(500));

            UNIT_ASSERT_VALUES_EQUAL(tabletNode(highImpactTablet), loadedNode);
        }
    }

    Y_UNIT_TEST(TestNotEnoughResources) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        TActorId senderA = runtime.AllocateEdgeActor();
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        std::vector<ui64> tablets;

        // Use default maximums
        // Otherwise test might depend on the environment
        auto observer = runtime.AddObserver<TEvLocal::TEvStatus>([](auto&& ev) { ev->Get()->Record.ClearResourceMaximum(); });

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        for (ui64 i = 0; i < 10; ++i) {
            auto createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS);
            ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);
            WaitForTabletIsUp(runtime, tablet, 0);
            tablets.push_back(tablet);
        }

        for (auto tablet: tablets) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablet);
            metric->MutableResourceUsage()->SetMemory(250'000'000'000ull);
            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        runtime.DispatchEvents({}, TDuration::MilliSeconds(300));

        auto createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500 + tablets.size(), tabletType, BINDED_CHANNELS);
        ui64 newTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, false);

        MakeSureTabletIsDown(runtime, newTablet, 0);

        runtime.AdvanceCurrentTime(TDuration::Minutes(1));

        for (auto tablet : tablets) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablet);
            metric->MutableResourceUsage()->SetMemory(5'000'000);
            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        WaitForTabletIsUp(runtime, newTablet, 0);

    }

    Y_UNIT_TEST(TestUpdateTabletsObjectUpdatesMetrics) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        TActorId senderA = runtime.AllocateEdgeActor();
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        static const int NUM_TABLETS = 5;
        TVector<ui64> tablets;
        ui64 totalNetwork = 0;

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        for (size_t i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i % 2);
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        for (size_t i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablets[i]);
            metric->MutableResourceUsage()->SetNetwork(i);
            totalNetwork += i;

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            auto ev = new TEvHive::TEvUpdateTabletsObject;
            ev->Record.SetObjectId(1);
            for (size_t i = 0; i < NUM_TABLETS; i += 2) {
                ev->Record.AddTabletIds(tablets[i]);
            }
            runtime.SendToPipe(hiveTablet, senderA, ev);
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvUpdateTabletsObjectReply* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvUpdateTabletsObjectReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        }

        ui64 newTablet;
        {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + NUM_TABLETS, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(1);
            newTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            MakeSureTabletIsUp(runtime, newTablet, 0);
        }

        {
            THolder<TEvHive::TEvRequestHiveInfo> ev = MakeHolder<TEvHive::TEvRequestHiveInfo>(newTablet, false);
            ev->Record.SetReturnMetrics(true);
            runtime.SendToPipe(hiveTablet, senderA, ev.Release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            ui64 newTabletNetwork = response->Record.GetTablets().Get(0).GetMetrics().GetNetwork();
            ui64 expectedNewTabletNetwork = totalNetwork / NUM_TABLETS;
            UNIT_ASSERT_VALUES_EQUAL(newTabletNetwork, expectedNewTabletNetwork);
        }
    }

    Y_UNIT_TEST(TestRestartTablets) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetAllowFollowerPromotion(false);
        ev->Record.SetFollowerCount(2);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 2, &pipeConfig);

        runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(0)));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvDeadTabletAck);
            runtime.DispatchEvents(options);
        }

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 2, &pipeConfig);

        runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(1)));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvDeadTabletAck);
            runtime.DispatchEvents(options);
        }

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 2, &pipeConfig);

        runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(2)));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvDeadTabletAck);
            runtime.DispatchEvents(options);
        }

        WaitForTabletIsUp(runtime, tabletId, 0, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 1, &pipeConfig);
        WaitForTabletIsUp(runtime, tabletId, 2, &pipeConfig);
    }

    Y_UNIT_TEST(TestFollowersCrossDC_Easy) {
        TTestBasicRuntime runtime((ui32)9, (ui32)3);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetCrossDataCenterFollowerCount(2);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.ForceLocal = true;
        ui32 tabsPerDC[3] = {};
        ui32 leaders = 0;
        ui32 followers = 0;
        for (ui32 node = 0; node < 9; ++node) {
            bool leader;
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                if (leader) {
                    leaders++;
                    tabsPerDC[node % 3]++;
                }
            }
        }
        pipeConfig.AllowFollower = true;
        pipeConfig.ForceFollower = true;
        for (ui32 node = 0; node < 9; ++node) {
            bool leader;
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                if (!leader) {
                    followers++;
                    tabsPerDC[node % 3]++;
                }
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
        UNIT_ASSERT_VALUES_EQUAL(followers, 6);
        UNIT_ASSERT(tabsPerDC[0] >= 2);
        UNIT_ASSERT(tabsPerDC[1] >= 2);
        UNIT_ASSERT(tabsPerDC[2] >= 2);
    }

    Y_UNIT_TEST(TestFollowers_LocalNodeOnly) {
        TTestBasicRuntime runtime((ui32)9, (ui32)3);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(1);
        followerGroup->SetLocalNodeOnly(true);
        followerGroup->SetAllowClientRead(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        ui32 leaderNode = 999;
        {
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.ForceLocal = true;

            ui32 leaders = 0;
            ui32 followers = 0;
            for (ui32 node = 0; node < 9; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (leader) {
                        leaders++;
                        leaderNode = node;
                    }
                }
            }
            pipeConfig.AllowFollower = true;
            pipeConfig.ForceFollower = true;
            ui32 followerNode = 999;
            for (ui32 node = 0; node < 9; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (!leader) {
                        followers++;
                        followerNode = node;
                    }
                }
            }

            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(followers, 1);
            UNIT_ASSERT_VALUES_EQUAL(leaderNode, followerNode);
        }

        runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(leaderNode)));
        SendKillLocal(runtime, leaderNode);
        WaitForTabletsBecomeActive(runtime, 2);

        ui32 secondLeaderNode = 999;

        {
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.ForceLocal = true;

            ui32 leaders = 0;
            ui32 followers = 0;
            for (ui32 node = 0; node < 9; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (leader) {
                        leaders++;
                        secondLeaderNode = node;
                    }
                }
            }
            pipeConfig.AllowFollower = true;
            pipeConfig.ForceFollower = true;
            ui32 followerNode = 999;
            for (ui32 node = 0; node < 9; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (!leader) {
                        followers++;
                        followerNode = node;
                    }
                }
            }

            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(followers, 1);
            UNIT_ASSERT(leaderNode != secondLeaderNode);
            UNIT_ASSERT_VALUES_EQUAL(secondLeaderNode, followerNode);
        }
    }

    Y_UNIT_TEST(TestFollowersCrossDC_Tight) {
        static constexpr ui32 NODES = 9;
        static constexpr ui32 DCS = 3;
        static constexpr ui32 FOLLOWERS = NODES / DCS;
        TTestBasicRuntime runtime(NODES, DCS);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetCrossDataCenterFollowerCount(FOLLOWERS);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.ForceLocal = true;
        ui32 followersPerDC[DCS] = {};
        ui32 leaders = 0;
        ui32 followers = 0;
        for (ui32 node = 0; node < NODES; ++node) {
            bool leader;
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                if (leader) {
                    leaders++;
                }
            }
        }
        pipeConfig.AllowFollower = true;
        pipeConfig.ForceFollower = true;
        for (ui32 node = 0; node < NODES; ++node) {
            bool leader;
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                if (!leader) {
                    followers++;
                    followersPerDC[node % DCS]++;
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
        UNIT_ASSERT_VALUES_EQUAL(followers, FOLLOWERS * DCS);
        for (ui32 dc = 0; dc < DCS; ++dc) {
            UNIT_ASSERT(followersPerDC[dc] == FOLLOWERS);
        }
    }

    Y_UNIT_TEST(TestFollowersCrossDC_MovingLeader) {
        static constexpr ui32 NODES = 9;
        static constexpr ui32 DCS = 3;
        static constexpr ui32 FOLLOWERS = NODES / DCS;
        TTestBasicRuntime runtime(NODES, DCS);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetCrossDataCenterFollowerCount(FOLLOWERS);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        //WaitForTabletsBecomeActive(runtime, 3 * 3 + 1);

        ui32 leadersNode = 0;
        {
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.ForceLocal = true;
            ui32 followersPerDC[DCS] = {};
            ui32 total = 0;
            ui32 leaders = 0;
            ui32 followers = 0;
            for (ui32 node = 0; node < NODES; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (leader) {
                        leaders++;
                        leadersNode = node;
                        total++;
                    }
                }
            }
            pipeConfig.AllowFollower = true;
            pipeConfig.ForceFollower = true;
            for (ui32 node = 0; node < NODES; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (!leader) {
                        total++;
                        followers++;
                        followersPerDC[node % DCS]++;
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(total, 1 + FOLLOWERS * DCS);
            UNIT_ASSERT_VALUES_EQUAL(followers, FOLLOWERS * DCS);
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            for (ui32 dc = 0; dc < DCS; ++dc) {
                UNIT_ASSERT(followersPerDC[dc] == FOLLOWERS);
            }
        }

        runtime.Register(CreateTabletKiller(tabletId, runtime.GetNodeId(leadersNode)));
        WaitForTabletsBecomeActive(runtime, 1);

        {
            NTabletPipe::TClientConfig pipeConfig;
            // we need retry policy to handle possible follower reconnect
            pipeConfig.RetryPolicy = {.RetryLimitCount = 2, .MinRetryTime = TDuration::MilliSeconds(100)};
            pipeConfig.ForceLocal = true;
            ui32 followersPerDC[DCS] = {};
            ui32 total = 0;
            ui32 leaders = 0;
            ui32 followers = 0;
            for (ui32 node = 0; node < NODES; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (leader) {
                        leaders++;
                        total++;
                    }
                }
            }
            pipeConfig.AllowFollower = true;
            pipeConfig.ForceFollower = true;
            for (ui32 node = 0; node < NODES; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (!leader) {
                        total++;
                        followers++;
                        followersPerDC[node % DCS]++;
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(total, 1 + FOLLOWERS * DCS);
            UNIT_ASSERT_VALUES_EQUAL(followers, FOLLOWERS * DCS);
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            for (ui32 dc = 0; dc < DCS; ++dc) {
                UNIT_ASSERT(followersPerDC[dc] == FOLLOWERS);
            }
        }
    }

    Y_UNIT_TEST(TestFollowersCrossDC_KillingHiveAndFollower) {
        static constexpr ui32 NODES = 3;
        static constexpr ui32 DCS = 3;
        static constexpr ui32 FOLLOWERS = 1;
        TTestBasicRuntime runtime(NODES, DCS);
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetObjectId(1337);
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(FOLLOWERS);
        followerGroup->SetFollowerCountPerDataCenter(true);
        followerGroup->SetRequireAllDataCenters(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        ui32 leaderNode = 0;
        ui32 followersNode = 0;
        {
            NTabletPipe::TClientConfig pipeConfig;
            pipeConfig.ForceLocal = true;
            ui32 total = 0;
            ui32 leaders = 0;
            ui32 followers = 0;
            for (ui32 node = 0; node < NODES; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (leader) {
                        leaders++;
                        total++;
                        leaderNode = node;
                    }
                }
            }
            pipeConfig.AllowFollower = true;
            pipeConfig.ForceFollower = true;
            for (ui32 node = 0; node < NODES; ++node) {
                bool leader;
                if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                    if (!leader) {
                        total++;
                        followers++;
                        if (node != leaderNode) {
                            followersNode = node;
                        }
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(followers, FOLLOWERS * DCS);
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT_VALUES_EQUAL(total, 1 + FOLLOWERS * DCS);
        }

        runtime.Register(CreateTabletKiller(hiveTablet));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvTabletDead);
            runtime.DispatchEvents(options);
        }
        SendKillLocal(runtime, followersNode);
        WaitForEvServerDisconnected(runtime);
        //WaitForTabletsBecomeActive(runtime, 1); // hive
        CreateLocal(runtime, followersNode);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, NODES);
            runtime.DispatchEvents(options);
        }
        runtime.Register(CreateTabletKiller(tabletId));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus, 2);
            runtime.DispatchEvents(options);
        }

        {
            ui32 total = 0;
            ui32 leaders = 0;
            ui32 followers = 0;
            int iterations = 100;
            while (--iterations > 0) {
                NTabletPipe::TClientConfig pipeConfig;
                pipeConfig.ForceLocal = true;
                total = 0;
                leaders = 0;
                followers = 0;
                for (ui32 node = 0; node < NODES; ++node) {
                    bool leader;
                    if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                        if (leader) {
                            leaders++;
                            total++;
                        }
                    }
                }
                pipeConfig.AllowFollower = true;
                pipeConfig.ForceFollower = true;
                for (ui32 node = 0; node < NODES; ++node) {
                    bool leader;
                    if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                        if (!leader) {
                            total++;
                            followers++;
                        }
                    }
                }
                if (followers >= (FOLLOWERS * DCS - 1) && leaders == 1 && total >= FOLLOWERS * DCS) {
                    break;
                }
                runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
            }
            UNIT_ASSERT(followers >= (FOLLOWERS * DCS - 1));
            UNIT_ASSERT_VALUES_EQUAL(leaders, 1);
            UNIT_ASSERT(total >= FOLLOWERS * DCS);
        }
    }

    void TestAncientFollowers(unsigned followerCount) {
        static constexpr ui32 NUM_NODES = 3;
        TTestBasicRuntime runtime(NUM_NODES, NUM_NODES); // num nodes = num dcs
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        // RequireAllDataCenters = true, FollowerCountPerDataCenter = false
        // This confguration is nonsensical, and followers are never created like that
        // Yet, there might be some followers like that remaining from the olden pre-follower-groups days
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetObjectId(1);
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(followerCount);
        followerGroup->SetFollowerCountPerDataCenter(false);
        followerGroup->SetRequireAllDataCenters(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        // restart everything
        for (ui32 i = 0; i < NUM_NODES; ++i) {
            SendKillLocal(runtime, i);
        }
        runtime.Register(CreateTabletKiller(hiveTablet));
        for (ui32 i = 0; i < NUM_NODES; ++i) {
            CreateLocal(runtime, i);
        }
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvTabletStatus, followerCount);
            runtime.DispatchEvents(options, TDuration::Seconds(1));
        }
        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;
        pipeConfig.ForceFollower = true;
        unsigned actualFollowers = 0;
        for (ui32 node = 0; node < NUM_NODES; ++node) {
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig)) {
                ++actualFollowers;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(followerCount, actualFollowers);
    }

    Y_UNIT_TEST(TestFollowerCompatability1) {
        TestAncientFollowers(3);
    }

    Y_UNIT_TEST(TestFollowerCompatability2) {
        static constexpr ui32 NUM_NODES = 3;
        TTestBasicRuntime runtime(NUM_NODES, NUM_NODES); // num nodes = num dcs
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        SendKillLocal(runtime, 0); // node 0 exists but does not run local - to simulate a case where a db does not have nodes in every dc
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, 2);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        ev->Record.SetObjectId(1);
        auto* followerGroup = ev->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(1);
        followerGroup->SetFollowerCountPerDataCenter(true);
        followerGroup->SetRequireAllDataCenters(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        // drop dc column from followers - to imitate that they were created on an older version
        TStringBuilder program;
        program << "((let result (AsList ";
        for (unsigned i = 1; i < 3; ++i) {
            program << "(UpdateRow 'TabletFollowerTablet '('('TabletID (Uint64 '" << tabletId <<")) '('FollowerID (Uint64 '" << i << "))) '('('DataCenter)))";
        }
        program << ")) (return result))";
        auto mkql = std::make_unique<TEvTablet::TEvLocalMKQL>();
        mkql->Record.MutableProgram()->MutableProgram()->SetText(program);
        runtime.SendToPipe(hiveTablet, senderA, mkql.release());
        {
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEvent<TEvTablet::TEvLocalMKQLResponse>(handle);
        }

        runtime.Register(CreateTabletKiller(hiveTablet));
        runtime.DispatchEvents({}, TDuration::MilliSeconds(50));

        // There should be exactly 2 followers, with ids 1 and 2
        // (that is, there should not be a follower created for the dc that node 0 is in)

        THolder<TEvHive::TEvRequestHiveInfo> request = MakeHolder<TEvHive::TEvRequestHiveInfo>();
        request->Record.SetReturnFollowers(true);
        runtime.SendToPipe(hiveTablet, senderA, request.Release());
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        unsigned followers = 0;
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            auto followerId = tablet.GetFollowerID();
            if (followerId > 0) {
                UNIT_ASSERT_LE(followerId, 2);
                ++followers;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(followers, 2);
    }

    Y_UNIT_TEST(TestFollowerCompatability3) {
        TestAncientFollowers(0);
    }

    Y_UNIT_TEST(TestAlterFollower) {
        static constexpr ui32 NUM_NODES = 3;
        TTestBasicRuntime runtime(NUM_NODES, NUM_NODES); // num nodes = num dcs
        Setup(runtime, true);
        TVector<ui64> tabletIds;
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;

        THolder<TEvHive::TEvCreateTablet> create(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        create->Record.SetObjectId(1);
        auto* followerGroup = create->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(1);
        followerGroup->SetFollowerCountPerDataCenter(true);
        followerGroup->SetRequireAllDataCenters(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(create), 0, true);

        THolder<TEvHive::TEvCreateTablet> alter(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        alter->Record.SetObjectId(1);
        auto* alterFollowerGroup = alter->Record.AddFollowerGroups();
        alterFollowerGroup->SetFollowerCount(1);
        alterFollowerGroup->SetFollowerCountPerDataCenter(false);
        alterFollowerGroup->SetRequireAllDataCenters(false);
        SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(alter), 0, false);

        SendKillLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvUpdateDataCenterFollowers);
            runtime.DispatchEvents(options);
        }

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;
        pipeConfig.ForceFollower = true;
        ui32 followers = 0;
        for (ui32 node = 0; node < NUM_NODES; ++node) {
            bool leader;
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                if (!leader) {
                    followers++;
                }
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(followers, 1);
    }

    Y_UNIT_TEST(TestCreateExternalTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ev->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsDown(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestCreateTabletChangeToExternal) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        THolder<TEvHive::TEvCreateTablet> ev2(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ev2->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        ui64 tabletId2 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev2), 0, false, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(tabletId, tabletId2);
        MakeSureTabletIsDown(runtime, tabletId2, 0);
    }
    void SendGetTabletStorageInfo(TTestActorRuntime& runtime, ui64 hiveTablet, ui64 tabletId, ui32 nodeIndex) {
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvGetTabletStorageInfo(tabletId), nodeIndex, GetPipeConfigWithRetries());
    }

    Y_UNIT_TEST(TestGetStorageInfo) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);

        SendGetTabletStorageInfo(runtime, hiveTablet, tabletId, 0);

        TAutoPtr<IEventHandle> handle;
        auto getTabletStorageResult = runtime.GrabEdgeEventRethrow<TEvHive::TEvGetTabletStorageInfoResult>(handle);
        UNIT_ASSERT(getTabletStorageResult);
        UNIT_ASSERT_VALUES_EQUAL(getTabletStorageResult->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(getTabletStorageResult->Record.GetTabletID(), tabletId);
    }

    Y_UNIT_TEST(TestGetStorageInfoWaitsForStorageConfirmation) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TVector<THolder<IEventHandle>> blockedResults;
        auto previousObserver = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::TEvBlockResult::EventType) {
                blockedResults.emplace_back(event.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        SendReassignTablet(runtime, hiveTablet, tabletId);
        runtime.WaitFor("block storage request", [&] {
            return !blockedResults.empty();
        });

        TActorId sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvGetTabletStorageInfo(tabletId), 0,
            GetPipeConfigWithRetries());
        // Must register the request instead of replying instantly
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<TEvHive::TEvGetTabletStorageInfoRegistered>(handle);

        runtime.SetObserverFunc(previousObserver);
        for (auto& result : blockedResults) {
            runtime.Send(result.Release(), 0, true);
        }
        MakeSureTabletIsUp(runtime, tabletId, 0);

        auto* confirmed = runtime.GrabEdgeEventRethrow<TEvHive::TEvGetTabletStorageInfoResult>(handle);
        UNIT_ASSERT_VALUES_EQUAL(confirmed->Record.GetStatus(), NKikimrProto::OK);
    }

    void TestBlockStorageStatusRestartsReassignAtActualGeneration(NKikimrProto::EReplyStatus status) {
        const ui64 hiveTablet = MakeDefaultHiveID();

        THiveInitialEventsFilter initialEventsFilter;

        RunTestWithReboots({hiveTablet}, [&]() {
            return initialEventsFilter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool &activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime(1, false);
            Setup(runtime, true, 2);
            setup(runtime);
            const ui64 testerTablet = MakeTabletID(false, 1);
            CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

            const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
                MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
            MakeSureTabletIsUp(runtime, tabletId, 0);

            static constexpr ui32 actualGeneration = 100;
            bool statusInjected = false;
            bool sawNewGeneration = false;
            auto blockObserver = runtime.AddObserver<TEvBlobStorage::TEvBlock>([&](auto&& ev) {
                if (statusInjected && ev->Get()->Generation > actualGeneration) {
                    sawNewGeneration = true;
                }
            });
            auto resultObserver = runtime.AddObserver<TEvBlobStorage::TEvBlockResult>([&](auto&& ev) {
                if (!statusInjected) {
                    statusInjected = true;
                    ev->Get()->Status = status;
                    ev->Get()->ActualGeneration = actualGeneration;
                    ev->Get()->ErrorReason = "injected generation race";
                }
            });

            activeZone = true;
            SendReassignTablet(runtime, hiveTablet, tabletId);
            runtime.WaitFor("reassign above actual generation", [&] {
                return sawNewGeneration;
            });
            MakeSureTabletIsUp(runtime, tabletId, 0);
            activeZone = false;
        });
    }

    Y_UNIT_TEST(TestBlockStorageRetryKeepsGeneration) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        std::vector<std::pair<ui64, ui32>> blockRequests; // issuer guid and generation, every request has its own issuer guid
        auto blockObserver = runtime.AddObserver<TEvBlobStorage::TEvBlock>([&](auto&& ev) {
            if (ev->Get()->TabletId != tabletId) {
                return;
            }
            const ui64 issuerGuid = ev->Get()->IssuerGuid;
            if (!AnyOf(blockRequests, [&](const auto& request) { return request.first == issuerGuid; })) {
                blockRequests.emplace_back(issuerGuid, ev->Get()->Generation);
            }
        });
        bool errorInjected = false;
        auto resultObserver = runtime.AddObserver<TEvBlobStorage::TEvBlockResult>([&](auto&& ev) {
            if (!errorInjected) {
                errorInjected = true;
                ev->Get()->Status = NKikimrProto::ERROR;
                ev->Get()->ActualGeneration = 0;
                ev->Get()->ErrorReason = "injected transient error";
            }
        });

        SendReassignTablet(runtime, hiveTablet, tabletId);
        runtime.WaitFor("block storage retry", [&] {
            return blockRequests.size() >= 2;
        });
        UNIT_ASSERT_VALUES_EQUAL(blockRequests[0].second, blockRequests[1].second);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestBlockStorageErrorAtBlockGenerationRollsBackReassign) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
            MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        std::optional<ui32> blockGeneration;
        auto blockObserver = runtime.AddObserver<TEvBlobStorage::TEvBlock>([&](auto&& ev) {
            if (ev->Get()->TabletId == tabletId && !blockGeneration) {
                blockGeneration = ev->Get()->Generation;
            }
        });
        bool errorInjected = false;
        auto resultObserver = runtime.AddObserver<TEvBlobStorage::TEvBlockResult>([&](auto&& ev) {
            if (!errorInjected && blockGeneration) {
                // a tablet running one generation above the block has blocked exactly the generation we are blocking
                errorInjected = true;
                ev->Get()->Status = NKikimrProto::ERROR;
                ev->Get()->ActualGeneration = *blockGeneration;
                ev->Get()->ErrorReason = "injected generation race";
            }
        });

        SendReassignTablet(runtime, hiveTablet, tabletId);
        runtime.WaitFor("block storage error", [&] {
            return errorInjected;
        });
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // the generation right after the block could have been used by the tablet with the old groups,
        // so reassigned entries must start after it
        SendGetTabletStorageInfo(runtime, hiveTablet, tabletId, 0);
        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEventRethrow<TEvHive::TEvGetTabletStorageInfoResult>(handle);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), NKikimrProto::OK);
        for (const auto& channel : result->Record.GetInfo().GetChannels()) {
            UNIT_ASSERT_C(channel.HistorySize() > 1, channel.ShortDebugString());
            for (const auto& entry : channel.GetHistory()) {
                UNIT_ASSERT_VALUES_UNEQUAL_C(entry.GetFromGeneration(), *blockGeneration + 1, channel.ShortDebugString());
            }
            UNIT_ASSERT_VALUES_EQUAL_C(channel.GetHistory(channel.HistorySize() - 1).GetFromGeneration(), *blockGeneration + 2,
                channel.ShortDebugString());
        }
    }

    Y_UNIT_TEST(TestBlockStorageErrorRestartsReassignAtActualGeneration) {
        TestBlockStorageStatusRestartsReassignAtActualGeneration(NKikimrProto::ERROR);
    }

    Y_UNIT_TEST(TestBlockStorageAlreadyRestartsReassignAtActualGeneration) {
        TestBlockStorageStatusRestartsReassignAtActualGeneration(NKikimrProto::ALREADY);
    }

    Y_UNIT_TEST(TestGetStorageInfoDeleteTabletBeforeAssigned) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        // Block group assignment
        runtime.SetObserverFunc([](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvControllerSelectGroups) {
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::DefaultObserverFunc(event);
        });

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);

        SendGetTabletStorageInfo(runtime, hiveTablet, tabletId, 0);

        // Must get a registered response
        {
            TAutoPtr<IEventHandle> handle;
            auto event = runtime.GrabEdgeEventRethrow<TEvHive::TEvGetTabletStorageInfoRegistered>(handle);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(event->Record.GetTabletID(), tabletId);
        }

        // Delete tablet while info request is pending
        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        // Must get a final response
        {
            TAutoPtr<IEventHandle> handle;
            auto event = runtime.GrabEdgeEventRethrow<TEvHive::TEvGetTabletStorageInfoResult>(handle);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(event->Record.GetTabletID(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(event->Record.GetStatus(), NKikimrProto::ERROR);
        }
    }

    void SendLockTabletExecution(TTestActorRuntime& runtime, ui64 hiveTablet, ui64 tabletId, ui32 nodeIndex,
                                 NKikimrProto::EReplyStatus expectedStatus = NKikimrProto::OK,
                                 const TActorId& owner = TActorId(), ui64 maxTimeout = 0,
                                 bool reconnect = false)
    {
        THolder<TEvHive::TEvLockTabletExecution> event(new TEvHive::TEvLockTabletExecution(tabletId));
        if (owner) {
            ActorIdToProto(owner, event->Record.MutableOwnerActor());
        }
        if (maxTimeout > 0) {
            event->Record.SetMaxReconnectTimeout(maxTimeout);
        }
        if (reconnect) {
            event->Record.SetReconnect(true);
        }
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        runtime.SendToPipe(hiveTablet, senderB, event.Release(), nodeIndex, GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        auto result = runtime.GrabEdgeEventRethrow<TEvHive::TEvLockTabletExecutionResult>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetTabletID(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetStatus(), expectedStatus);
    }

    void VerifyLockTabletExecutionLost(TTestActorRuntime& runtime, ui64 tabletId, const TActorId& owner, NKikimrHive::ELockLostReason reason) {
        TAutoPtr<IEventHandle> handle;
        auto result = runtime.GrabEdgeEventRethrow<TEvHive::TEvLockTabletExecutionLost>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(handle->GetRecipientRewrite(), owner);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetTabletID(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<i32>(result->Record.GetReason()), static_cast<i32>(reason));
    }

    Y_UNIT_TEST(TestLockTabletExecution) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        TActorId disconnecter = runtime.AllocateEdgeActor(0);
        TActorId proxy = runtime.GetInterconnectProxy(0, 1);
        runtime.Send(new IEventHandle(proxy, disconnecter, new TEvInterconnect::TEvDisconnect()), 0);

        // Tablet should boot when the locking node disconnects
        WaitForTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestLockTabletExecutionBadOwner) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // Owner cannot be on a different node
        TActorId owner = runtime.AllocateEdgeActor(0);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::ERROR, owner);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestLockTabletExecutionTimeout) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 1000);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        TActorId disconnecter = runtime.AllocateEdgeActor(0);
        TActorId proxy = runtime.GetInterconnectProxy(0, 1);
        runtime.Send(new IEventHandle(proxy, disconnecter, new TEvInterconnect::TEvDisconnect()), 0);

        // Tablet should boot when timeout expires
        WaitForTabletIsUp(runtime, tabletId, 0);

        // Hive should try to notify owner on unlocking
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_NODE_DISCONNECTED);
    }

    Y_UNIT_TEST(TestLockTabletExecutionRebootTimeout) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // Lock with a 40 second timeout (test reboots take 30 seconds)
        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 40000);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Reboot the hive tablet
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));

        // Tablet should boot when timeout expires
        WaitForTabletIsUp(runtime, tabletId, 0);

        // Hive should try to notify owner on unlocking
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_HIVE_RESTART);
    }

    Y_UNIT_TEST(TestLockTabletExecutionDelete) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        TActorId sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 1000);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Delete tablet while it is locked
        if (!SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0))) {
            WaitEvDeleteTabletResult(runtime);
        }

        // Make sure tablet does not exist anymore
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            UNIT_ASSERT_VALUES_UNEQUAL(tablet.GetTabletID(), tabletId);
        }

        // Hive should try to notify owner on unlocking
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_TABLET_DELETED);
    }

    Y_UNIT_TEST(TestLockTabletExecutionDeleteReboot) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 1000);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Setup observer that would drop EvDeleteTabletResult messages
        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvTabletBase::EvDeleteTabletResult) {
                return TTestActorRuntime::EEventAction::DROP;
            }
            return prevObserverFunc(event);
        });

        // Delete tablet while it is locked
        SendDeleteTestTablet(runtime, hiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(testerTablet, 0, 0));

        // Reboot hive while tablet deletion is still delayed.
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));

        // Remove observer and reboot hive one more time, letting delete to finish normally.
        runtime.SetObserverFunc(prevObserverFunc);
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));

        // Hive should try to notify owner on unlocking
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_TABLET_DELETED);
    }

    void MakeSureTabletStaysDown(TTestActorRuntime& runtime, ui64 tabletId, const TDuration& timeout) {
        TActorId edge = runtime.AllocateEdgeActor();
        NTabletPipe::TClientConfig clientConfig;
        clientConfig.AllowFollower = true;
        clientConfig.RetryPolicy = NTabletPipe::TClientRetryPolicy::WithRetries();
        TActorId pipeClient = runtime.Register(NTabletPipe::CreateClient(edge, tabletId, clientConfig));
        auto connected = runtime.GrabEdgeEventIf<TEvTabletPipe::TEvClientConnected>(edge,
            [tabletId](const auto& ev) {
                return ev->Get()->TabletId == tabletId && ev->Get()->Status == NKikimrProto::OK;
            }, timeout);

        runtime.Send(new IEventHandle(pipeClient, TActorId(), new TEvents::TEvPoisonPill()));
        UNIT_ASSERT_C(!connected, "Unexpected successful tablet connection");
    }

    Y_UNIT_TEST(TestLockTabletExecutionReconnect) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // lock with a 500ms timeout
        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 500);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // disconnect the node
        TActorId disconnecter = runtime.AllocateEdgeActor(0);
        TActorId proxy = runtime.GetInterconnectProxy(0, 1);
        runtime.Send(new IEventHandle(proxy, disconnecter, new TEvInterconnect::TEvDisconnect()), 0);

        // reconnect the lock
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 500, true);
        MakeSureTabletStaysDown(runtime, tabletId, TDuration::MilliSeconds(1000));
    }

    Y_UNIT_TEST(TestLockTabletExecutionRebootReconnect) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // Lock with a 40 second timeout (test reboots take 30 seconds)
        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 40000);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Reboot the hive tablet
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));

        // Reconnect the lock
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 40000, true);
    }

    Y_UNIT_TEST(TestLockTabletExecutionReconnectExpire) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // lock with a 500ms timeout
        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 500);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // disconnect the node
        TActorId disconnecter = runtime.AllocateEdgeActor(0);
        TActorId proxy = runtime.GetInterconnectProxy(0, 1);
        runtime.Send(new IEventHandle(proxy, disconnecter, new TEvInterconnect::TEvDisconnect()), 0);

        // wait for the lost lock notification
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_NODE_DISCONNECTED);

        // lock reconnect should fail
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::ERROR, owner, 500, true);
    }

    void SendUnlockTabletExecution(TTestActorRuntime& runtime, ui64 hiveTablet, ui64 tabletId, ui32 nodeIndex,
                                   NKikimrProto::EReplyStatus expectedStatus = NKikimrProto::OK,
                                   const TActorId& owner = TActorId())
    {
        THolder<TEvHive::TEvUnlockTabletExecution> event(new TEvHive::TEvUnlockTabletExecution(tabletId));
        if (owner) {
            ActorIdToProto(owner, event->Record.MutableOwnerActor());
        }
        TActorId senderB = runtime.AllocateEdgeActor(nodeIndex);
        Ctest << "Send UnlockTablet\n";
        runtime.SendToPipe(hiveTablet, senderB, event.Release(), nodeIndex, GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        auto result = runtime.GrabEdgeEventRethrow<TEvHive::TEvUnlockTabletExecutionResult>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetTabletID(), tabletId);
        UNIT_ASSERT_C(result->Record.GetStatus() == expectedStatus, "Expected status " << expectedStatus << ", got reply " << result->Record.ShortDebugString());
    }

    Y_UNIT_TEST(TestLockTabletExecutionBadUnlock) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Unlocking with a different owner (sender by default) is prohibited
        SendUnlockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::ERROR);
        MakeSureTabletIsDown(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestLockTabletExecutionGoodUnlock) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Unlocking with the same owner should succeed and boot the tablet
        SendUnlockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner);
        WaitForTabletIsUp(runtime, tabletId, 0);

        // Hive should try to notify owner on unlocking
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_UNLOCKED);
    }

    NKikimrHive::TTabletInfo GetHiveTabletInfo(
            TTestActorRuntime& runtime, ui64 hiveTablet, ui64 tabletId, const TActorId& sender, bool returnChannelHistory = false) {
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
            .TabletId = tabletId,
            .ReturnChannelHistory = returnChannelHistory,
        }), 0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(sender);
        UNIT_ASSERT(response);
        const auto& record = response->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(record.TabletsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(record.GetTablets(0).GetTabletID(), tabletId);
        return record.GetTablets(0);
    }

    void SendTabletCpuMetrics(TTestActorRuntime& runtime, ui64 hiveTablet, ui64 tabletId,
                             ui32 cpu, const TActorId& sender, ui32 nodeIndex) {
        auto metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
        auto* metric = metrics->Record.AddTabletMetrics();
        metric->SetTabletID(tabletId);
        metric->MutableResourceUsage()->SetCPU(cpu);
        runtime.SendToPipe(hiveTablet, sender, metrics.Release(), nodeIndex, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
    }

    Y_UNIT_TEST(TestUnlockTabletExecutionAfterDisablingMetrics) {
        for (bool externalBoot : {false, true}) {
            TTestBasicRuntime runtime(2, false);
            NKikimrConfig::THiveConfig hiveConfig;
            Setup(runtime, false, 1, [&](TAppPrepare& app) {
                app.HiveConfig.SetMetricsWindowSize(1);
                app.HiveConfig.SetLockedTabletsSendMetrics(true);
                hiveConfig = app.HiveConfig;
            });
            CreateLocal(runtime, 0); // The lock owner on node 1 has no Local.
            const ui64 hiveTablet = MakeDefaultHiveID();
            const ui64 testerTablet = MakeTabletID(false, 1);
            const TActorId hiveActor = CreateTestBootstrapper(
                runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            runtime.EnableScheduleForActor(hiveActor);
            MakeSureTabletIsUp(runtime, hiveTablet, 0);

            auto create = MakeHolder<TEvHive::TEvCreateTablet>(
                testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
            if (externalBoot) {
                create->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
            }
            const ui64 tabletId = SendCreateTestTablet(
                runtime, hiveTablet, testerTablet, std::move(create), 0, !externalBoot);
            if (!externalBoot) {
                MakeSureTabletIsUp(runtime, tabletId, 0);
            }

            const TActorId sender = runtime.AllocateEdgeActor(0);
            const TActorId owner = runtime.AllocateEdgeActor(1);
            SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 60000);
            MakeSureTabletIsDown(runtime, tabletId, 0);
            UNIT_ASSERT_EQUAL(
                GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender).GetVolatileState(),
                NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN);

            SendTabletCpuMetrics(runtime, hiveTablet, tabletId, 100, owner, 1);
            UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU), 100);

            // Change the running Hive's config without restarting or reconnecting the lock.
            hiveConfig.SetLockedTabletsSendMetrics(false);
            ApplyHiveConfig(runtime, hiveTablet, sender, hiveConfig);

            SendUnlockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner);
            VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_UNLOCKED);
            if (externalBoot) {
                const auto tabletInfo = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
                UNIT_ASSERT_EQUAL(tabletInfo.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
                UNIT_ASSERT_VALUES_EQUAL(tabletInfo.GetNodeID(), 0);
                UNIT_ASSERT(!tabletInfo.HasLockedToActor());
                UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU), 0);
                SendTabletCpuMetrics(runtime, hiveTablet, tabletId, 200, owner, 1);
                UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU), 0);
            } else {
                WaitForTabletIsUp(runtime, tabletId, 0);
                UNIT_ASSERT(!GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender).HasLockedToActor());
            }
        }
    }

    Y_UNIT_TEST(TestLockTabletExecutionStealLock) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Lock to a different owner
        TActorId owner2 = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner2);

        // Hive should notify the old owner on unlocking
        VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_NEW_LOCK);
    }

    Y_UNIT_TEST(TestLockTabletExecutionLocalGone) {
        TTestBasicRuntime runtime(3, false);
        Setup(runtime, false);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        runtime.EnableScheduleForActor(hiveActor);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 100500);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // Block events related to node disconnect
        // TEvents::TEvUndelivered - actor system does not guarantee that this event will be sent
        // TEvLocal::TEvStatus - we cannot expect that the disconnecting node will always be able to send this
        // TEvInterconnect::TEvNodeDisconnected - we will send this one, but follow it up with NodeConnected
        // This is simulating a case when a new host is using the old node id and that new host does not run Local
        TBlockEvents<TEvents::TEvUndelivered> blockUndleivered(runtime, [](auto&& ev) { return ev->Get()->SourceType == TEvLocal::EvPing; });
        TBlockEvents<TEvLocal::TEvStatus> blockStatus(runtime, [](auto&& ev) { return ev->Get()->Record.GetStatus() != NKikimrProto::OK; });
        SendKillLocal(runtime, 0);
        runtime.SendToPipe(hiveTablet, senderA, new TEvInterconnect::TEvNodeDisconnected(runtime.GetNodeId(0)), 0, GetPipeConfigWithRetries());
        CreateLocal(runtime, 2);
        runtime.Register(CreateTabletKiller(hiveTablet));
        runtime.SendToPipe(hiveTablet, senderA, new TEvInterconnect::TEvNodeConnected(runtime.GetNodeId(0)), 0, GetPipeConfigWithRetries());

        // Unlocking with the same owner should succeed and boot the tablet
        SendUnlockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner);
        WaitForTabletIsUp(runtime, tabletId, 0);

    }

    Y_UNIT_TEST(TestExternalBoot) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);
        CreateLocal(runtime, 0); // only the 1st node has local running
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TAutoPtr<TEvHive::TEvCreateTablet> ev = new TEvHive::TEvCreateTablet(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
        ev->Record.SetTabletBootMode(NKikimrHive::ETabletBootMode::TABLET_BOOT_MODE_EXTERNAL);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        TActorId owner1 = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(hiveTablet, owner1, new TEvHive::TEvInitiateTabletExternalBoot(tabletId), 0, GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        auto* result = runtime.GrabEdgeEvent<TEvLocal::TEvBootTablet>(handle);
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Record.GetSuggestedGeneration(), 1);
        UNIT_ASSERT_EQUAL(result->Record.GetBootMode(), NKikimrLocal::EBootMode::BOOT_MODE_LEADER);

        const auto& storageInfo = result->Record.GetInfo();
        UNIT_ASSERT_EQUAL(storageInfo.GetTabletID(), tabletId);
        UNIT_ASSERT_EQUAL(storageInfo.GetTabletType(), TTabletTypes::Dummy);
        UNIT_ASSERT(storageInfo.ChannelsSize() > 0);
    }

    Y_UNIT_TEST(TestExternalBootWhenLocked) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId bootOwner = runtime.AllocateEdgeActor(1);

        // cannot use external boot for normal tablets
        {
            runtime.SendToPipe(hiveTablet, bootOwner, new TEvHive::TEvInitiateTabletExternalBoot(tabletId), 1, GetPipeConfigWithRetries());

            auto result = runtime.GrabEdgeEvent<TEvHive::TEvBootTabletReply>(bootOwner);
            const auto* msg = result->Get();
            UNIT_ASSERT_EQUAL(msg->Record.GetStatus(), NKikimrProto::EReplyStatus::ERROR);
        }

        TActorId lockOwner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, lockOwner);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        // should be possible to boot it externally after locking
        {
            runtime.SendToPipe(hiveTablet, bootOwner, new TEvHive::TEvInitiateTabletExternalBoot(tabletId), 1, GetPipeConfigWithRetries());

            auto result = runtime.GrabEdgeEvent<TEvLocal::TEvBootTablet>(bootOwner);
            const auto* msg = result->Get();
            UNIT_ASSERT_EQUAL(msg->Record.GetBootMode(), NKikimrLocal::EBootMode::BOOT_MODE_LEADER);

            const auto& storageInfo = msg->Record.GetInfo();
            UNIT_ASSERT_EQUAL(storageInfo.GetTabletID(), tabletId);
            UNIT_ASSERT_EQUAL(storageInfo.GetTabletType(), TTabletTypes::Dummy);
            UNIT_ASSERT(storageInfo.ChannelsSize() > 0);
        }
    }

    Y_UNIT_TEST(TestHiveBalancerWithSpareNodes) {
        static const int NUM_NODES = 6;
        static const int NUM_TABLETS = 9;
        TTestBasicRuntime runtime(NUM_NODES, false);
        runtime.LocationCallback = GetLocation;
        Setup(runtime, true);
        SendKillLocal(runtime, 0);
        SendKillLocal(runtime, 1);
        SendKillLocal(runtime, 3);
        SendKillLocal(runtime, 4);
        SendKillLocal(runtime, 5);
        {
            TLocalConfig::TPtr local = new TLocalConfig();
            local->TabletClassInfo[TTabletTypes::Dummy].SetupInfo = new TTabletSetupInfo(&CreateFlatDummyTablet,
                TMailboxType::Simple, 0,
                TMailboxType::Simple, 0);
            local->TabletClassInfo[TTabletTypes::Dummy].MaxCount = 2;
            CreateLocal(runtime, 0, local); // max 2 dummies on 0
        }
        {
            TLocalConfig::TPtr local = new TLocalConfig();
            // it can't be empty, otherwise it will fallback to default behavior
            local->TabletClassInfo[TTabletTypes::Unknown].SetupInfo = nullptr;
            CreateLocal(runtime, 1, local); // no tablets on 1
        }

        // 3, 4 & 5 are spare nodes for Dummy

        for (int i = 3; i != 5; ++i) {
            TLocalConfig::TPtr local = new TLocalConfig();
            local->TabletClassInfo[TTabletTypes::Dummy].SetupInfo = new TTabletSetupInfo(&CreateFlatDummyTablet,
                TMailboxType::Simple, 0,
                TMailboxType::Simple, 0);
            local->TabletClassInfo[TTabletTypes::Dummy].MaxCount = 3;
            local->TabletClassInfo[TTabletTypes::Dummy].Priority = -1;
            CreateLocal(runtime, i, local);
        }

        {
            TLocalConfig::TPtr local = new TLocalConfig();
            local->TabletClassInfo[TTabletTypes::Dummy].SetupInfo = new TTabletSetupInfo(&CreateFlatDummyTablet,
                TMailboxType::Simple, 0,
                TMailboxType::Simple, 0);
            local->TabletClassInfo[TTabletTypes::Dummy].Priority = -2;
            CreateLocal(runtime, 5, local);
        }

        const int nodeBase = runtime.GetNodeId(0);
        TActorId senderA = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }
        for (int nodeIdx = 0; nodeIdx < NUM_NODES; ++nodeIdx) {
            TActorId senderLocal = runtime.AllocateEdgeActor(nodeIdx);
            THolder<TEvHive::TEvTabletMetrics> ev = MakeHolder<TEvHive::TEvTabletMetrics>();
            ev->Record.MutableTotalResourceUsage()->SetCPU(999); // KIKIMR-9870
            runtime.SendToPipe(hiveTablet, senderLocal, ev.Release(), nodeIdx, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            TEvLocal::TEvTabletMetricsAck* response = runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
            Y_UNUSED(response);
        }

        // creating NUM_TABLETS tablets
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ev->Record.SetObjectId(i);
            ev->Record.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter(ToString(1));
            ev->Record.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter(ToString(2));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        auto getNodeTablets = [&] {
            std::array<int, NUM_NODES> nodeTablets = {};
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                        "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                nodeTablets[tablet.GetNodeID() - nodeBase]++;
            }

            return nodeTablets;
        };

        auto shutdownNode = [&] (ui32 nodeIndex, int expectedDrainMovements) {
            const ui32 nodeId = runtime.GetNodeId(nodeIndex);
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvDrainNode(nodeId));
            TAutoPtr<IEventHandle> handle;
            auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
            int drainMovements = drainResponse->Record.GetMovements();
            UNIT_ASSERT_VALUES_EQUAL(drainMovements, expectedDrainMovements);

            SendKillLocal(runtime, nodeIndex);

            WaitForEvServerDisconnected(runtime);

            for (TTabletId tabletId : tablets) {
                MakeSureTabletIsUp(runtime, tabletId, 0);
            }
        };

        auto nodeTablets = getNodeTablets();

        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 2);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[2], NUM_TABLETS - 2);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[3], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[4], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[5], 0);

        shutdownNode(0, 2);

        nodeTablets = getNodeTablets();

        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[2], NUM_TABLETS);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[3], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[4], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[5], 0);

        shutdownNode(2, NUM_TABLETS);

        nodeTablets = getNodeTablets();

        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[2], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[3], 3);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[4], 3);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[5], 3);

        shutdownNode(3, 3);

        nodeTablets = getNodeTablets();

        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[2], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[3], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[4], 3);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[5], NUM_TABLETS - 3);

        shutdownNode(4, 3);

        nodeTablets = getNodeTablets();

        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[0], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[1], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[2], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[3], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[4], 0);
        UNIT_ASSERT_VALUES_EQUAL(nodeTablets[5], NUM_TABLETS);
    }

    Y_UNIT_TEST(TestProgressWithMaxTabletsScheduled) {
        TTestBasicRuntime runtime(2, false);

        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxTabletsScheduled(1);
            app.HiveConfig.SetBootStrategy(NKikimrConfig::THiveConfig::HIVE_BOOT_STRATEGY_FAST);
        });

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<ui64> tablets;
        for (int i = 0; i < 10; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.emplace_back(tabletId);
        };

        SendKillLocal(runtime, 0);
        for (auto tablet : tablets) {
            WaitForTabletIsUp(runtime, tablet, 1);
        }
    }

    Y_UNIT_TEST(TestLocalRegistrationInSharedHive) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        // Create subdomain
        ui32 txId = 100;
        TSubDomainKey subdomainKey;
        do {
            auto modifyScheme = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            modifyScheme->Record.SetTxId(++txId);
            auto* transaction = modifyScheme->Record.AddTransaction();
            transaction->SetWorkingDir("/dc-1");
            transaction->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateExtSubDomain);
            auto* subdomain = transaction->MutableSubDomain();
            subdomain->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, modifyScheme.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        // Create shared hive
        THolder<TEvHive::TEvCreateTablet> createSharedHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createSharedHive->Record.AddAllowedDomains();
        createSharedHive->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createSharedHive->Record.MutableAllowedDomains(0)->SetPathId(1);
        ui64 sharedHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createSharedHive), 0, false);
        MakeSureTabletIsUp(runtime, sharedHiveTablet, 0); // shared hive good

        // Setup resolving shared hive for subdomain
        runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                auto* record = event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord();
                TSubDomainKey resolvingSubdomainKey(record->GetPathOwnerId(), record->GetPathId());
                if (resolvingSubdomainKey == subdomainKey) {
                    record->MutablePathDescription()->MutableDomainDescription()->SetSharedHive(sharedHiveTablet);
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        // Start local for subdomain
        SendKillLocal(runtime, 1);
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

        bool seenLocalRegistrationInSharedHive = false;
        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvLocal::EvRegisterNode) {
                const auto& record = event->Get<TEvLocal::TEvRegisterNode>()->Record;
                if (record.GetHiveId() == sharedHiveTablet
                    && !record.GetServicedDomains().empty()
                    && TSubDomainKey(record.GetServicedDomains().Get(0)) == subdomainKey) {
                        seenLocalRegistrationInSharedHive = true;
                    }
            }
            return prevObserverFunc(event);
        });

        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvLocal::EvRegisterNode, 2);
        runtime.DispatchEvents(options);
        UNIT_ASSERT(seenLocalRegistrationInSharedHive);
    }

    void AssertTabletStartedOnNode(TTestBasicRuntime& runtime, ui64 tabletId, ui32 nodeIndex) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        TActorId sender = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo());
        TAutoPtr<IEventHandle> handle;
        TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        ui32 nodeId = runtime.GetNodeId(nodeIndex);
        bool foundTablet = false;
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            if (tablet.GetTabletID() == tabletId) {
                foundTablet = true;
                UNIT_ASSERT_EQUAL_C(tablet.GetNodeID(), nodeId, "tablet started on node " << tablet.GetNodeID() << " instead of " << nodeId);
            }
        }
        UNIT_ASSERT(foundTablet);
    }

    Y_UNIT_TEST(TestServerlessComputeResourcesMode) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        // Create subdomain
        ui32 txId = 100;
        TSubDomainKey subdomainKey;
        do {
            auto modifyScheme = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            modifyScheme->Record.SetTxId(++txId);
            auto* transaction = modifyScheme->Record.AddTransaction();
            transaction->SetWorkingDir("/dc-1");
            transaction->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateExtSubDomain);
            auto* subdomain = transaction->MutableSubDomain();
            subdomain->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, modifyScheme.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        // Start local for subdomain
        SendKillLocal(runtime, 1);
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.AddAllowedDomains();
        createTablet->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet->Record.MutableAllowedDomains(0)->SetPathId(1);
        createTablet->Record.MutableObjectDomain()->SetSchemeShard(subdomainKey.GetSchemeShard());
        createTablet->Record.MutableObjectDomain()->SetPathId(subdomainKey.GetPathId());
        ui64 dummyTabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, dummyTabletId, 0);
        AssertTabletStartedOnNode(runtime, dummyTabletId, 0); // started in allowed domain

        {
            auto ev = MakeHolder<TEvHive::TEvUpdateDomain>();
            ev->Record.SetTxId(++txId);
            ev->Record.MutableDomainKey()->SetSchemeShard(subdomainKey.GetSchemeShard());
            ev->Record.MutableDomainKey()->SetPathId(subdomainKey.GetPathId());
            ev->Record.SetServerlessComputeResourcesMode(NKikimrSubDomains::EServerlessComputeResourcesModeExclusive);
            runtime.SendToPipe(hiveTablet, sender, ev.Release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvUpdateDomainReply* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvUpdateDomainReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetOrigin(), hiveTablet);
        }

        // restart to kick tablet
        SendKillLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvents::TEvPoisonPill::EventType);
            runtime.DispatchEvents(options);
        }
        CreateLocal(runtime, 0);

        MakeSureTabletIsUp(runtime, dummyTabletId, 0);
        AssertTabletStartedOnNode(runtime, dummyTabletId, 1); // started in object domain

        {
            auto ev = MakeHolder<TEvHive::TEvUpdateDomain>();
            ev->Record.SetTxId(++txId);
            ev->Record.MutableDomainKey()->SetSchemeShard(subdomainKey.GetSchemeShard());
            ev->Record.MutableDomainKey()->SetPathId(subdomainKey.GetPathId());
            ev->Record.SetServerlessComputeResourcesMode(NKikimrSubDomains::EServerlessComputeResourcesModeShared);
            runtime.SendToPipe(hiveTablet, sender, ev.Release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvUpdateDomainReply* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvUpdateDomainReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetOrigin(), hiveTablet);
        }

        // restart to kick tablet
        SendKillLocal(runtime, 1);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvents::TEvPoisonPill::EventType);
            runtime.DispatchEvents(options);
        }
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, dummyTabletId, 0);
        AssertTabletStartedOnNode(runtime, dummyTabletId, 0); // started in allowed domain

        SendKillLocal(runtime, 0);
        runtime.SimulateSleep(TDuration::Seconds(1));
        MakeSureTabletIsDown(runtime, dummyTabletId, 0); // can't start because there are no allowed domain nodes
    }

    Y_UNIT_TEST(TestResetServerlessComputeResourcesMode) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        // Create subdomain
        ui32 txId = 100;
        TSubDomainKey subdomainKey;
        do {
            auto modifyScheme = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            modifyScheme->Record.SetTxId(++txId);
            auto* transaction = modifyScheme->Record.AddTransaction();
            transaction->SetWorkingDir("/dc-1");
            transaction->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateExtSubDomain);
            auto* subdomain = transaction->MutableSubDomain();
            subdomain->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, modifyScheme.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        // Start local for subdomain
        SendKillLocal(runtime, 1);
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.AddAllowedDomains();
        createTablet->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet->Record.MutableAllowedDomains(0)->SetPathId(1);
        createTablet->Record.MutableObjectDomain()->SetSchemeShard(subdomainKey.GetSchemeShard());
        createTablet->Record.MutableObjectDomain()->SetPathId(subdomainKey.GetPathId());
        ui64 dummyTabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, dummyTabletId, 0);
        AssertTabletStartedOnNode(runtime, dummyTabletId, 0); // started in allowed domain

        {
            auto ev = MakeHolder<TEvHive::TEvUpdateDomain>();
            ev->Record.SetTxId(++txId);
            ev->Record.MutableDomainKey()->SetSchemeShard(subdomainKey.GetSchemeShard());
            ev->Record.MutableDomainKey()->SetPathId(subdomainKey.GetPathId());
            ev->Record.SetServerlessComputeResourcesMode(NKikimrSubDomains::EServerlessComputeResourcesModeExclusive);
            runtime.SendToPipe(hiveTablet, sender, ev.Release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvUpdateDomainReply* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvUpdateDomainReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetOrigin(), hiveTablet);
        }

        // restart to kick tablet
        SendKillLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvents::TEvPoisonPill::EventType);
            runtime.DispatchEvents(options);
        }
        CreateLocal(runtime, 0);

        MakeSureTabletIsUp(runtime, dummyTabletId, 0);
        AssertTabletStartedOnNode(runtime, dummyTabletId, 1); // started in object domain

        // reset ServerlessComputeResourcesMode
        {
            auto ev = MakeHolder<TEvHive::TEvUpdateDomain>();
            ev->Record.SetTxId(++txId);
            ev->Record.MutableDomainKey()->SetSchemeShard(subdomainKey.GetSchemeShard());
            ev->Record.MutableDomainKey()->SetPathId(subdomainKey.GetPathId());
            runtime.SendToPipe(hiveTablet, sender, ev.Release());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvUpdateDomainReply* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvUpdateDomainReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetOrigin(), hiveTablet);
        }

        // restart to kick tablet
        SendKillLocal(runtime, 1);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvents::TEvPoisonPill::EventType);
            runtime.DispatchEvents(options);
        }
        CreateLocalForTenant(runtime, 1, "/dc-1/tenant1");

        MakeSureTabletIsUp(runtime, dummyTabletId, 0);
        AssertTabletStartedOnNode(runtime, dummyTabletId, 0); // started in allowed domain
    }

    Y_UNIT_TEST(TestSkipBadNode) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        TVector<TTabletId> tablets;
        TActorId senderB = runtime.AllocateEdgeActor(0);
        ui32 badNode = runtime.GetNodeId(0);

        TTestActorRuntime::TEventObserver prevObserverFunc;
        prevObserverFunc = runtime.SetObserverFunc([&](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvLocal::EvBootTablet) {
                const auto& record = event->Get<TEvLocal::TEvBootTablet>()->Record;
                if (event->Recipient.NodeId() == badNode) {
                    auto* response = new TEvLocal::TEvTabletStatus(
                        TEvLocal::TEvTabletStatus::EStatus::StatusBootFailed,
                        TEvTablet::TEvTabletDead::EReason::ReasonBootBSError,
                        {record.GetInfo().GetTabletID(), record.GetFollowerId()},
                        record.GetSuggestedGeneration()
                    );
                    runtime.Send(new IEventHandle(event->Sender, event->Recipient, response));
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return prevObserverFunc(event);
        });

        for (int i = 0; i < 3; ++i) {
            runtime.SendToPipe(hiveTablet, senderB, new TEvHive::TEvCreateTablet(testerTablet, i, tabletType, BINDED_CHANNELS), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto createTabletReply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle);
            ui64 tabletId = createTabletReply->Record.GetTabletID();
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }
    }

    Y_UNIT_TEST(TestBootProgress) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3, [](TAppPrepare& app) {
            app.HiveConfig.SetMaxBootBatchSize(1);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId bootstrapper = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(bootstrapper);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options, TDuration::Zero());
        }
        for (int i = 0; i < 5; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Hive, BINDED_CHANNELS));
            ev->Record.AddAllowedDomains();
            ev->Record.MutableAllowedDomains(0)->SetSchemeShard(52); // garbage domain id - these tablets will never boot
            ev->Record.MutableAllowedDomains(0)->SetPathId(42);
            SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);
        }
        TActorId hiveActor = GetHiveActor(runtime, hiveTablet);
        // Simulate a situation when wait queue is constantly processed
        // this could happen e. g. when nodes are often restarting
        // (previously it would happen all the time because of metric updates)
        auto handler = runtime.AddObserver<NHive::TEvPrivate::TEvProcessBootQueue>([=](auto&& ev) {
            if (ev->Recipient == hiveActor) {
                ev->Get()->ProcessWaitQueue = true;
            }
        });
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100505, TTabletTypes::Dummy, BINDED_CHANNELS));
        auto tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);
        MakeSureTabletIsUp(runtime, tabletId, 0);

    }

    Y_UNIT_TEST(TestStopTenant) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        TActorId sender = runtime.AllocateEdgeActor(0);

        THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet1->Record.AddAllowedDomains();
        createTablet1->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet1->Record.MutableAllowedDomains(0)->SetPathId(1);
        createTablet1->Record.MutableObjectDomain()->SetSchemeShard(1);
        createTablet1->Record.MutableObjectDomain()->SetPathId(3);
        ui64 tablet1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true);

        THolder<TEvHive::TEvCreateTablet> createTablet2 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 2, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet2->Record.AddAllowedDomains();
        createTablet2->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet2->Record.MutableAllowedDomains(0)->SetPathId(1);
        createTablet2->Record.MutableObjectDomain()->SetSchemeShard(1);
        createTablet2->Record.MutableObjectDomain()->SetPathId(4);
        ui64 tablet2 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet2), 0, true);

        MakeSureTabletIsUp(runtime, tablet1, 0);
        MakeSureTabletIsUp(runtime, tablet2, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("StopDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("ss");
            p3->SetValue("1");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("path");
            p4->SetValue("4");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStopTablet);
            runtime.DispatchEvents(options);
        }

        MakeSureTabletIsUp(runtime, tablet1, 0);
        MakeSureTabletIsDown(runtime, tablet2, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("StopDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("ss");
            p3->SetValue("1");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("path");
            p4->SetValue("4");
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("stop");
            p5->SetValue("0");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvBootTablet);
            runtime.DispatchEvents(options);
        }

        MakeSureTabletIsUp(runtime, tablet1, 0);
        MakeSureTabletIsUp(runtime, tablet2, 0);
    }

    Y_UNIT_TEST(TestMonRoutingErrors) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1);
        const ui64 hiveTablet = MakeDefaultHiveID();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const TActorId sender = runtime.AllocateEdgeActor();

        auto error = [&](const TString& query, TStringBuf status) {
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo("/app?" + query, HTTP_METHOD_POST),
                0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(sender);
            const auto& http = response->Get()->Blob;
            UNIT_ASSERT_STRING_CONTAINS(http, TStringBuilder() << "HTTP/1.1 " << status << "\r\n");
            UNIT_ASSERT_STRING_CONTAINS(http, "Content-Type: application/json");
            NJson::TJsonValue result;
            UNIT_ASSERT_C(NJson::ReadJsonTree(http.substr(http.find("\r\n\r\n") + 4), &result), http);
            UNIT_ASSERT(result.Has("error"));
        };
        error("page=NoSuchHiveOperation", "400 Bad Request");
        error("page=UpdateResources&tablet=1", "404 Not Found");
        error("page=UpdateResources", "404 Not Found");
        error("page=ResetTablet", "400 Bad Request");

        runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(TStringBuilder() << "/app?TabletID=" << hiveTablet), 0, GetPipeConfigWithRetries());
        const auto landing = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(sender);
        UNIT_ASSERT_STRING_CONTAINS(landing->Get()->Html, "runningTablets");
    }

    struct TMonDiagnosticsTest {
        TTestBasicRuntime Runtime{1, false};
        const ui64 HiveTablet = MakeDefaultHiveID();
        TActorId Sender;
        NHive::TTestHive* Hive = nullptr;
        TVector<ui64> Tablets;

        explicit TMonDiagnosticsTest(bool local = true) {
            Setup(Runtime, local, 1);
            Sender = Runtime.AllocateEdgeActor();
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive),
                [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                    Hive = new NHive::TTestHive(info, tablet);
                    return Hive;
                });
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            for (ui64 index = 0; index < 3; ++index) {
                auto request = MakeHolder<TEvHive::TEvCreateTablet>(MakeTabletID(false, 1), index,
                    TTabletTypes::Dummy, BINDED_CHANNELS);
                Tablets.push_back(SendCreateTestTablet(Runtime, HiveTablet, MakeTabletID(false, 1),
                    std::move(request), 0, local));
                if (local) {
                    MakeSureTabletIsUp(Runtime, Tablets.back(), 0);
                }
            }
            Sort(Tablets);
        }

        void Send(const TString& query) {
            Runtime.SendToPipe(HiveTablet, Sender, new NMon::TEvRemoteHttpInfo("/app?" + query),
                0, GetPipeConfigWithRetries());
        }

        TString Html(const TString& query) {
            Send(query);
            return Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(Sender)->Get()->Html;
        }

        NJson::TJsonValue Json(const TString& query) {
            Send(query);
            const auto response = Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(Sender);
            NJson::TJsonValue result;
            UNIT_ASSERT(NJson::ReadJsonTree(response->Get()->Json, &result));
            return result;
        }
    };

    Y_UNIT_TEST(TestMonDiagnosticsCurrentWeightAndIdOrder) {
        TMonDiagnosticsTest test;
        test.Runtime.RunCall([&] {
            for (ui64 id : test.Tablets) {
                auto* tablet = test.Hive->FindTablet(id);
                tablet->GetMutableResourceValues().Memory = 0;
                tablet->Weight = 100;
            }
            auto* heaviest = test.Hive->FindTablet(test.Tablets.back());
            heaviest->GetMutableResourceValues().Memory = 1ULL << 30;
            heaviest->Weight = 0;
            return 0;
        });
        const TString top = test.Html("page=MemStateTablets&sort=weight&max=1");
        UNIT_ASSERT_STRING_CONTAINS(top, TStringBuilder() << ">" << test.Tablets.back() << ".0</a>");
        UNIT_ASSERT(!top.Contains(TStringBuilder() << ">" << test.Tablets.front() << ".0</a>"));
        const TString all = test.Html("page=MemStateTablets");
        size_t previous = 0;
        for (ui64 id : test.Tablets) {
            const auto position = all.find(TStringBuilder() << ">" << id << ".0</a>");
            UNIT_ASSERT(position != TString::npos && position > previous);
            previous = position;
        }
        test.Runtime.RunCall([&] {
            for (ui64 id : test.Tablets) {
                test.Hive->FindTablet(id)->GetMutableResourceValues() = {};
            }
            return 0;
        });
        const TString equalWeights = test.Html("page=MemStateTablets&sort=weight");
        previous = 0;
        for (ui64 id : test.Tablets) {
            const auto position = equalWeights.find(TStringBuilder() << ">" << id << ".0</a>");
            UNIT_ASSERT(position != TString::npos && position > previous);
            previous = position;
        }
    }

    Y_UNIT_TEST(TestMonDiagnosticsGroupsValidationAndActiveChannels) {
        TMonDiagnosticsTest test;
        for (TStringBuf name : {"tablet_id", "group_id"}) {
            for (TStringBuf value : {"", "oops", "-1", "+1", "1.5", "18446744073709551616"}) {
                test.Send(TStringBuilder() << "page=Groups&" << name << "=" << value);
                const auto response = test.Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(test.Sender);
                UNIT_ASSERT_STRING_CONTAINS(response->Get()->Blob, "400 Bad Request");
            }
        }
        test.Send("page=Groups&group_id=4294967296");
        UNIT_ASSERT_STRING_CONTAINS(test.Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(test.Sender)->Get()->Blob,
            "400 Bad Request");
        for (TStringBuf query : {"tablet_id=0", "tablet_id=18446744073709551615", "group_id=0", "group_id=4294967295"}) {
            UNIT_ASSERT_STRING_CONTAINS(test.Html(TStringBuilder() << "page=Groups&" << query), "<tbody>");
        }
        const TString groups = test.Html(TStringBuilder() << "page=Groups&tablet_id=" << test.Tablets.front());
        UNIT_ASSERT(groups.Contains("font-weight:bold"));
        // A storage version change must not make unchanged channels appear historical.
        test.Runtime.RunCall([&] {
            ++test.Hive->FindTablet(test.Tablets.front())->TabletStorageInfo->Version;
            return 0;
        });
        UNIT_ASSERT_VALUES_EQUAL(groups, test.Html(TStringBuilder() << "page=Groups&tablet_id=" << test.Tablets.front()));
        const TString intersection = test.Html(TStringBuilder() << "page=Groups&tablet_id=" << test.Tablets.front() << "&group_id=4294967295");
        UNIT_ASSERT(!intersection.Contains("font-weight:bold"));
        UNIT_ASSERT(!intersection.Contains(TStringBuilder() << ">" << test.Tablets.front() << "</a>"));
    }

    Y_UNIT_TEST(TestMonDiagnosticsUnassignedDbState) {
        TMonDiagnosticsTest test(false);
        const TString html = test.Html("page=DbState");
        UNIT_ASSERT_STRING_CONTAINS(html, "w/o leader node");
        const auto unassigned = html.find("w/o leader node");
        UNIT_ASSERT_STRING_CONTAINS(html.substr(unassigned, html.find("</tr>", unassigned) - unassigned), "<td>3</td>");
        for (ui64 id : test.Tablets) {
            UNIT_ASSERT_STRING_CONTAINS(html, TStringBuilder() << ">" << id << "</a>");
        }
    }

    Y_UNIT_TEST(TestMonDiagnosticsExactJsonIds) {
        TMonDiagnosticsTest test;
        test.Runtime.RunCall([&] {
            for (ui64 id : test.Tablets) {
                test.Hive->RecordTabletEvent(*test.Hive->FindTablet(id), NHive::EHiveEventType::Starting,
                    NHive::EHiveEventReason::BootQueue);
            }
            return 0;
        });
        auto check = [&](const NJson::TJsonValue& tablets) {
            THashSet<TString> ids;
            for (const auto& tablet : tablets.GetArraySafe()) {
                UNIT_ASSERT_VALUES_EQUAL(tablet["TabletIdString"].GetString(), ToString(tablet["TabletId"].GetUInteger()));
                ids.insert(tablet["TabletIdString"].GetString());
            }
            for (ui64 id : test.Tablets) {
                UNIT_ASSERT(id > (1ULL << 53));
                UNIT_ASSERT(ids.contains(ToString(id)));
            }
        };
        check(test.Json("page=Events&kind=tablet&format=json")["Events"]);
        const auto node = test.Json(TStringBuilder() << "page=NodeInfo&format=json&node=" << test.Runtime.GetNodeId(0));
        check(node["Tablets"]["Dummy"]["Tablets"]);
    }

    Y_UNIT_TEST(TestMonResumeTabletTxType) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        THolder<TEvHive::TEvCreateTablet> ev = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tablet, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ResumeTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
        }

        UNIT_ASSERT_GT(GetTabletTxCompleted(runtime, hiveTablet, "Hive/TxMonResumeTablet"), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetTabletTxCompleted(runtime, hiveTablet, "Hive/TxMonStopTablet"), 0);
    }

    Y_UNIT_TEST(TestTabletAvailability) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }
        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("TabletAvailability");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("changetype");
            p3->SetValue(TStringBuilder() << (ui32)TTabletTypes::Dummy);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("maxcount");
            p4->SetValue("0");
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("node");
            p5->SetValue(TStringBuilder() << runtime.GetNodeId(0));
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }

        runtime.DispatchEvents();

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        auto tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);

        MakeSureTabletIsDown(runtime, tabletId, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("TabletAvailability");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("resettype");
            p3->SetValue(TStringBuilder() << (ui32)TTabletTypes::Dummy);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("node");
            p4->SetValue(TStringBuilder() << runtime.GetNodeId(0));
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }

        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestTabletAvailabilityExplicitAllowSurvivesNodeRestart) {
        // Dummy is banned by default, then explicitly allowed on the node via the UI.
        // The explicit allow must survive the node re-registering in hive.
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            auto* limit = app.HiveConfig.AddDefaultTabletLimit();
            limit->SetType(TTabletTypes::Dummy);
            limit->SetMaxCount(0);
        });

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        auto tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("TabletAvailability");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("resettype");
            p3->SetValue(TStringBuilder() << (ui32)TTabletTypes::Dummy);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("node");
            p4->SetValue(TStringBuilder() << runtime.GetNodeId(0));
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }

        MakeSureTabletIsUp(runtime, tabletId, 0);

        // restart the node's local
        SendKillLocal(runtime, 0);
        WaitForEvServerDisconnected(runtime);
        CreateLocal(runtime, 0);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // restart hive
        runtime.Register(CreateTabletKiller(hiveTablet));
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        MakeSureTabletIsUp(runtime, tabletId, 0);
    }

    Y_UNIT_TEST(TestSetDomain) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.AddAllowedDomains();
        createTablet->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet->Record.MutableAllowedDomains(0)->SetPathId(1);
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, tablet, 0);

        TString program = TStringBuilder() << "((let result (UpdateRow 'Tablet '('('TabletID (Uint64  '" << tablet << " ))) '('('ObjectDomain))))(return result))";
        auto mkql = std::make_unique<TEvTablet::TEvLocalMKQL>();
        mkql->Record.MutableProgram()->MutableProgram()->SetText(program);
        runtime.SendToPipe(hiveTablet, sender, mkql.release());
        {
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEvent<TEvTablet::TEvLocalMKQLResponse>(handle);
        }

        {
            runtime.Register(CreateTabletKiller(hiveTablet));
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        TSubDomainKey newDomain(1'000'000, 52);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("SetDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("schemeshard");
            p4->SetValue(TStringBuilder() << newDomain.GetSchemeShard());
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("pathid");
            p5->SetValue(TStringBuilder() << newDomain.GetPathId());
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetStringSafe(), "OK");
        }

        {
            auto ev = std::make_unique<TEvHive::TEvRequestHiveNodeStats>();
            ev->Record.MutableFilterTabletsByObjectDomain()->CopyFrom(newDomain);
            ev->Record.SetReturnExtendedTabletInfo(true);
            runtime.SendToPipe(hiveTablet, sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveNodeStats>(handle);
            Ctest << "Hive response: " << resp->Record.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(resp->Record.GetNodeStats(0).GetStateStats(0).GetCount(), 1);
        }
    }

    Y_UNIT_TEST(TestSetDomainAlready) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        TSubDomainKey newDomain(1'000'000, 52);

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.AddAllowedDomains();
        createTablet->Record.MutableAllowedDomains(0)->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet->Record.MutableAllowedDomains(0)->SetPathId(1);
        createTablet->Record.MutableObjectDomain()->SetSchemeShard(newDomain.GetSchemeShard());
        createTablet->Record.MutableObjectDomain()->SetPathId(newDomain.GetPathId());
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, tablet, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("SetDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("schemeshard");
            p4->SetValue(TStringBuilder() << newDomain.GetSchemeShard());
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("pathid");
            p5->SetValue(TStringBuilder() << newDomain.GetPathId());
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetStringSafe(), "ALREADY");
        }
    }

    Y_UNIT_TEST(TestSetDomainError) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        TSubDomainKey newDomain(1'000'000, 52);
        TSubDomainKey wrongOldDomain(1'000'000, 64);

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.MutableObjectDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
        createTablet->Record.MutableObjectDomain()->SetPathId(1);
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, tablet, 0);

        auto getJsonAnswer = [&] {
            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(handle);
            auto lines = SplitString(resp->Blob, "\r\n");
            NJson::TJsonValue value;
            ReadJsonTree(lines.back(), &value, false);
            return value;
        };

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("SetDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("schemeshard");
            p4->SetValue(TStringBuilder() << newDomain.GetSchemeShard());
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("pathid");
            p5->SetValue(TStringBuilder() << newDomain.GetPathId());
            auto* p6 = pb.AddQueryParams();
            p6->SetKey("oldSchemeshard");
            p6->SetValue(TStringBuilder() << wrongOldDomain.GetSchemeShard());
            auto* p7 = pb.AddQueryParams();
            p7->SetKey("oldPathid");
            p7->SetValue(TStringBuilder() << wrongOldDomain.GetPathId());
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            auto value = getJsonAnswer();
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetStringSafe(), "ERROR");
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("SetDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("schemeshard");
            p4->SetValue(TStringBuilder() << newDomain.GetSchemeShard());
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("pathid");
            p5->SetValue(TStringBuilder() << newDomain.GetPathId());
            auto* p6 = pb.AddQueryParams();
            p6->SetKey("oldSchemeshard");
            p6->SetValue(TStringBuilder() << TTestTxConfig::SchemeShard);
            auto* p7 = pb.AddQueryParams();
            p7->SetKey("oldPathid");
            p7->SetValue("1");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetStringSafe(), "OK");
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("SetDomain");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << 0xfa5e7ab1e7); // non-existent id
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("schemeshard");
            p4->SetValue(TStringBuilder() << newDomain.GetSchemeShard());
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("pathid");
            p5->SetValue(TStringBuilder() << newDomain.GetPathId());
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            auto value = getJsonAnswer();
            UNIT_ASSERT_VALUES_EQUAL(value["status"].GetStringSafe(), "ERROR");
        }
    }

    Y_UNIT_TEST(TestReassignNonexistentTablet) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, tablet, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue("52");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 0);
        }

        // this must not block balancer

       {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
            metric->SetTabletID(tablet);
            metric->MutableResourceUsage()->SetNetwork(9000);

            runtime.SendToPipe(hiveTablet, sender, metrics.Release());
       }

       {
           TDispatchOptions options;
           options.FinalEvents.push_back(NHive::TEvPrivate::EvBalancerOut);
           runtime.DispatchEvents(options);
       }
    }

    Y_UNIT_TEST(TestReassignTabletNoOtherGroups) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1); // Only 1 group - nowhere to reassign!

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, tablet, 0);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 0);
        }
    }

    Y_UNIT_TEST(TestReassignTabletAlreadyBlockingStorage) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetMinPeriodBetweenReassign(0);
        });

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet), 0, true);

        MakeSureTabletIsUp(runtime, tablet, 0);

        std::unordered_set<ui64> blockStorageRequests; // every request has its own issuer guid
        auto blockObserver = runtime.AddObserver<TEvBlobStorage::TEvBlock>([&](auto&& ev) {
            if (ev->Get()->TabletId == tablet) {
                blockStorageRequests.insert(ev->Get()->IssuerGuid);
            }
        });
        // block storage is never going to complete, so the tablet gets stuck in BlockStorage state
        TBlockEvents<TEvBlobStorage::TEvBlockResult> blockResults(runtime);

        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvReassignTablet(tablet), 0, GetPipeConfigWithRetries());
        runtime.WaitFor("block storage request", [&] { return !blockStorageRequests.empty(); });

        { // reassign the very same tablet once again - that must not block storage concurrently
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("tablet");
            p3->SetValue(TStringBuilder() << tablet);
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("wait"); // the tablet is never going to restart, so there is nothing to wait for
            p4->SetValue("0");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
        }

        runtime.SimulateSleep(TDuration::Seconds(1));

        UNIT_ASSERT_VALUES_EQUAL(blockStorageRequests.size(), 1);
    }

    Y_UNIT_TEST(TestReassignTabletsByPool) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const TActorId sender = runtime.AllocateEdgeActor();

        auto create = [&](ui64 index, const TVector<TChannelBind>& channels) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>(owner, index, TTabletTypes::Dummy, channels);
            const ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(request), 0, true);
            MakeSureTabletIsUp(runtime, tablet, 0);
            return tablet;
        };
        const ui64 first = create(1, {GetChannelBind("def1"), GetChannelBind("def2"), GetChannelBind("def1")});
        const ui64 second = create(2, {GetChannelBind("def2"), GetChannelBind("def1"), GetChannelBind("def2")});
        const ui64 excluded = create(3, {GetChannelBind("def2"), GetChannelBind("def2"), GetChannelBind("def2")});

        auto info = [&](ui64 tablet) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo({
                .TabletId = tablet,
                .ReturnChannelHistory = true,
            }));
            TAutoPtr<IEventHandle> handle;
            return runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle)->Record.GetTablets(0);
        };
        const auto excludedBefore = info(excluded);

        TBlockEvents<TEvHive::TEvReassignTablet> blocked(runtime);
        auto request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
        request->Record.SetStoragePool("def1");
        request->Record.SetMaxInFlight(1);
        runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetSelectedTablets(), 2);

        const auto job = response->Record;

        THashSet<ui64> seen;
        for (ui32 i = 0; i < 2; ++i) {
            runtime.WaitFor("next pool reassign", [&] { return !blocked.empty(); });
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1); // max_in_flight applies to the whole job
            const auto& reassign = blocked.front()->Get()->Record;
            const ui64 tablet = reassign.GetTabletID();
            UNIT_ASSERT(seen.insert(tablet).second);
            const TVector<ui32> channels(reassign.GetChannels().begin(), reassign.GetChannels().end());
            if (tablet == first) {
                UNIT_ASSERT_VALUES_EQUAL(channels, (TVector<ui32>{0, 2}));
            } else {
                UNIT_ASSERT_VALUES_EQUAL(tablet, second);
                UNIT_ASSERT_VALUES_EQUAL(channels, (TVector<ui32>{1}));
            }
            blocked.Unblock(1);
        }
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(blocked.empty());
        for (ui32 channel = 0; channel < 3; ++channel) {
            UNIT_ASSERT_VALUES_EQUAL(info(excluded).GetTabletChannels(channel).SerializeAsString(),
                excludedBefore.GetTabletChannels(channel).SerializeAsString());
        }

        auto get = std::make_unique<NHive::TEvReassignTablets::TEvGetRequest>();
        get->Record.SetReassignId(job.GetReassignId());
        get->Record.SetHiveGeneration(job.GetHiveGeneration());
        runtime.SendToPipe(hiveTablet, sender, get.release(), 0, GetPipeConfigWithRetries());
        const auto completed = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvGetResponse>(handle)->Record;
        UNIT_ASSERT_VALUES_EQUAL(completed.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(completed.GetReady());
        UNIT_ASSERT(!completed.GetCancelled());
        UNIT_ASSERT_VALUES_EQUAL(completed.GetCompletedTablets(), 2);

        // Pool and group filters are intersected, just as in the HTTP handler.
        request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
        request->Record.SetStoragePool("def1");
        request->Record.SetGroupId(excludedBefore.GetTabletChannels(0).GetHistory().rbegin()->GetGroup());
        runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
        response = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetSelectedTablets(), 0);
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(blocked.empty());

        const ui32 group = info(first).GetTabletChannels(0).GetHistory().rbegin()->GetGroup();
        THashMap<ui64, TVector<ui32>> expected;
        for (const ui64 tablet : {first, second}) {
            const auto tabletInfo = info(tablet);
            const TVector<ui32> poolChannels = tablet == first ? TVector<ui32>{0, 2} : TVector<ui32>{1};
            for (const ui32 channel : poolChannels) {
                const auto& channelInfo = tabletInfo.GetTabletChannels(channel);
                if (channelInfo.GetHistory().rbegin()->GetGroup() == group) {
                    expected[tablet].push_back(channel);
                }
            }
        }
        UNIT_ASSERT(!expected.empty());
        request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
        request->Record.SetStoragePool("def1");
        request->Record.SetGroupId(group);
        request->Record.SetMaxInFlight(2);
        runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
        response = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetSelectedTablets(), expected.size());
        runtime.WaitFor("pool and group reassign", [&] { return blocked.size() == expected.size(); });
        for (const auto& event : blocked) {
            const auto& reassign = event->Get()->Record;
            const TVector<ui32> channels(reassign.GetChannels().begin(), reassign.GetChannels().end());
            UNIT_ASSERT_VALUES_EQUAL(channels, expected.at(reassign.GetTabletID()));
            expected.erase(reassign.GetTabletID());
        }
        UNIT_ASSERT(expected.empty());
        blocked.Unblock();
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(blocked.empty());

        request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
        request->Record.SetStoragePool("def1");
        request->Record.SetPercent(50);
        request->Record.SetAsync(true);
        runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
        response = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetSelectedTablets(), 1);
        runtime.WaitFor("partial pool reassign", [&] { return !blocked.empty(); });
        UNIT_ASSERT(blocked.front()->Get()->Record.GetAsync());
        blocked.Stop().Unblock();
    }

    Y_UNIT_TEST(TestReassignTabletsWithExternalBoot) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const auto sender = runtime.AllocateEdgeActor();
        const auto bootOwner = runtime.AllocateEdgeActor(1);
        const auto boot = [&](ui64 tabletId) {
            runtime.SendToPipe(hiveTablet, bootOwner, new TEvHive::TEvInitiateTabletExternalBoot(tabletId),
                1, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<TEvLocal::TEvBootTablet>(bootOwner)->Get()->Record;
        };

        THashMap<ui64, NKikimrLocal::TEvBootTablet> initialBoots;
        for (ui64 i = 0; i < 2; ++i) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, i, TTabletTypes::BlockStorePartition2,
                TVector<TChannelBind>{GetChannelBind("def2"), GetChannelBind("def2"), GetChannelBind("def1")});
            create->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
            const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
            SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, bootOwner);
            initialBoots.emplace(tabletId, boot(tabletId));
        }

        // External owner (for example, NBS) owns these external boots, so Local does not report their startup to Hive.
        ui32 bootRequests = 0;
        auto bootObserver = runtime.AddObserver<TEvLocal::TEvBootTablet>([&](auto& ev) {
            if (initialBoots.contains(ev->Get()->Record.GetInfo().GetTabletID())) {
                ++bootRequests;
            }
        });
        const auto hiveActor = ResolveTablet(runtime, hiveTablet);
        TBlockEvents<TEvTabletBase::TEvBlockBlobStorageResult> blocked(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == hiveActor && initialBoots.contains(ev->Get()->TabletId);
        });
        auto request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
        request->Record.SetStoragePool("def1");
        request->Record.SetMaxInFlight(1);
        runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
        const auto job = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(sender)->Get()->Record;
        UNIT_ASSERT_VALUES_EQUAL(job.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(job.GetSelectedTablets(), initialBoots.size());

        const auto get = [&] {
            auto request = std::make_unique<NHive::TEvReassignTablets::TEvGetRequest>();
            request->Record.SetReassignId(job.GetReassignId());
            request->Record.SetHiveGeneration(job.GetHiveGeneration());
            runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvGetResponse>(sender)->Get()->Record;
        };

        THashSet<ui64> reassigned;
        for (ui32 i = 0; i < initialBoots.size(); ++i) {
            runtime.WaitFor("external tablet storage block", [&] { return !blocked.empty(); }, TDuration::Seconds(10));
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1); // MaxInFlight also applies to external tablets.
            const ui64 tabletId = blocked.front()->Get()->TabletId;
            UNIT_ASSERT(reassigned.insert(tabletId).second);
            const auto running = get();
            UNIT_ASSERT_VALUES_EQUAL(running.GetStatus(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT(!running.GetReady());
            UNIT_ASSERT_VALUES_EQUAL(running.GetCompletedTablets(), i);

            runtime.SendToPipe(hiveTablet, bootOwner, new TEvHive::TEvInitiateTabletExternalBoot(tabletId),
                1, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvBootTabletReply>(bootOwner);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::TRYLATER);

            blocked.Unblock(1);
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender).GetState(),
                static_cast<ui32>(NHive::ETabletState::ReadyToWork));
            // For external tablets we receive restart notifications earlier (when their storage is successfully blocked).
            // This is not an actual restart, but it's the best we can do for external tablets.
            UNIT_ASSERT_VALUES_EQUAL(get().GetCompletedTablets(), i + 1);
        }

        const auto completed = get();
        UNIT_ASSERT_VALUES_EQUAL(completed.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(completed.GetReady());
        UNIT_ASSERT(!completed.GetCancelled());
        UNIT_ASSERT_VALUES_EQUAL(completed.GetCompletedTablets(), initialBoots.size());
        UNIT_ASSERT_VALUES_EQUAL(bootRequests, 0);

        for (const auto& [tabletId, before] : initialBoots) {
            // Externally booted tablets are expected to be booted _some time_ in the future.
            // It's OK to boot them here while we already have restart notification.
            const auto after = boot(tabletId);
            UNIT_ASSERT_VALUES_EQUAL(after.GetInfo().GetTabletID(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(after.GetInfo().GetTabletType(), TTabletTypes::BlockStorePartition2);
            UNIT_ASSERT_GT(after.GetSuggestedGeneration(), before.GetSuggestedGeneration());
            UNIT_ASSERT_VALUES_EQUAL(after.GetInfo().ChannelsSize(), 3);
            for (ui32 channel : {0, 1}) {
                UNIT_ASSERT_VALUES_EQUAL(after.GetInfo().GetChannels(channel).SerializeAsString(),
                    before.GetInfo().GetChannels(channel).SerializeAsString());
            }
            const auto& history = after.GetInfo().GetChannels(2).GetHistory();
            UNIT_ASSERT_VALUES_EQUAL(history.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(history[0].SerializeAsString(),
                before.GetInfo().GetChannels(2).GetHistory(0).SerializeAsString());
            UNIT_ASSERT_GT(history[1].GetFromGeneration(), before.GetSuggestedGeneration());
            UNIT_ASSERT_LE(history[1].GetFromGeneration(), after.GetSuggestedGeneration());
            const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
            UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), 0);
            UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(info.GetLockedToActor()), bootOwner);
        }
    }

    Y_UNIT_TEST(TestStopReassignTablets) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const auto sender = runtime.AllocateEdgeActor();
        THashSet<ui64> secondPool;
        for (ui64 i = 0; i < 4; ++i) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, i, TTabletTypes::Dummy,
                TVector<TChannelBind>(3, GetChannelBind(i < 2 ? "def1" : "def2")));
            const ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
            MakeSureTabletIsUp(runtime, tablet, 0);
            if (i >= 2) {
                secondPool.insert(tablet);
            }
        }

        TBlockEvents<TEvHive::TEvReassignTablet> blocked(runtime);
        auto start = [&](const TString& pool) {
            auto request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
            request->Record.SetStoragePool(pool);
            request->Record.SetMaxInFlight(1);
            runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto reply = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(handle)->Record;
            UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(reply.GetSelectedTablets(), 2);
            UNIT_ASSERT(reply.GetReassignId());
            return reply;
        };
        auto stop = [&](ui64 id, ui64 generation) {
            auto request = std::make_unique<NHive::TEvReassignTablets::TEvCancelRequest>();
            request->Record.SetReassignId(id);
            request->Record.SetHiveGeneration(generation);
            runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            return runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCancelResponse>(handle)->Record.GetStatus();
        };
        auto get = [&](const NKikimrReassignTablets::TEvCreateResponse& job) {
            auto request = std::make_unique<NHive::TEvReassignTablets::TEvGetRequest>();
            request->Record.SetReassignId(job.GetReassignId());
            request->Record.SetHiveGeneration(job.GetHiveGeneration());
            runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            return runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvGetResponse>(handle)->Record;
        };

        const auto first = start("def1");
        runtime.WaitFor("first reassign dispatched", [&] { return blocked.size() == 1; });
        const auto second = start("def2");
        runtime.WaitFor("second reassign dispatched", [&] { return blocked.size() == 2; });
        UNIT_ASSERT_VALUES_UNEQUAL(first.GetReassignId(), second.GetReassignId());
        const ui64 secondStartedTablet = blocked.back()->Get()->Record.GetTabletID();
        UNIT_ASSERT(secondPool.contains(secondStartedTablet));
        const auto running = get(first);
        UNIT_ASSERT_VALUES_EQUAL(running.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT(!running.GetReady());
        UNIT_ASSERT_VALUES_EQUAL(running.GetSelectedTablets(), 2);
        UNIT_ASSERT_VALUES_EQUAL(running.GetCompletedTablets(), 0);

        UNIT_ASSERT_VALUES_EQUAL(stop(first.GetReassignId(), first.GetHiveGeneration() + 1), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(stop(first.GetReassignId(), first.GetHiveGeneration()), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(stop(first.GetReassignId(), first.GetHiveGeneration()), Ydb::StatusIds::SUCCESS);
        const auto cancelled = get(first);
        UNIT_ASSERT(cancelled.GetReady());
        UNIT_ASSERT(cancelled.GetCancelled());

        // Both requests already dispatched are allowed to finish; only the second job continues.
        blocked.Unblock();
        runtime.WaitFor("second job continues", [&] { return !blocked.empty(); });
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1);
        const ui64 nextTablet = blocked.front()->Get()->Record.GetTabletID();
        UNIT_ASSERT(secondPool.contains(nextTablet));
        UNIT_ASSERT_VALUES_UNEQUAL(nextTablet, secondStartedTablet);
        UNIT_ASSERT_VALUES_EQUAL(stop(second.GetReassignId(), second.GetHiveGeneration()), Ydb::StatusIds::SUCCESS);
        blocked.Unblock();
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(blocked.empty());

        runtime.AdvanceCurrentTime(TDuration::Minutes(11));
        UNIT_ASSERT_VALUES_EQUAL(get(first).GetStatus(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(stop(first.GetReassignId(), first.GetHiveGeneration()), Ydb::StatusIds::NOT_FOUND);

        const auto beforeRestart = start("def1");
        RebootTablet(runtime, hiveTablet, sender);
        UNIT_ASSERT_VALUES_EQUAL(get(beforeRestart).GetStatus(), Ydb::StatusIds::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(stop(beforeRestart.GetReassignId(), beforeRestart.GetHiveGeneration()), Ydb::StatusIds::NOT_FOUND);
        blocked.Stop().Unblock();
    }

    Y_UNIT_TEST(TestReassignTabletsWithoutCountConfirmation) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const auto sender = runtime.AllocateEdgeActor();
        constexpr ui32 tabletCount = 1011; // Exceeds the HTTP threshold including its tolerance.
        for (ui32 i = 0; i < tabletCount; ++i) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, i, TTabletTypes::Dummy,
                TVector<TChannelBind>(3, GetChannelBind("def1")));
            SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
        }
        TBlockEvents<TEvHive::TEvReassignTablet> blocked(runtime);
        auto sendHttp = [&](const TString& confirmedCount) {
            NActorsProto::TRemoteHttpInfo request;
            request.SetMethod(HTTP_METHOD_POST);
            request.SetPath("/app");
            for (const auto& [key, value] : TVector<std::pair<TString, TString>>{
                    {"page", "ReassignTablet"}, {"tablet", "all"}, {"storagePool", "def1"},
                    {"wait", "0"}, {"numTablets", confirmedCount}}) {
                if (key == "numTablets" && value.empty()) {
                    continue;
                }
                auto* param = request.AddQueryParams();
                param->SetKey(key);
                param->SetValue(value);
            }
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(request)), 0, GetPipeConfigWithRetries());
        };
        TAutoPtr<IEventHandle> handle;
        sendHttp({});
        const auto* rejected = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(handle);
        UNIT_ASSERT_STRING_CONTAINS(rejected->Blob, "400 Bad Request");
        UNIT_ASSERT_STRING_CONTAINS(rejected->Blob, "must confirm number of tablets");

        auto request = std::make_unique<NHive::TEvReassignTablets::TEvCreateRequest>();
        request->Record.SetStoragePool("def1");
        runtime.SendToPipe(hiveTablet, sender, request.release(), 0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCreateResponse>(handle)->Record;
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(), Ydb::StatusIds::SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(response.GetSelectedTablets(), tabletCount);

        auto stop = std::make_unique<NHive::TEvReassignTablets::TEvCancelRequest>();
        stop->Record.SetReassignId(response.GetReassignId());
        stop->Record.SetHiveGeneration(response.GetHiveGeneration());
        runtime.SendToPipe(hiveTablet, sender, stop.release(), 0, GetPipeConfigWithRetries());
        UNIT_ASSERT_VALUES_EQUAL(runtime.GrabEdgeEventRethrow<NHive::TEvReassignTablets::TEvCancelResponse>(handle)->Record.GetStatus(), Ydb::StatusIds::SUCCESS);

        sendHttp(ToString(tabletCount));
        NJson::TJsonValue started;
        UNIT_ASSERT(ReadJsonTree(runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle)->Json, &started, false));
        UNIT_ASSERT_VALUES_EQUAL(started["tablets"].GetIntegerSafe(), tabletCount);
    }

    Y_UNIT_TEST(TestMonReassignSelectionAndValidation) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        NHive::TTestHive* hive = nullptr;
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
            [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                hive = new NHive::TTestHive(info, tablet);
                return hive;
            });
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const auto sender = runtime.AllocateEdgeActor();
        TVector<ui64> tablets;
        for (ui32 i = 0; i < 2; ++i) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, i, TTabletTypes::Dummy,
                TVector{GetChannelBind("def2"), GetChannelBind("def2"), GetChannelBind("def1")});
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true));
            MakeSureTabletIsUp(runtime, tablets.back(), 0);
        }
        // Unrelated channels must not change the ranking of channels in def1.
        for (ui32 i = 0; i < tablets.size(); ++i) {
            auto* tablet = hive->FindTablet(tablets[i]);
            tablet->TabletStorageInfo->Channels[2].History.back().Timestamp = TInstant::Seconds(10 + i);
            tablet->TabletStorageInfo->Channels[0].History.back().Timestamp = TInstant::Seconds(100 - i);
        }
        auto send = [&](const TString& page, const TString& filters) {
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(
                TStringBuilder() << "/app?page=" << page << filters,
                page == "ReassignTablet" ? HTTP_METHOD_POST : HTTP_METHOD_GET), 0, GetPipeConfigWithRetries());
        };
        TAutoPtr<IEventHandle> handle;
        auto json = [&] {
            NJson::TJsonValue value;
            UNIT_ASSERT(ReadJsonTree(runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle)->Json, &value, false));
            return value;
        };
        auto compare = [&](const TString& filters, const TString& actorChannels, ui64 expected) {
            send("FindTablet", filters);
            const auto preview = json().GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(preview.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(preview[0]["tabletId"].GetStringSafe(), ToString(expected));
            UNIT_ASSERT_VALUES_EQUAL(preview[0]["channels"].GetArraySafe().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(preview[0]["channels"][0].GetIntegerSafe(), 2);
            TBlockEvents<TEvHive::TEvReassignTablet> blocked(runtime);
            send("ReassignTablet", TStringBuilder() << filters << "&tablet=all&wait=0" << actorChannels);
            UNIT_ASSERT_VALUES_EQUAL(json()["tablets"].GetIntegerSafe(), 1);
            runtime.WaitFor("selected reassign tablet", [&] { return !blocked.empty(); });
            UNIT_ASSERT_VALUES_EQUAL(blocked.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(blocked.front()->Get()->Record.GetTabletID(), expected);
            UNIT_ASSERT_VALUES_EQUAL(blocked.front()->Get()->Record.GetChannels(0), 2);
            blocked.Unblock();
            runtime.SimulateSleep(TDuration::Seconds(1));
        };
        compare("&storagePool=def1&percent=50", "", tablets[0]);
        for (auto id : tablets) {
            hive->FindTablet(id)->TabletStorageInfo->Channels[2].History.back().Timestamp = TInstant::Seconds(10);
        }
        compare("&storagePool=def1&percent=50", "", Min(tablets[0], tablets[1]));
        hive->FindTablet(tablets[0])->ChannelProfileNewGroup.set(2);
        compare("&storagePool=def1&percent=50", "", tablets[1]);
        hive->FindTablet(tablets[0])->ChannelProfileNewGroup.reset(2);
        // Restore deterministic timestamps after the completed operation.
        for (ui32 i = 0; i < tablets.size(); ++i) {
            hive->FindTablet(tablets[i])->TabletStorageInfo->Channels[2].History.back().Timestamp = TInstant::Seconds(10 + i);
        }
        const ui32 group = hive->FindTablet(tablets[0])->TabletStorageInfo->Channels[2].History.back().GroupID;
        // Make both current entries match the group so the percentage selects by age.
        hive->FindTablet(tablets[1])->TabletStorageInfo->Channels[2].History.back().GroupID = group;
        compare(TStringBuilder() << "&group=" << group << "&channelFrom=2&channelTo=2&percent=50", "&channel=2", tablets[0]);
        send("FindTablet", "&channelFrom=255&channelTo=255");
        UNIT_ASSERT(json().GetArraySafe().empty());
        send("ReassignTablet", "&tablet=all&channel=255&wait=0");
        UNIT_ASSERT_VALUES_EQUAL(json()["tablets"].GetIntegerSafe(), 0);
        auto* first = hive->FindTablet(tablets[0]);
        const auto oldState = first->State;
        first->State = NHive::ETabletState::Deleting;
        send("FindTablet", TStringBuilder() << "&tablet=" << tablets[0] << "&percent=100");
        UNIT_ASSERT(json().GetArraySafe().empty());
        send("ReassignTablet", TStringBuilder() << "&tablet=" << tablets[0] << "&percent=100&wait=0");
        UNIT_ASSERT_VALUES_EQUAL(json()["tablets"].GetIntegerSafe(), 0);
        first->State = oldState;
        auto history = first->TabletStorageInfo->Channels[2].History;
        first->TabletStorageInfo->Channels[2].History.clear();
        send("FindTablet", TStringBuilder() << "&tablet=" << tablets[0] << "&group=" << group << "&channelFrom=2&channelTo=2");
        UNIT_ASSERT(json().GetArraySafe().empty());
        send("ReassignTablet", TStringBuilder() << "&tablet=" << tablets[0] << "&group=" << group << "&channel=2&wait=0");
        UNIT_ASSERT_VALUES_EQUAL(json()["tablets"].GetIntegerSafe(), 0);
        first->TabletStorageInfo->Channels[2].History = history;
        const ui32 logGroup = first->TabletStorageInfo->Channels[0].History.back().GroupID;
        const ui32 otherLogGroup = first->TabletStorageInfo->Channels[1].History.back().GroupID;
        const ui32 dataGroup = history.back().GroupID;
        auto checkForcedMapping = [&](const TString& filters, const TVector<ui32>& channels, const TVector<ui32>& groups) {
            TBlockEvents<TEvHive::TEvReassignTablet> blocked(runtime);
            send("ReassignTablet", TStringBuilder() << "&tablet=" << tablets[0] << filters << "&wait=0");
            UNIT_ASSERT_VALUES_EQUAL(json()["tablets"].GetIntegerSafe(), 1);
            runtime.WaitFor("forced channels mapped", [&] { return !blocked.empty(); });
            const auto& record = blocked.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.ChannelsSize(), channels.size());
            UNIT_ASSERT_VALUES_EQUAL(record.ForcedGroupIDsSize(), groups.size());
            for (ui32 i = 0; i < channels.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(record.GetChannels(i), channels[i]);
                UNIT_ASSERT_VALUES_EQUAL(record.GetForcedGroupIDs(i), groups[i]);
            }
            blocked.Unblock();
            runtime.SimulateSleep(TDuration::Seconds(1));
        };
        // Unfiltered ordinary-tablet requests keep groups in ascending channel order.
        checkForcedMapping(TStringBuilder() << "&channel=1,0&forcedGroup=" << logGroup << ',' << otherLogGroup,
            {1, 0}, {logGroup, otherLogGroup});
        // Filtering keeps the group paired with its position in the requested channel list.
        checkForcedMapping(TStringBuilder() << "&storagePool=def1&channel=2,0&forcedGroup=" << dataGroup << ',' << logGroup,
            {2}, {dataGroup});
        send("ReassignTablet", TStringBuilder() << "&tablet=" << tablets[0] << "&channel=2,255&forcedGroup=" << dataGroup << ',' << logGroup << "&wait=0");
        UNIT_ASSERT_STRING_CONTAINS(runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(handle)->Blob, "forced reassign channel does not exist");
        send("LandingData", "");
        UNIT_ASSERT_VALUES_EQUAL(json()["ReassignTabletTypes"][0]["name"].GetStringSafe(), "Dummy");
        for (const TString& page : {"FindTablet", "ReassignTablet"}) {
            for (const TString& filter : {
                    "&percent=0.5",
                    "&percent=101",
                    "&percent=-1",
                    "&percent=",
                    "&group=1.5",
                    "&group=bad",
                    "&group=0",
                    "&type=bad",
                    "&tablet=bad",
                    "&tablet=0",
            }) {
                send(page, TStringBuilder() << (filter.StartsWith("&tablet=") ? "" : "&tablet=all") << filter);
                const auto* response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(handle);
                UNIT_ASSERT_STRING_CONTAINS(response->Blob, "400 Bad Request");
            }
        }
        for (const TString& filter : {
                "&channel=",
                "&channel=bad",
                "&channel=256",
                "&channel=1,1",
                "&channel=1,",
                "&channel=1,,2",
                "&inflight=0",
                "&inflight=11",
        }) {
            send("ReassignTablet", TStringBuilder() << "&tablet=all" << filter);
            UNIT_ASSERT_STRING_CONTAINS(runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(handle)->Blob, "400 Bad Request");
        }
    }

    Y_UNIT_TEST(TestMonFindTabletChannelRange) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const auto sender = runtime.AllocateEdgeActor();
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 1, TTabletTypes::Dummy,
            TVector<TChannelBind>(3, GetChannelBind("def1")));
        const auto tabletId = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);
        auto send = [&](const TString& filters) {
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(
                TStringBuilder() << "/app?page=FindTablet&tablet=" << tabletId << filters, HTTP_METHOD_GET), 0, GetPipeConfigWithRetries());
        };
        TAutoPtr<IEventHandle> handle;
        for (const TString& filters : {
                "&channelFrom=5&channelTo=2",
                "&channelFrom=&channelTo=2",
                "&channelFrom=0&channelTo=",
                "&channelFrom=-1&channelTo=2",
                "&channelFrom=0&channelTo=256",
                "&channelFrom=1.5&channelTo=2",
                "&channelFrom=0&channelTo=bad",
        }) {
            send(filters);
            const auto* response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(handle);
            UNIT_ASSERT_STRING_CONTAINS(response->Blob, "400 Bad Request");
            UNIT_ASSERT_STRING_CONTAINS(response->Blob, "invalid channel range");
        }

        auto find = [&](const TString& filters) {
            send(filters);
            const auto* response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            NJson::TJsonValue result;
            UNIT_ASSERT(ReadJsonTree(response->Json, &result, false));
            return result;
        };
        const auto single = find("&channelFrom=1&channelTo=1").GetArraySafe();
        UNIT_ASSERT_VALUES_EQUAL(single.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(single[0]["channels"].GetArraySafe().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(single[0]["channels"][0].GetIntegerSafe(), 1);
        UNIT_ASSERT(find("&channelFrom=255&channelTo=255").GetArraySafe().empty());

        // Omitted bounds keep the API defaults, including one-sided ranges.
        for (const TString& filters : {
                "",
                "&channelFrom=0&channelTo=255",
                "&channelFrom=0",
                "&channelTo=2",
        }) {
            const auto found = find(filters).GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(found.size(), 1);
            const auto& channels = found[0]["channels"].GetArraySafe();
            UNIT_ASSERT_VALUES_EQUAL(channels.size(), 3);
            for (ui32 channel = 0; channel < channels.size(); ++channel) {
                UNIT_ASSERT_VALUES_EQUAL(channels[channel].GetIntegerSafe(), channel);
            }
        }
    }

    Y_UNIT_TEST(TestMonReassignFilters) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 3);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId sender = runtime.AllocateEdgeActor(0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets);
            runtime.DispatchEvents(options);
        }

        std::vector<ui64> tablets;

        {
            THolder<TEvHive::TEvCreateTablet> createTablet1 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, TVector{GetChannelBind("def3"), GetChannelBind("def2"), GetChannelBind("def3")});
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet1), 0, true));
            THolder<TEvHive::TEvCreateTablet> createTablet2 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 2, TTabletTypes::ColumnShard, TVector{3, GetChannelBind("def1")});
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet2), 0, true));
            THolder<TEvHive::TEvCreateTablet> createTablet3 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 3, TTabletTypes::Dummy, TVector{GetChannelBind("def2"), GetChannelBind("def2"), GetChannelBind("def3")});
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet3), 0, true));
            THolder<TEvHive::TEvCreateTablet> createTablet4 = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 4, TTabletTypes::ColumnShard, TVector{GetChannelBind("def2"), GetChannelBind("def1"), GetChannelBind("def1")});
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createTablet4), 0, true));
        }

        for (auto tablet : tablets) {
            MakeSureTabletIsUp(runtime, tablet, 0);
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("channel");
            p3->SetValue("1,2");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("type");
            p4->SetValue(TStringBuilder() << (int)TTabletTypes::ColumnShard);
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("storagePool");
            p5->SetValue("def2");
            auto* p6 = pb.AddQueryParams();
            p6->SetKey("tablet");
            p6->SetValue("all");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 0); // no CS has def2 in channels 1-2
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("channel");
            p3->SetValue("1,2");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("tablet");
            p4->SetValue("all");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 4); // all tablets
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("channel");
            p3->SetValue("0");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("type");
            p4->SetValue(TStringBuilder() << (int)TTabletTypes::ColumnShard);
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("storagePool");
            p5->SetValue("def1");
            auto* p6 = pb.AddQueryParams();
            p6->SetKey("tablet");
            p6->SetValue("all");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 1); // tablet 2
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("channel");
            p3->SetValue("0,1");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("type");
            p4->SetValue(TStringBuilder() << (int)TTabletTypes::ColumnShard);
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("tablet");
            p5->SetValue("all");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 2); // all CS
        }

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_POST);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ReassignTablet");
            auto* p3 = pb.AddQueryParams();
            p3->SetKey("channel");
            p3->SetValue("0,1");
            auto* p4 = pb.AddQueryParams();
            p4->SetKey("storagePool");
            p4->SetValue("def1");
            auto* p5 = pb.AddQueryParams();
            p5->SetKey("tablet");
            p5->SetValue("all");
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto resp = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
            Ctest << "Hive response: " << resp->Json << Endl;
            NJson::TJsonValue value;
            ReadJsonTree(resp->Json, &value, false);
            UNIT_ASSERT_VALUES_EQUAL(value["total"].GetIntegerSafe(), 2); // tablets 2, 4
        }
    }

    Y_UNIT_TEST(TestMonOperatorCommands) {
        class TCommandTestHive : public NHive::TTestHive {
        public:
            using TTestHive::TTestHive;

            void SetBalancerRunning(bool running) {
                BalancerStats[static_cast<size_t>(NHive::EBalancerType::Manual)].IsRunningNow = running;
            }

            size_t GetSubactorCount() const {
                return SubActors.size();
            }

            void AddPastGroup(ui64 tabletId, ui32 group) {
                auto& history = Tablets.at(tabletId).TabletStorageInfo->Channels.front().History;
                UNIT_ASSERT(!history.empty());
                history.front().FromGeneration = std::max<ui32>(history.front().FromGeneration, 1);
                history.insert(history.begin(), TTabletChannelInfo::THistoryEntry(0, group));
            }

            void RemovePastGroup(ui64 tabletId) {
                auto& history = Tablets.at(tabletId).TabletStorageInfo->Channels.front().History;
                history.erase(history.begin());
            }
        };

        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor();
        TCommandTestHive* hive = nullptr;
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
            [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                hive = new TCommandTestHive(info, tablet);
                return hive;
            });
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        auto request = [&](const TString& query, TStringBuf status = "200 Ok", HTTP_METHOD method = HTTP_METHOD_POST) {
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo("/app?" + query, method),
                0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(sender);
            const auto& http = response->Get()->Blob;
            UNIT_ASSERT_STRING_CONTAINS(http, TStringBuilder() << "HTTP/1.1 " << status << "\r\n");
            NJson::TJsonValue result;
            UNIT_ASSERT_C(NJson::ReadJsonTree(http.substr(http.find("\r\n\r\n") + 4), &result), http);
            return result;
        };

        // The running gate must be observable, and invalid input must never start another actor.
        hive->SetBalancerRunning(true);
        const auto subactors = hive->GetSubactorCount();
        for (const TString& page : {TString("Rebalance"), TString("StorageRebalance")}) {
            const TString prefix = "page=" + page;
            UNIT_ASSERT_VALUES_EQUAL(request(prefix, "409 Conflict")["status"].GetString(), "NOT_STARTED");
            UNIT_ASSERT(request(prefix, "400 Bad Request", HTTP_METHOD_GET).Has("error"));
            for (const TString& value : {"", "0", "-1", "1.5", "1e0", "18446744073709551616", "bad"}) {
                UNIT_ASSERT(request(prefix + "&inflight=" + value, "400 Bad Request").Has("error"));
            }
            // No narrowing to int32 or double: this remains a legitimate uint64 setting.
            UNIT_ASSERT_VALUES_EQUAL(request(prefix + "&inflight=18446744073709551615", "409 Conflict")["status"].GetString(), "NOT_STARTED");
            UNIT_ASSERT_VALUES_EQUAL(request(prefix + "&inflight=0001", "409 Conflict")["status"].GetString(), "NOT_STARTED");
        }
        for (const TString& value : {"", "-1", "1.5", "2147483648", "bad"}) {
            UNIT_ASSERT(request("page=Rebalance&movements=" + value, "400 Bad Request").Has("error"));
        }
        for (const TString& value : {"", "-1", "1.5", "18446744073709551616", "bad"}) {
            UNIT_ASSERT(request("page=StorageRebalance&reassigns=" + value, "400 Bad Request").Has("error"));
        }
        UNIT_ASSERT_VALUES_EQUAL(hive->GetSubactorCount(), subactors);
        hive->SetBalancerRunning(false);
        UNIT_ASSERT_VALUES_EQUAL(request("page=Rebalance&movements=0&inflight=1")["status"].GetString(), "STARTED");
        runtime.WaitFor("balancer finishes", [&] { return hive->GetSubactorCount() == subactors; });
        UNIT_ASSERT_VALUES_EQUAL(request("page=StorageRebalance&reassigns=0&inflight=1")["status"].GetString(), "STARTED");
        runtime.WaitFor("balancer finishes", [&] { return hive->GetSubactorCount() == subactors; });

        for (const TString& value : {"", "0", "11", "-1", "1.5", "4294967296", "bad"}) {
            UNIT_ASSERT(request("page=MoveData&group=12345&inflight=" + value, "400 Bad Request").Has("error"));
        }
        UNIT_ASSERT(request("page=MoveData&group=12345", "400 Bad Request", HTTP_METHOD_GET).Has("error"));
        for (const TString& value : {"", "-1", "1.5", "9223372036854775808", "bad"}) {
            UNIT_ASSERT(request("page=MoveData&group=12345&numTablets=" + value, "400 Bad Request").Has("error"));
        }
        const auto empty = request("page=MoveData&group=12345&inflight=10");
        UNIT_ASSERT_VALUES_EQUAL(empty["status"].GetString(), "NO_TABLETS");
        UNIT_ASSERT_VALUES_EQUAL(empty["tablets"].GetUInteger(), 0);

        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        const ui64 tablet = SendCreateTestTablet(runtime, hiveTablet, owner, std::move(create), 0, true);
        MakeSureTabletIsUp(runtime, tablet, 0);
        hive->AddPastGroup(tablet, 12345);
        auto preview = request("page=MoveData&group=12345&dryRun=1", "200 Ok", HTTP_METHOD_GET);
        UNIT_ASSERT_VALUES_EQUAL(preview["status"].GetString(), "READY");
        UNIT_ASSERT_VALUES_EQUAL(preview["tablets"].GetUInteger(), 1);

        // The target may disappear between preview and POST; do not claim a launch in that case.
        hive->RemovePastGroup(tablet);
        const auto disappeared = request("page=MoveData&group=12345");
        UNIT_ASSERT_VALUES_EQUAL(disappeared["status"].GetString(), "NO_TABLETS");
        UNIT_ASSERT_VALUES_EQUAL(disappeared["tablets"].GetUInteger(), 0);
        hive->AddPastGroup(tablet, 12345);
        TBlockEvents<TEvTablet::TEvMoveData> moves(runtime);
        const auto started = request("page=MoveData&group=12345&inflight=1");
        UNIT_ASSERT_VALUES_EQUAL(started["status"].GetString(), "STARTED");
        UNIT_ASSERT_VALUES_EQUAL(started["tablets"].GetUInteger(), 1);
        runtime.WaitFor("MoveData reaches the selected tablet", [&] { return !moves.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(moves.size(), 1);
    }

    Y_UNIT_TEST(TestMonSettingsUint64Validation) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId sender = runtime.AllocateEdgeActor();
        NHive::TTestHive* hive = nullptr;
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
            [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                hive = new NHive::TTestHive(info, tablet);
                return hive;
            });
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const ui64 defaultSequenceSize = hive->GetRequestSequenceSize();

        auto update = [&](const TVector<std::pair<TString, TString>>& params, bool invalid = false, HTTP_METHOD method = HTTP_METHOD_POST) {
            NActorsProto::TRemoteHttpInfo request;
            request.SetMethod(method);
            request.SetPath("/app");
            auto* page = request.AddQueryParams();
            page->SetKey("page");
            page->SetValue("Settings");
            for (const auto& [key, value] : params) {
                auto* param = request.AddPostParams();
                param->SetKey(key);
                param->SetValue(value);
            }
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(std::move(request)), 0, GetPipeConfigWithRetries());
            TString json;
            if (invalid) {
                const auto response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(sender);
                UNIT_ASSERT_STRING_CONTAINS(response->Get()->Blob, "400 Bad Request");
                json = response->Get()->Blob.substr(response->Get()->Blob.find("\r\n\r\n") + 4);
            } else {
                json = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(sender)->Get()->Json;
            }
            NJson::TJsonValue result;
            UNIT_ASSERT(NJson::ReadJsonTree(json, &result));
            return result;
        };
        auto settingsPage = [&] {
            runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo("/app?page=Settings"), 0, GetPipeConfigWithRetries());
            return runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(sender)->Get()->Html;
        };
        auto checkValue = [&](const TString& value, ui64 expected) {
            UNIT_ASSERT_VALUES_EQUAL(update({{"RequestSequenceSize", value}})["status"].GetString(), "ok");
            UNIT_ASSERT_VALUES_EQUAL(hive->GetRequestSequenceSize(), expected);
        };

        checkValue("0", 0);
        checkValue("00015", 15);
        checkValue("18446744073709551615", Max<ui64>());
        RebootTablet(runtime, hiveTablet, sender);
        UNIT_ASSERT_VALUES_EQUAL(hive->GetRequestSequenceSize(), Max<ui64>());
        checkValue("", defaultSequenceSize);
        RebootTablet(runtime, hiveTablet, sender);
        UNIT_ASSERT_VALUES_EQUAL(hive->GetRequestSequenceSize(), defaultSequenceSize);
        checkValue("15", 15);

        const TString originalPage = settingsPage();
        for (const TString& invalid : {"1.5", "-1", "+1", "1e3", "18446744073709551616", " 1", "1 ", "abc"}) {
            // Valid updates that would run before and after the bad integer must also stay unapplied.
            const auto result = update({{"MaxBootBatchSize", "7"}, {"RequestSequenceSize", invalid},
                {"DefaultTabletLimit", "DS:0"}, {"allowedMetrics", "DS:000"}, {"resetAllowedMetrics", "1"}}, true);
            UNIT_ASSERT_VALUES_EQUAL_C(result["status"].GetString(), "error", invalid);
            UNIT_ASSERT_STRING_CONTAINS(result["error"].GetString(), "RequestSequenceSize");
            UNIT_ASSERT_VALUES_EQUAL(hive->GetRequestSequenceSize(), 15);
            UNIT_ASSERT_VALUES_EQUAL(settingsPage(), originalPage);
        }
        RebootTablet(runtime, hiveTablet, sender);
        UNIT_ASSERT_VALUES_EQUAL(hive->GetRequestSequenceSize(), 15);
        UNIT_ASSERT_VALUES_EQUAL(settingsPage(), originalPage);

        // The validator must not impose integer syntax on other config types.
        const auto result = update({{"MinScatterToBalance", "0.25"}, {"SpreadNeighbours", "false"},
            {"StorageBalanceStrategy", "0"}});
        UNIT_ASSERT_VALUES_EQUAL(result["status"].GetString(), "ok");
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::CPU>(hive->GetMinScatterToBalance()), 0.25, 0.0001);
        UNIT_ASSERT(!hive->GetSpreadNeighbours());
        UNIT_ASSERT_VALUES_EQUAL(update({{"RequestSequenceSize", "20"}}, false, HTTP_METHOD_GET)["status"].GetString(), "error");
        UNIT_ASSERT_VALUES_EQUAL(hive->GetRequestSequenceSize(), 15);
    }

    struct TMonSettingsTest {
        TTestBasicRuntime Runtime{1, false};
        const ui64 Tablet = MakeDefaultHiveID();
        TActorId Sender;
        NHive::TTestHive* Hive = nullptr;

        TMonSettingsTest() {
            Setup(Runtime, true, 1, [](TAppPrepare& app) {
                app.HiveConfig.AddBalancerIgnoreTabletTypes(TTabletTypes::Dummy);
                auto* limit = app.HiveConfig.AddDefaultTabletLimit();
                limit->SetType(TTabletTypes::KeyValue);
                limit->SetMaxCount(0);
            });
            Sender = Runtime.AllocateEdgeActor();
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(Tablet, TTabletTypes::Hive),
                [&](const TActorId& tablet, TTabletStorageInfo* info) -> IActor* {
                    Hive = new NHive::TTestHive(info, tablet);
                    return Hive;
                });
            MakeSureTabletIsUp(Runtime, Tablet, 0);
        }

        void Send(const TVector<std::pair<TString, TString>>& params, TActorId sender) {
            NActorsProto::TRemoteHttpInfo request;
            request.SetMethod(HTTP_METHOD_POST);
            request.SetPath("/app");
            auto* page = request.AddQueryParams();
            page->SetKey("page");
            page->SetValue("Settings");
            for (const auto& [key, value] : params) {
                auto* param = request.AddPostParams();
                param->SetKey(key);
                param->SetValue(value);
            }
            Runtime.SendToPipe(Tablet, sender, new NMon::TEvRemoteHttpInfo(std::move(request)), 0, GetPipeConfigWithRetries());
        }

        NJson::TJsonValue Receive(TActorId sender, bool invalid = false) {
            TString json;
            if (invalid) {
                const auto response = Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteBinaryInfoRes>(sender);
                UNIT_ASSERT_STRING_CONTAINS(response->Get()->Blob, "400 Bad Request");
                json = response->Get()->Blob.substr(response->Get()->Blob.find("\r\n\r\n") + 4);
            } else {
                json = Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(sender)->Get()->Json;
            }
            NJson::TJsonValue result;
            UNIT_ASSERT(NJson::ReadJsonTree(json, &result));
            UNIT_ASSERT_VALUES_EQUAL(result["status"].GetString(), invalid ? "error" : "ok");
            return result;
        }

        NJson::TJsonValue Update(const TVector<std::pair<TString, TString>>& params, bool invalid = false) {
            Send(params, Sender);
            return Receive(Sender, invalid);
        }

        NJson::TJsonValue Read() {
            Runtime.SendToPipe(Tablet, Sender, new NMon::TEvRemoteHttpInfo("/app?page=Settings&format=json"), 0, GetPipeConfigWithRetries());
            return Receive(Sender);
        }
    };

    Y_UNIT_TEST(TestMonSettingsReadback) {
        TMonSettingsTest test;
        auto value = test.Update({{"MaxBootBatchSize", "77"}, {"MinScatterToBalance", "1e+0"}});
        UNIT_ASSERT_VALUES_EQUAL(value["settings"]["MinScatterToBalance"]["value"].GetString(), "1");
        UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::CPU>(test.Hive->GetMinScatterToBalance()), 1, 0.0001);
        UNIT_ASSERT(value["settings"]["MaxBootBatchSize"]["overridden"].GetBoolean());
        value = test.Update({{"MaxBootBatchSize", ""}});
        UNIT_ASSERT_VALUES_EQUAL(value["settings"]["MaxBootBatchSize"]["value"].GetString(), "1000");
        UNIT_ASSERT(!value["settings"]["MaxBootBatchSize"]["overridden"].GetBoolean());

        value = test.Update({{"BalancerIgnoreTabletTypes", "Hive"}});
        UNIT_ASSERT_VALUES_EQUAL(value["settings"]["BalancerIgnoreTabletTypes"]["value"].GetString(), "Hive");
        UNIT_ASSERT_VALUES_EQUAL(value["settings"]["BalancerIgnoreTabletTypes"]["effective"].GetString(), "Dummy;Hive");
        UNIT_ASSERT(value["settings"]["BalancerIgnoreTabletTypes"]["overridden"].GetBoolean());
        test.Update({{"BalancerIgnoreTabletTypes", "Hive"}}); // no-op still returns JSON
        value = test.Update({{"BalancerIgnoreTabletTypes", ""}});
        UNIT_ASSERT_VALUES_EQUAL(value["settings"]["BalancerIgnoreTabletTypes"]["value"].GetString(), "");
        UNIT_ASSERT_VALUES_EQUAL(value["settings"]["BalancerIgnoreTabletTypes"]["effective"].GetString(), "Dummy");
        UNIT_ASSERT(!value["settings"]["BalancerIgnoreTabletTypes"]["overridden"].GetBoolean());

        for (const TString& field : {"TabletEventHistorySize", "NodeEventHistorySize"}) {
            test.Update({{field, "5000"}});
            test.Update({{field, "5001"}}, true);
            UNIT_ASSERT_VALUES_EQUAL(test.Read()["settings"][field]["value"].GetString(), "5000");
        }
        UNIT_ASSERT_VALUES_EQUAL(test.Hive->GetTabletEventHistorySize(), 5000);
        UNIT_ASSERT_VALUES_EQUAL(test.Hive->GetNodeEventHistorySize(), 5000);
        RebootTablet(test.Runtime, test.Tablet, test.Sender);
        UNIT_ASSERT_VALUES_EQUAL(test.Read()["settings"]["NodeEventHistorySize"]["value"].GetString(), "5000");
    }

    Y_UNIT_TEST(TestMonSettingsAtomicValidation) {
        TMonSettingsTest test;
        test.Update({{"MaxBootBatchSize", "77"}, {"BalancerIgnoreTabletTypes", "DataShard"}, {"allowedMetrics", "DS:000"}});
        const TString original = NJson::WriteJson(test.Read(), false);
        for (const auto& [key, value] : TVector<std::pair<TString, TString>>{
            {"BalancerIgnoreTabletTypes", "DataShard;CoordTypo"},
            {"BalancerIgnoreTabletTypes", "CoordTypo"},
            {"BalancerIgnoreTabletTypes", "Hive;"},
            {"DefaultTabletLimit", "DS:0;NoType:0"},
            {"DefaultTabletLimit", "23:0;KV:-1"},
            {"DefaultTabletLimit", "99999:0"},
            {"allowedMetrics", "DS:111;H:01x"},
            {"allowedMetrics", "DS:111;99999:000"},
            {"MinScatterToBalance", "1e 0"},
            {"MinScatterToBalance", "nan"},
            {"MinScatterToBalance", "inf"},
            {"SpreadNeighbours", "typo"},
            {"StorageBalanceStrategy", "999"},
            {"NodeEventHistorySize", "5001"},
        }) {
            auto result = test.Update({{"MaxBootBatchSize", "23"}, {"resetAllowedMetrics", "1"}, {key, value}}, true);
            UNIT_ASSERT_STRING_CONTAINS(result["error"].GetString(), key);
            UNIT_ASSERT_VALUES_EQUAL_C(NJson::WriteJson(test.Read(), false), original, key << "=" << value);
        }
        RebootTablet(test.Runtime, test.Tablet, test.Sender);
        UNIT_ASSERT_VALUES_EQUAL(NJson::WriteJson(test.Read(), false), original);
    }

    Y_UNIT_TEST(TestMonSettingsConcurrentMetricPatches) {
        TMonSettingsTest test;
        auto original = test.Read();
        TString ds = original["allowedMetrics"]["DS"].GetString();
        TString hive = original["allowedMetrics"]["H"].GetString();
        ds[0] = ds[0] == '1' ? '0' : '1';
        ds[1] = ds[1] == '1' ? '0' : '1';
        hive[2] = hive[2] == '1' ? '0' : '1';
        const auto second = test.Runtime.AllocateEdgeActor();
        test.Send({{"allowedMetrics", TStringBuilder() << "DS:" << ds[0] << "--"}}, test.Sender);
        test.Send({{"allowedMetrics", TStringBuilder() << "DS:-" << ds[1] << "-;H:--" << hive[2]}}, second);
        test.Receive(test.Sender);
        test.Receive(second);
        auto result = test.Read();
        UNIT_ASSERT_VALUES_EQUAL(result["allowedMetrics"]["DS"].GetString(), ds);
        UNIT_ASSERT_VALUES_EQUAL(result["allowedMetrics"]["H"].GetString(), hive);
        UNIT_ASSERT(result["allowedMetricsOverridden"].GetBoolean());
        test.Update({{"allowedMetrics", TStringBuilder() << "DS:" << ds[0] << "--"}}); // stale same-value patch
        test.Update({{"allowedMetrics", "DS:---"}});
        RebootTablet(test.Runtime, test.Tablet, test.Sender);
        UNIT_ASSERT_VALUES_EQUAL(test.Read()["allowedMetrics"]["DS"].GetString(), ds);
        result = test.Update({{"resetAllowedMetrics", "1"}});
        UNIT_ASSERT_VALUES_EQUAL(result["allowedMetrics"], original["allowedMetrics"]);
        UNIT_ASSERT(!result["allowedMetricsOverridden"].GetBoolean());
        test.Update({{"resetAllowedMetrics", "1"}}); // resetting an inherited state is also JSON
    }

    Y_UNIT_TEST(TestMonSettingsTabletLimits) {
        TMonSettingsTest test;
        for (const TString& type : {"23", "TxAllocator"}) {
            auto result = test.Update({{"DefaultTabletLimit", type + ":0"}});
            UNIT_ASSERT_VALUES_EQUAL(result["tabletLimits"]["23"].GetString(), "0");
            UNIT_ASSERT_VALUES_EQUAL(test.Hive->GetTabletLimit().at(TTabletTypes::TxAllocator).GetMaxCount(), 0);
            result = test.Update({{"DefaultTabletLimit", type + ":" + ToString(NHive::TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE)}});
            UNIT_ASSERT(!result["tabletLimits"].Has("23"));
        }
        test.Update({{"DefaultTabletLimit", "KV:0"}});
        auto result = test.Update({{"DefaultTabletLimit", TStringBuilder() << "12:" << NHive::TNodeInfo::MAX_TABLET_COUNT_DEFAULT_VALUE}});
        UNIT_ASSERT_VALUES_EQUAL(result["tabletLimits"]["12"].GetString(), "0"); // inherited CMS prohibit
        UNIT_ASSERT_VALUES_EQUAL(test.Hive->GetTabletLimit().at(TTabletTypes::KeyValue).GetMaxCount(), 0);
        const auto html = NHive::GetTypesHtml({TTabletTypes::TxAllocator}, test.Hive->GetTabletLimit());
        UNIT_ASSERT_STRING_CONTAINS(html, "changeDefaultTabletLimit(this, \"23:0\"");
        RebootTablet(test.Runtime, test.Tablet, test.Sender);
        UNIT_ASSERT_VALUES_EQUAL(test.Read()["tabletLimits"]["12"].GetString(), "0");
    }

    Y_UNIT_TEST(TestTabletsStartingCounter) {
      TTestBasicRuntime runtime(1, false);
      Setup(runtime, true);
      const ui64 hiveTablet = MakeDefaultHiveID();
      const ui64 testerTablet = MakeTabletID(false, 1);
      CreateTestBootstrapper(
          runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
          &CreateDefaultHive);
      MakeSureTabletIsUp(runtime, hiveTablet, 0);
      TTabletTypes::EType tabletType = TTabletTypes::Dummy;

      auto getTabletsStartingCounter = [&]() {
        return GetSimpleCounter(runtime, hiveTablet,
                                NHive::COUNTER_TABLETS_STARTING);
      };

      UNIT_ASSERT_VALUES_EQUAL(0, getTabletsStartingCounter());

      TBlockEvents<TEvLocal::TEvTabletStatus> blockStatus(runtime);

      ui64 tabletId = SendCreateTestTablet(
          runtime, hiveTablet, testerTablet,
          MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType,
                                               BINDED_CHANNELS),
          0, false);

      while (blockStatus.empty()) {
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
      }

      UNIT_ASSERT_VALUES_EQUAL(1, getTabletsStartingCounter());
      blockStatus.Stop().Unblock();

      MakeSureTabletIsUp(runtime, tabletId, 0);

      UNIT_ASSERT_VALUES_EQUAL(0, getTabletsStartingCounter());
    }

    Y_UNIT_TEST(TestTabletsStartingCounterExternalBoot) {
      TTestBasicRuntime runtime(1, false);
      Setup(runtime, true);
      const ui64 hiveTablet = MakeDefaultHiveID();
      const ui64 testerTablet = MakeTabletID(false, 1);
      CreateTestBootstrapper(
          runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
          &CreateDefaultHive);
      MakeSureTabletIsUp(runtime, hiveTablet, 0);
      TTabletTypes::EType tabletType = TTabletTypes::Dummy;

      auto getTabletsStartingCounter = [&]() {
        return GetSimpleCounter(runtime, hiveTablet,
                                NHive::COUNTER_TABLETS_STARTING);
      };

      UNIT_ASSERT_VALUES_EQUAL(0, getTabletsStartingCounter());

      THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(
          testerTablet, 0, tabletType, BINDED_CHANNELS));
      ev->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
      ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet,
                                           std::move(ev), 0, false);
      MakeSureTabletIsDown(runtime, tabletId, 0);

      TActorId owner1 = runtime.AllocateEdgeActor(0);
      runtime.SendToPipe(hiveTablet, owner1,
                         new TEvHive::TEvInitiateTabletExternalBoot(tabletId),
                         0, GetPipeConfigWithRetries());

      TAutoPtr<IEventHandle> handle;
      auto *result = runtime.GrabEdgeEvent<TEvLocal::TEvBootTablet>(handle);
      UNIT_ASSERT(result);

      UNIT_ASSERT_VALUES_EQUAL(0, getTabletsStartingCounter());
    }

    Y_UNIT_TEST(TestExternalBootCounters) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMetricsWindowSize(1);
            app.HiveConfig.SetLockedTabletsSendMetrics(true);
        });

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        const auto getTabletsCounter = [&]() {
            return GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU);
        };

        const auto sendMetrics = [&runtime, &hiveTablet](const TActorId& sender, std::vector<std::pair<ui64, ui32>> tabletsIdCpu) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            for (const auto& info : tabletsIdCpu) {
                NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
                metric->SetTabletID(info.first);
                metric->MutableResourceUsage()->SetCPU(info.second);
            }
            runtime.SendToPipe(hiveTablet, sender, metrics.Release());
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
        };

        UNIT_ASSERT_VALUES_EQUAL(0, getTabletsCounter());

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        UNIT_ASSERT_VALUES_EQUAL(0, getTabletsCounter());

        sendMetrics(runtime.AllocateEdgeActor(0), { std::make_pair(tabletId, 30) });
        UNIT_ASSERT_VALUES_EQUAL(30, getTabletsCounter());

        THolder<TEvHive::TEvCreateTablet> evExt(new TEvHive::TEvCreateTablet(testerTablet, 1, tabletType, BINDED_CHANNELS));
        evExt->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        const ui64 tabletIdExt = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(evExt), 0, false);
        MakeSureTabletIsDown(runtime, tabletIdExt, 0);

        UNIT_ASSERT_VALUES_EQUAL(30, getTabletsCounter());

        TAutoPtr<IEventHandle> handle;
        TActorId owner = runtime.AllocateEdgeActor(0);

        runtime.SendToPipe(
            hiveTablet,
            owner,
            new TEvHive::TEvLockTabletExecution(tabletIdExt));
        runtime.GrabEdgeEvent<TEvHive::TEvLockTabletExecutionResult>(handle);

        // tablet receives avg metrics after creating, so 30 + 30
        UNIT_ASSERT_VALUES_EQUAL(60, getTabletsCounter());

        // was 60 and plus delta 80-30=50, result is 80
        sendMetrics(owner, { std::make_pair(tabletIdExt, 80) });
        UNIT_ASSERT_VALUES_EQUAL(110, getTabletsCounter());

        // was 110 and plus deltas 90-30=60, result is 170
        sendMetrics(owner, { std::make_pair(tabletId, 90), std::make_pair(tabletIdExt, 80) });
        UNIT_ASSERT_VALUES_EQUAL(170, getTabletsCounter());

        runtime.SendToPipe(
            hiveTablet,
            owner,
            new TEvHive::TEvUnlockTabletExecution(tabletIdExt));
        runtime.GrabEdgeEvent<TEvHive::TEvUnlockTabletExecutionResult>(handle);

        // tablet metrics are not taken into account right after unlock, so result is 30
        sendMetrics(owner, { std::make_pair(tabletId, 30), std::make_pair(tabletIdExt, 800) });
        UNIT_ASSERT_VALUES_EQUAL(30, getTabletsCounter());
    }

    Y_UNIT_TEST(TestDownCounterDeleteNode) {
        const int NUM_NODES = 2;
        TTestBasicRuntime runtime(NUM_NODES, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetNodeDeletePeriod(1);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NUM_NODES);
            runtime.DispatchEvents(options);
        }

        ui32 nodeIdx = 1;
        ui32 nodeId = runtime.GetNodeId(nodeIdx);
        runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvSetDown(nodeId));
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_NODES_DOWN), 1);

        SendKillLocal(runtime, nodeIdx);
        {
            TDispatchOptions options;
            runtime.AdvanceCurrentTime(TDuration::Seconds(2));
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvDeleteNode);
            runtime.DispatchEvents(options);
        }
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_NODES_DOWN), 0);

        {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvSetDown(nodeId));
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::ERROR);
        }

        {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvSetDown(nodeId, false));
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        }
    }

    Y_UNIT_TEST(TestLockedTabletsMustNotRestart) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMetricsWindowSize(1);
            app.HiveConfig.SetLockedTabletsSendMetrics(true);
        });

        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        THolder<TEvHive::TEvCreateTablet> evExt(new TEvHive::TEvCreateTablet(testerTablet, 1, tabletType, BINDED_CHANNELS));
        evExt->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        const ui64 tabletIdExt = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(evExt), 0, false);

        TAutoPtr<IEventHandle> handle;
        TActorId owner = runtime.AllocateEdgeActor(0);

        const auto tableState = [&runtime, &hiveTablet](ui64 tabletId)
        {
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                if (tabletId == tablet.GetTabletID()) {
                    return (int)tablet.GetVolatileState();
                }
            }
            return -1;
        };

        runtime.SendToPipe(
            hiveTablet,
            owner,
            new TEvHive::TEvLockTabletExecution(tabletIdExt));
        runtime.GrabEdgeEvent<TEvHive::TEvLockTabletExecutionResult>(handle);
        UNIT_ASSERT_EQUAL(NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN, tableState(tabletIdExt));

        runtime.SendToPipe(
            hiveTablet,
            owner,
            new TEvLocal::TEvSyncTablets());
        runtime.DispatchEvents();
        UNIT_ASSERT_EQUAL(NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN, tableState(tabletIdExt));

        runtime.SendToPipe(
            hiveTablet,
            owner,
            new TEvHive::TEvUnlockTabletExecution(tabletIdExt));
        runtime.GrabEdgeEvent<TEvHive::TEvUnlockTabletExecutionResult>(handle);

        runtime.SendToPipe(
            hiveTablet,
            owner,
            new TEvLocal::TEvSyncTablets());
        runtime.DispatchEvents();
        UNIT_ASSERT_UNEQUAL(NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN, tableState(tabletIdExt));
    }

    class TDummyBridge {
        TTestBasicRuntime& Runtime;
        TTestActorRuntimeBase::TEventObserverHolder Observer;
        std::array<std::shared_ptr<TBridgeInfo>, 2> BridgeInfos;
        std::unordered_set<TActorId> Subscribers;
        std::unordered_set<TActorId> IgnoreActors;
        NKikimrConfig::TBridgeConfig BridgeConfig;

        void Notify() {
            for (auto subscriber : Subscribers) {
                auto pile = (subscriber.NodeId() - Runtime.GetNodeId(0)) % 2;
                auto ev  = std::make_unique<TEvNodeWardenStorageConfig>(nullptr, true, BridgeInfos[pile]);
                Runtime.Send(new IEventHandle(subscriber, subscriber, ev.release()));
            }
        }

        static void SetPilePointers(TBridgeInfo& info, ui32 localPile) {
            info.SelfNodePile = &info.Piles[localPile];
            for (const auto& pile : info.Piles) {
                for (ui32 nodeId : pile.StaticNodeIds) {
                    info.StaticNodeIdToPile.emplace(nodeId, &pile);
                }
                if (pile.IsPrimary) {
                    info.PrimaryPile = &pile;
                }
                if (pile.IsBeingPromoted) {
                    info.BeingPromotedPile = &pile;
                }
            }
        }

        void UpdateBridgeInfo(std::invocable<std::shared_ptr<TBridgeInfo>> auto&& func) {
            for (ui32 pile = 0; pile < 2; ++pile) {
                auto newInfo = std::make_shared<TBridgeInfo>();
                newInfo->Piles = BridgeInfos[pile]->Piles;
                func(newInfo);
                SetPilePointers(*newInfo, pile);
                BridgeInfos[pile].swap(newInfo);
            }
            Notify();
        }

        void Observe() {
            Observer = Runtime.AddObserver<TEvNodeWardenStorageConfig>([this](auto&& ev) {
                if (!IgnoreActors.contains(ev->Recipient)) {
                    auto pile = (ev->Sender.NodeId() - Runtime.GetNodeId(0)) % 2;
                    const auto& info = BridgeInfos[pile];
                    ev->Get()->BridgeInfo = info;
                    if (info->Piles[1].Type == NKikimrBridge::BACKUP) {
                        const auto& recipient = ev->GetRecipientRewrite();
                        const auto* actor = recipient.NodeId() ? Runtime.FindActor(recipient) : nullptr;
                        if (!actor || actor->GetActivityType() != NKikimrServices::TActivity::HIVE_ACTOR) {
                            // Only Hive uses backup placement. The fixture has two regular physical storage piles.
                            auto physical = std::make_shared<TBridgeInfo>();
                            physical->Piles = info->Piles;
                            physical->Piles[1].Type = NKikimrBridge::REGULAR;
                            SetPilePointers(*physical, pile);
                            ev->Get()->BridgeInfo = std::move(physical);
                        }
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });
        }

    public:
        TDummyBridge(TTestBasicRuntime& runtime, NKikimrBridge::EPileType secondPileType = NKikimrBridge::REGULAR,
                ui64 secondPileAddedGeneration = 0)
            : Runtime(runtime)
        {
            std::vector<ui32> nodeIds(Runtime.GetNodeCount());
            for (ui32 i = 0; i < Runtime.GetNodeCount(); ++i) {
                nodeIds[i] = Runtime.GetNodeId(i);
            }
            for (ui32 pile = 0; pile < 2; ++pile) {
                BridgeInfos[pile] = std::make_shared<TBridgeInfo>();
                BridgeInfos[pile]->Piles.push_back(TBridgeInfo::TPile{
                    .BridgePileId = TBridgePileId::FromPileIndex(0),
                    .State = NKikimrBridge::TClusterState::SYNCHRONIZED,
                    .IsPrimary = true,
                    .IsBeingPromoted = false,
                });
                BridgeInfos[pile]->Piles.push_back(TBridgeInfo::TPile{
                    .BridgePileId = TBridgePileId::FromPileIndex(1),
                    .Type = secondPileType,
                    .AddedGeneration = secondPileAddedGeneration,
                    .State = NKikimrBridge::TClusterState::SYNCHRONIZED,
                    .IsPrimary = false,
                    .IsBeingPromoted = false,
                });
                for (size_t i = 0; i < 2; ++i) {
                    for (size_t j = i; j < nodeIds.size(); j += 2) {
                        BridgeInfos[pile]->Piles[i].StaticNodeIds.push_back(nodeIds[j]);
                    }
                }
                SetPilePointers(*BridgeInfos[pile], pile);
            }

            BridgeConfig.AddPiles()->SetName("pile0");
            BridgeConfig.AddPiles()->SetName("pile1");
            Runtime.AddAppDataInit([this](ui32, TAppData& appData) {
                appData.BridgeConfig = BridgeConfig;
                appData.BridgeModeEnabled = true;
                appData.SuppressBridgeModeBootstrapperLogic = true;
            });
            Observe();
        }

        void Subscribe(TActorId actor) {
            Subscribers.insert(actor);
        }

        void Unsubscribe(TActorId actor) {
            Subscribers.erase(actor);
        }

        void Ignore(TActorId actor) {
            IgnoreActors.insert(actor);
        }

        void Promote(ui32 pile) {
            UpdateBridgeInfo([pile](std::shared_ptr<TBridgeInfo> newState) {
                for (ui32 i = 0; i < newState->Piles.size(); ++i) {
                    if (i == pile) {
                        newState->Piles[i].IsBeingPromoted = true;
                    } else {
                        newState->Piles[i].IsBeingPromoted = false;
                    }
                }
            });
        }

        void Disconnect(ui32 pile) {
            UpdateBridgeInfo([pile](std::shared_ptr<TBridgeInfo> newState) {
                for (ui32 i = 0; i < newState->Piles.size(); ++i) {
                    if (i == pile) {
                        newState->Piles[i].IsPrimary = false;
                        newState->Piles[i].IsBeingPromoted = false;
                        newState->Piles[i].State = NKikimrBridge::TClusterState::DISCONNECTED;
                    } else {
                        newState->Piles[i].IsPrimary = true;
                        newState->Piles[i].IsBeingPromoted = false;
                    }
                }
            });
        }

        void Reconnect() {
            UpdateBridgeInfo([](std::shared_ptr<TBridgeInfo> newState) {
                for (ui32 i = 0; i < newState->Piles.size(); ++i) {
                    if (newState->Piles[i].State == NKikimrBridge::TClusterState::DISCONNECTED) {
                        newState->Piles[i].State = NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1;
                    }
                }
            });
        }

        void Synchronize() {
            UpdateBridgeInfo([](std::shared_ptr<TBridgeInfo> newState) {
                for (ui32 i = 0; i < newState->Piles.size(); ++i) {
                    if (newState->Piles[i].State == NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1) {
                        newState->Piles[i].State = NKikimrBridge::TClusterState::SYNCHRONIZED;
                    }
                }
            });
        }

        // the switchover has finished: the pile is the primary one, and nothing is being promoted
        void SetPrimary(ui32 pile) {
            UpdateBridgeInfo([pile](std::shared_ptr<TBridgeInfo> newState) {
                for (ui32 i = 0; i < newState->Piles.size(); ++i) {
                    newState->Piles[i].IsPrimary = i == pile;
                    newState->Piles[i].IsBeingPromoted = false;
                }
            });
        }

        void SetPileState(ui32 pile, NKikimrBridge::TClusterState::EPileState state) {
            UpdateBridgeInfo([pile, state](std::shared_ptr<TBridgeInfo> newState) {
                newState->Piles[pile].State = state;
            });
        }

        void SetPileAddedGeneration(ui32 pile, ui64 addedGeneration) {
            UpdateBridgeInfo([pile, addedGeneration](std::shared_ptr<TBridgeInfo> newState) {
                newState->Piles[pile].AddedGeneration = addedGeneration;
            });
        }

        void RegisterBackupPile() {
            UpdateBridgeInfo([](std::shared_ptr<TBridgeInfo> newState) {
                newState->Piles.push_back(TBridgeInfo::TPile{
                    .BridgePileId = TBridgePileId::FromPileIndex(newState->Piles.size()),
                    .Name = "backup",
                    .Type = NKikimrBridge::BACKUP,
                    .State = NKikimrBridge::TClusterState::INACTIVE,
                });
            });
        }
    };

    // Hive along with the tablets started in pile 0, the primary one; the nodes of even indexes belong to pile 0
    struct TBridgeHiveTablets {
        TTestBasicRuntime& Runtime;
        const ui64 HiveTablet = MakeDefaultHiveID();
        const TActorId Sender;
        std::vector<ui64> Tablets;

        TBridgeHiveTablets(TTestBasicRuntime& runtime, TDummyBridge& bridge, ui32 numTablets,
                const TChannelsBindings& channels = BINDED_CHANNELS)
            : Runtime(runtime)
            , Sender(runtime.AllocateEdgeActor(0))
        {
            const ui64 testerTablet = MakeTabletID(false, 1);
            CreateTestBootstrapper(runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            MakeSureTabletIsUp(runtime, HiveTablet, 0);
            bridge.Subscribe(GetHiveActor(runtime, HiveTablet));
            for (ui32 i = 0; i < numTablets; ++i) {
                THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i,
                    TTabletTypes::Dummy, channels));
                Tablets.push_back(SendCreateTestTablet(runtime, HiveTablet, testerTablet, std::move(ev), 0, true));
                MakeSureTabletIsUp(runtime, Tablets.back(), 0);
            }
        }

        NKikimrHive::TTabletInfo GetInfo(ui64 tabletId) {
            return GetHiveTabletInfo(Runtime, HiveTablet, tabletId, Sender, true);
        }

        auto SelectGroups(const TString& pool) {
            auto select = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
            select->Record.SetReturnAllMatchingGroups(true);
            select->Record.AddGroupParameters()->MutableStoragePoolSpecifier()->SetName(pool);
            Runtime.SendToPipe(MakeBSControllerID(), Sender, select.Release());
            auto selected = Runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerSelectGroupsResult>(Sender);
            return selected->Get()->Record.GetMatchingGroups(0).GetGroups();
        }

        void SendMonitor(const TString& query, HTTP_METHOD method) {
            Runtime.Send(new IEventHandle(GetHiveActor(Runtime, HiveTablet), Sender,
                new NMon::TEvRemoteHttpInfo("/app?" + query, method)));
        }

        NJson::TJsonValue GrabMonitorResponse() {
            auto response = Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(Sender, TDuration::Seconds(10));
            UNIT_ASSERT(response);
            NJson::TJsonValue result;
            UNIT_ASSERT(ReadJsonTree(response->Get()->Json, &result, false));
            return result;
        }

        NJson::TJsonValue Monitor(const TString& query, HTTP_METHOD method) {
            SendMonitor(query, method);
            return GrabMonitorResponse();
        }

        void SetGroupDown(ui32 groupId, bool down) {
            Runtime.Send(new IEventHandle(GetBscActor(Runtime, MakeBSControllerID()), Sender,
                new NMon::TEvRemoteHttpInfo(TStringBuilder() << "/app?page=SetDown&group=" << groupId << "&down=" << int(down),
                    HTTP_METHOD_GET)));
            const auto result = GrabMonitorResponse();
            UNIT_ASSERT_VALUES_EQUAL(result["GroupId"].GetIntegerSafe(), groupId);
            UNIT_ASSERT_VALUES_EQUAL(result["Down"].GetBoolean(), down);
        }

        // the number of the tablets running in the pile, as Hive sees it
        ui32 InPile(ui32 pile) {
            Runtime.SendToPipe(HiveTablet, Sender, new TEvHive::TEvRequestHiveInfo(true), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto *response = Runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            ui32 num = 0;
            for (const auto& tablet : response->Record.GetTablets()) {
                num += std::ranges::find(Tablets, tablet.GetTabletID()) != Tablets.end() && tablet.GetNodeID() &&
                    (tablet.GetNodeID() - Runtime.GetNodeId(0)) % 2 == pile;
            }
            return num;
        }
    };

    void CheckStoragePoolAccountingAfterGroupDown(ui32 numGroups, NKikimrBridge::EPileType secondPileType) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, secondPileType);
        Setup(runtime, true, numGroups, [](TAppPrepare& app) {
            app.SetHiveStoragePoolFreshPeriod(TDuration::Hours(1).MilliSeconds());
        }, 1);
        auto channel = GetChannelBind("def1");
        channel.SetSize(1000);
        TBridgeHiveTablets cluster(runtime, bridge, 1, TChannelsBindings(3, channel));
        const auto tabletId = cluster.Tablets.front();
        const auto info = cluster.GetInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(info.TabletChannelsSize(), 3);
        const auto groupId = info.GetTabletChannels(0).GetHistory(0).GetGroup();
        const ui32 originalUnits = std::ranges::count_if(info.GetTabletChannels(), [&](const auto& channel) {
            return channel.GetHistory(0).GetGroup() == groupId;
        });
        const auto hiveActor = GetHiveActor(runtime, cluster.HiveTablet);

        auto checkAccounting = [&](ui32 expectedUnits) {
            runtime.Send(new IEventHandle(hiveActor, cluster.Sender, new TEvHive::TEvRequestHiveStorageStats()));
            const auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveStorageStats>(cluster.Sender);
            for (const auto& pool : response->Get()->Record.GetPools()) {
                if (pool.GetName() == "def1") {
                    UNIT_ASSERT_VALUES_EQUAL(pool.GroupsSize(), numGroups);
                    for (const auto& group : pool.GetGroups()) {
                        if (group.GetGroupID() == groupId) {
                            UNIT_ASSERT_VALUES_EQUAL(group.GetAcquiredUnits(), expectedUnits);
                            UNIT_ASSERT_VALUES_EQUAL(group.GetAcquiredSize(), expectedUnits * channel.GetSize());
                            return;
                        }
                    }
                }
            }
            UNIT_FAIL("No accounting for def1");
        };

        auto setDownAndRefresh = [&](bool down) {
            cluster.SetGroupDown(groupId, down);

            bool refreshed = false;
            auto observer = runtime.AddObserver<TEvBlobStorage::TEvControllerSelectGroupsResult>([&](const auto& ev) {
                if (ev->Recipient == hiveActor && ev->Get()->Record.MatchingGroupsSize() == 1) {
                    const auto& match = ev->Get()->Record.GetMatchingGroups(0);
                    const bool reported = std::ranges::any_of(match.GetGroups(), [&](const auto& group) {
                        return group.GetGroupID() == groupId;
                    });
                    refreshed |= match.GroupsSize() == (down ? numGroups - 1 : numGroups) && reported == !down;
                }
            });
            runtime.Send(new IEventHandle(hiveActor, cluster.Sender, new NHive::TEvPrivate::TEvRefreshStorageInfo()));
            runtime.WaitFor("Hive pool refresh", [&] { return refreshed; }, TDuration::Minutes(1));

            // The lookup shares the refresh reply's priority in Hive's queue.
            runtime.Send(new IEventHandle(hiveActor, cluster.Sender, new TEvHive::TEvLookupChannelInfo(tabletId)));
            runtime.GrabEdgeEventRethrow<TEvHive::TEvChannelInfo>(cluster.Sender);
        };

        checkAccounting(originalUnits);
        setDownAndRefresh(true);
        checkAccounting(originalUnits);
        const ui64 owner = MakeTabletID(false, 1);
        const ui64 newTablet = SendCreateTestTablet(runtime, cluster.HiveTablet, owner, MakeHolder<TEvHive::TEvCreateTablet>(
            owner, 100501, TTabletTypes::Dummy, TChannelsBindings(3, channel)), 0, numGroups > 1);
        const auto beforeRecovery = cluster.GetInfo(newTablet);
        if (numGroups == 1) {
            UNIT_ASSERT_VALUES_EQUAL(beforeRecovery.GetState(), static_cast<ui32>(NHive::ETabletState::GroupAssignment));
            for (const auto& channelInfo : beforeRecovery.GetTabletChannels()) {
                UNIT_ASSERT_VALUES_EQUAL(channelInfo.HistorySize(), 0);
            }
        } else {
            UNIT_ASSERT_VALUES_EQUAL(beforeRecovery.TabletChannelsSize(), 3);
            for (const auto& channelInfo : beforeRecovery.GetTabletChannels()) {
                UNIT_ASSERT_UNEQUAL(channelInfo.GetHistory(0).GetGroup(), groupId);
            }
        }
        setDownAndRefresh(false);
        MakeSureTabletIsUp(runtime, newTablet, 0);
        checkAccounting(originalUnits + (numGroups == 1 ? 3 : 0));
    }

    Y_UNIT_TEST(TestBridgeStoragePoolAccountingAfterGroupDown) {
        CheckStoragePoolAccountingAfterGroupDown(1, NKikimrBridge::BACKUP);
    }

    Y_UNIT_TEST(TestStoragePoolAccountingAfterLastGroupDown) {
        CheckStoragePoolAccountingAfterGroupDown(1, NKikimrBridge::REGULAR);
    }

    Y_UNIT_TEST(TestStoragePoolAccountingAfterOneOfTwoGroupsDown) {
        CheckStoragePoolAccountingAfterGroupDown(2, NKikimrBridge::BACKUP);
    }

    Y_UNIT_TEST(TestShrinkGroupStaysInactiveAfterGoingDown) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP);
        Setup(runtime, true, 5, nullptr, 1);
        auto channel = GetChannelBind("def1");
        channel.SetSize(1000);
        TBridgeHiveTablets cluster(runtime, bridge, 1, TChannelsBindings(3, channel));
        const auto tabletId = cluster.Tablets.front();
        auto shrink = [&](ui32 newSize, ui64 version) {
            auto request = std::make_unique<TEvHive::TEvShrinkStoragePool>();
            request->Record.MutableSubDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
            request->Record.MutableSubDomain()->SetPathId(1);
            request->Record.SetStoragePool("def1");
            request->Record.SetNewSize(newSize);
            request->Record.SetVersion(version);
            runtime.SendToPipe(cluster.HiveTablet, cluster.Sender, request.release(), 0, GetPipeConfigWithRetries());
            const auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvShrinkStoragePoolReply>(cluster.Sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrProto::OK);
            return response->Get()->Record.GetGroupsToRemove();
        };
        const auto selected = shrink(4, 1);
        UNIT_ASSERT_VALUES_EQUAL(selected.size(), 1);
        const auto groupId = selected[0];
        const auto tablet = cluster.GetInfo(tabletId);
        for (const auto& channelInfo : tablet.GetTabletChannels()) {
            UNIT_ASSERT_UNEQUAL(channelInfo.GetHistory(0).GetGroup(), groupId);
        }
        cluster.SetGroupDown(groupId, true);
        UNIT_ASSERT(shrink(4, 1).empty());
        cluster.SetGroupDown(groupId, false);
        auto forceGroup = [&] {
            return cluster.Monitor(TStringBuilder() << "page=ReassignTablet&tablet=" << tabletId
                << "&channel=1&forcedGroup=" << groupId, HTTP_METHOD_POST)["total"].GetIntegerSafe();
        };
        UNIT_ASSERT_VALUES_EQUAL(forceGroup(), 0);
        cluster.SetGroupDown(groupId, true);
        RebootTablet(runtime, cluster.HiveTablet, cluster.Sender);
        UNIT_ASSERT(shrink(4, 1).empty());
        cluster.SetGroupDown(groupId, false);
        UNIT_ASSERT_VALUES_EQUAL(forceGroup(), 0);
        UNIT_ASSERT(shrink(5, 2).empty());
        UNIT_ASSERT_VALUES_EQUAL(forceGroup(), 1);
    }

    void CheckBridgeForcedReassignAfterPoolMove(bool moveAllGroups) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.SetHiveStoragePoolFreshPeriod(TDuration::Hours(1).MilliSeconds());
        });
        TBridgeHiveTablets cluster(runtime, bridge, 2);
        const auto tabletId = cluster.Tablets.front();
        const auto sender = cluster.Sender;

        const auto before = cluster.GetInfo(tabletId);
        const auto oldGroup = static_cast<ui32>(before.GetTabletChannels(0).GetHistory(0).GetGroup());
        const auto dataGroup = before.GetTabletChannels(2).GetHistory(0).GetGroup();

        auto configure = [&](auto fill) {
            auto request = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
            fill(*request->Record.MutableRequest()->AddCommand());
            runtime.SendToPipe(MakeBSControllerID(), sender, request.Release());
            auto response = runtime.GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(sender);
            const auto& result = response->Get()->Record.GetResponse();
            UNIT_ASSERT_C(result.GetSuccess(), result.ShortDebugString());
            return result.GetStatus(0);
        };
        auto readPool = [&](const TString& name) {
            return configure([&](auto& command) {
                auto* read = command.MutableReadStoragePool();
                read->SetBoxId(1);
                read->AddName(name);
            }).GetStoragePool(0);
        };
        auto pool = readPool("def1");
        pool.SetNumGroups(2);
        configure([&](auto& command) { command.MutableDefineStoragePool()->CopyFrom(pool); });
        const auto groups = cluster.SelectGroups("def1");
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const auto newGroup = groups[groups[0].GetGroupID() == oldGroup ? 1 : 0].GetGroupID();

        const auto wrongPools = cluster.Monitor(TStringBuilder() << "page=ReassignTablet&tablet=" << tabletId
            << "&channel=2,0&forcedGroup=" << dataGroup << "," << newGroup, HTTP_METHOD_POST);
        UNIT_ASSERT_VALUES_EQUAL(wrongPools["total"].GetIntegerSafe(), 0);
        const auto reassigned = cluster.Monitor(TStringBuilder() << "page=ReassignTablet&tablet=" << tabletId
            << "&channel=0,2&forcedGroup=" << newGroup << "," << dataGroup, HTTP_METHOD_POST);
        UNIT_ASSERT_VALUES_EQUAL(reassigned["total"].GetIntegerSafe(), 1);

        RebootTablet(runtime, cluster.HiveTablet, sender);
        const auto after = cluster.GetInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletChannels(0).GetHistory().size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletChannels(0).GetHistory(1).GetGroup(), newGroup);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletChannels(2).GetHistory(1).GetGroup(), dataGroup);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletChannels(1).GetHistory().size(), 1);

        const auto hiveActor = GetHiveActor(runtime, cluster.HiveTablet);
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> restart(runtime, [&](const auto& ev) {
            return ev->Sender == hiveActor && ev->GetRecipientRewrite().Hint() == hiveActor.Hint()
                && std::ranges::find(cluster.Tablets, ev->Get()->TabletId.first) != cluster.Tablets.end();
        });
        cluster.SendMonitor(TStringBuilder() << "page=ReassignTablet&tablet=all&type=" << ui32(TTabletTypes::Dummy)
            << "&inflight=1&channel=0&forcedGroup=" << oldGroup, HTTP_METHOD_POST);
        runtime.WaitFor("first tablet in forced batch", [&] { return !restart.empty(); });
        restart.Stop();
        const auto reassignActor = restart.front()->GetRecipientRewrite();
        const auto pendingTablet = restart.front()->Get()->TabletId.first == tabletId ? cluster.Tablets.back() : tabletId;
        const auto pendingChannel = cluster.GetInfo(pendingTablet).GetTabletChannels(0).SerializeAsString();
        const auto origin = readPool("def1");
        const auto target = readPool("def2");
        configure([&](auto& command) {
            auto* move = command.MutableMoveGroups();
            move->SetBoxId(1);
            move->SetOriginStoragePoolId(origin.GetStoragePoolId());
            move->SetOriginStoragePoolGeneration(origin.GetItemConfigGeneration());
            move->SetTargetStoragePoolId(target.GetStoragePoolId());
            move->SetTargetStoragePoolGeneration(target.GetItemConfigGeneration());
            if (!moveAllGroups) {
                move->AddExplicitGroupId(oldGroup);
            }
        });
        bool refreshReceived = false;
        TBlockEvents<NHive::TEvPrivate::TEvProcessIncomingEvent> processIncoming(runtime, [&](const auto& ev) {
            return refreshReceived && ev->Sender == hiveActor && ev->GetRecipientRewrite() == hiveActor;
        });
        auto refresh = runtime.AddObserver<TEvBlobStorage::TEvControllerSelectGroupsResult>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == hiveActor && ev->Get()->Record.GetStatus() == NKikimrProto::OK) {
                for (const auto& match : ev->Get()->Record.GetMatchingGroups()) {
                    for (const auto& group : match.GetGroups()) {
                        if (group.GetGroupID() == oldGroup && group.GetStoragePoolName() == "def2") {
                            refreshReceived = true;
                        }
                    }
                }
            }
        });
        runtime.Send(new IEventHandle(hiveActor, sender, new NHive::TEvPrivate::TEvRefreshStorageInfo()));
        runtime.WaitFor("Hive queues the pool refresh after the group move", [&] { return !processIncoming.empty(); },
            TDuration::Minutes(1));

        // Deliver the restart notification while Hive still has the refresh queued.
        restart.Unblock();
        TDispatchOptions restartDelivery;
        restartDelivery.FinalEvents.emplace_back([&](const IEventHandle& ev) {
            return ev.GetTypeRewrite() == NHive::TEvPrivate::EvRestartComplete && ev.Sender == hiveActor
                && ev.GetRecipientRewrite() == reassignActor;
        });
        UNIT_ASSERT(runtime.DispatchEvents(restartDelivery, TDuration::Seconds(10)));
        processIncoming.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(cluster.GrabMonitorResponse()["total"].GetIntegerSafe(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cluster.GetInfo(pendingTablet).GetTabletChannels(0).SerializeAsString(), pendingChannel);

        runtime.Send(new IEventHandle(hiveActor, sender,
            new TEvHive::TEvReassignTablet(tabletId, {0}, {oldGroup})));
        const auto rejected = runtime.GrabEdgeEventRethrow<NHive::TEvPrivate::TEvRestartCancelled>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(rejected);
        UNIT_ASSERT_VALUES_EQUAL(rejected->Get()->TabletId.first, tabletId);
    }

    Y_UNIT_TEST(TestBridgeForcedReassignAfterPoolExpansion) {
        CheckBridgeForcedReassignAfterPoolMove(false);
    }

    Y_UNIT_TEST(TestBridgeForcedReassignAfterMovingAllGroups) {
        CheckBridgeForcedReassignAfterPoolMove(true);
    }

    Y_UNIT_TEST(TestBridgeForcedReassignAfterStopAndAsyncReassign) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP);
        Setup(runtime, true, 2);
        TBridgeHiveTablets cluster(runtime, bridge, 2);
        const auto hiveActor = GetHiveActor(runtime, cluster.HiveTablet);
        const auto stoppedId = cluster.Tablets.front();
        const auto runningId = cluster.Tablets.back();
        const auto group = cluster.GetInfo(runningId).GetTabletChannels(0).GetHistory(0).GetGroup();
        TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> selection(runtime, [&](const auto& ev) {
            return ev->Recipient != hiveActor;
        });
        cluster.SendMonitor(TStringBuilder() << "page=ReassignTablet&tablet=all&type=" << ui32(TTabletTypes::Dummy)
            << "&channel=0&forcedGroup=" << group, HTTP_METHOD_POST);
        runtime.WaitFor("forced group selection", [&] { return !selection.empty(); });

        runtime.SendToPipe(cluster.HiveTablet, cluster.Sender, new TEvHive::TEvStopTablet(stoppedId, cluster.Sender));
        auto stopped = runtime.GrabEdgeEventRethrow<TEvHive::TEvStopTabletResult>(cluster.Sender);
        UNIT_ASSERT_VALUES_EQUAL(stopped->Get()->Record.GetStatus(), NKikimrProto::OK);
        const auto marked = cluster.Monitor(TStringBuilder() << "page=ReassignTablet&tablet=" << runningId
            << "&channel=1&async=1", HTTP_METHOD_POST);
        UNIT_ASSERT_VALUES_EQUAL(marked["total"].GetIntegerSafe(), 1);

        selection.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(cluster.GrabMonitorResponse()["total"].GetIntegerSafe(), 1);
        const auto stoppedInfo = cluster.GetInfo(stoppedId);
        UNIT_ASSERT_VALUES_EQUAL(stoppedInfo.GetState(), static_cast<ui32>(NHive::ETabletState::Stopped));
        UNIT_ASSERT_VALUES_EQUAL(stoppedInfo.GetTabletChannels(0).HistorySize(), 1);
        const auto runningInfo = cluster.GetInfo(runningId);
        UNIT_ASSERT_VALUES_EQUAL(runningInfo.GetTabletChannels(0).HistorySize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(runningInfo.GetTabletChannels(0).GetHistory(1).GetGroup(), group);
        UNIT_ASSERT_VALUES_EQUAL(runningInfo.GetTabletChannels(1).HistorySize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(runningInfo.GetTabletChannels(2).HistorySize(), 1);
    }

    Y_UNIT_TEST(TestBridgeForcedReassignDuringBackupRegistration) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2);
        TBridgeHiveTablets cluster(runtime, bridge, 3, TChannelsBindings(3, GetChannelBind("def1")));
        const auto groups = cluster.SelectGroups("def1");
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const auto hiveActor = GetHiveActor(runtime, cluster.HiveTablet);
        ui32 selections = 0;
        auto countSelections = runtime.AddObserver<TEvBlobStorage::TEvControllerSelectGroups>([&](const auto& ev) {
            if (ev->Sender != hiveActor) {
                ++selections;
            }
        });
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> restart(runtime);
        cluster.SendMonitor(TStringBuilder() << "page=ReassignTablet&tablet=all&type=" << ui32(TTabletTypes::Dummy)
            << "&inflight=1&channel=1,0&forcedGroup=" << groups[0].GetGroupID() << "," << groups[1].GetGroupID(), HTTP_METHOD_POST);
        runtime.WaitFor("first ordinary reassignment", [&] { return !restart.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(selections, 0);
        bridge.RegisterBackupPile();
        restart.Stop().Unblock();

        UNIT_ASSERT_VALUES_EQUAL(cluster.GrabMonitorResponse()["total"].GetIntegerSafe(), cluster.Tablets.size());
        UNIT_ASSERT_VALUES_EQUAL(selections, 1);
        for (const auto tabletId : cluster.Tablets) {
            const auto info = cluster.GetInfo(tabletId);
            UNIT_ASSERT_VALUES_EQUAL(info.GetTabletChannels(0).GetHistory(1).GetGroup(), groups[0].GetGroupID());
            UNIT_ASSERT_VALUES_EQUAL(info.GetTabletChannels(1).GetHistory(1).GetGroup(), groups[1].GetGroupID());
        }
    }

    Y_UNIT_TEST(TestBridgeForcedReassignQueuedBeforeBackupRegistration) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 1);
        TBridgeHiveTablets cluster(runtime, bridge, 2);
        const auto hiveActor = GetHiveActor(runtime, cluster.HiveTablet);
        const auto stoppedId = cluster.Tablets.front();
        const auto runningId = cluster.Tablets.back();
        const auto group = cluster.GetInfo(runningId).GetTabletChannels(0).GetHistory(0).GetGroup();
        TBlockEvents<TEvHive::TEvReassignTablet> delivery(runtime, [&](const auto& ev) {
            return ev->Recipient == hiveActor && ev->Get()->Record.ForcedGroupIDsSize();
        });
        cluster.SendMonitor(TStringBuilder() << "page=ReassignTablet&tablet=all&type=" << ui32(TTabletTypes::Dummy)
            << "&inflight=2&channel=0&forcedGroup=" << group, HTTP_METHOD_POST);
        runtime.WaitFor("two queued ordinary reassignments", [&] { return delivery.size() == 2; });

        runtime.SendToPipe(cluster.HiveTablet, cluster.Sender, new TEvHive::TEvStopTablet(stoppedId, cluster.Sender));
        auto stopped = runtime.GrabEdgeEventRethrow<TEvHive::TEvStopTabletResult>(cluster.Sender);
        UNIT_ASSERT_VALUES_EQUAL(stopped->Get()->Record.GetStatus(), NKikimrProto::OK);
        bridge.RegisterBackupPile();
        delivery.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(cluster.GrabMonitorResponse()["total"].GetIntegerSafe(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cluster.GetInfo(stoppedId).GetState(), static_cast<ui32>(NHive::ETabletState::Stopped));
        UNIT_ASSERT_VALUES_EQUAL(cluster.GetInfo(runningId).GetTabletChannels(0).HistorySize(), 2);
    }

    Y_UNIT_TEST(TestBridgeForcedReassignDuringTabletHandoff) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP);
        Setup(runtime, true);
        TBridgeHiveTablets cluster(runtime, bridge, 1);
        const auto sender = cluster.Sender;
        const auto tabletId = cluster.Tablets.front();
        const auto dataGroup = cluster.GetInfo(tabletId).GetTabletChannels(2).GetHistory(0).GetGroup();
        const auto owner = MakeTabletID(false, 1);
        const TSubDomainKey tenantDomain(1'000'000, 52);
        TVector<ui64> otherTablets;
        for (ui64 index : {1, 2, 3}) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, index, TTabletTypes::Dummy,
                TVector<TChannelBind>(3, GetChannelBind("def3")));
            if (index == 3) {
                create->Record.MutableObjectDomain()->CopyFrom(tenantDomain);
                create->Record.AddAllowedDomains()->CopyFrom(TSubDomainKey(TTestTxConfig::SchemeShard, 1));
            }
            otherTablets.push_back(SendCreateTestTablet(runtime, cluster.HiveTablet, owner, std::move(create), 0, true));
            MakeSureTabletIsUp(runtime, otherTablets.back(), 0);
        }

        auto balance = MakeHolder<TEvHive::TEvReassignTablet>(tabletId, TVector<ui32>{1}, TVector<ui32>{}, true);
        balance->Record.SetReassignReason(NKikimrHive::TEvReassignTablet::HIVE_REASSIGN_REASON_BALANCE);
        runtime.SendToPipe(cluster.HiveTablet, sender, balance.Release(), 0, GetPipeConfigWithRetries());

        const auto hiveActor = GetHiveActor(runtime, cluster.HiveTablet);
        ui32 selections = 0;
        auto countSelections = runtime.AddObserver<TEvBlobStorage::TEvControllerSelectGroups>([&](const auto& ev) {
            if (ev->Sender != hiveActor) {
                ++selections;
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.GroupParametersSize(), 2);
            }
        });
        TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> selection(runtime, [&](const auto& ev) {
            return ev->Recipient != hiveActor;
        });
        cluster.SendMonitor(TStringBuilder() << "page=ReassignTablet&tablet=all&type=" << ui32(TTabletTypes::Dummy)
            << "&inflight=1&channel=0&forcedGroup=" << dataGroup, HTTP_METHOD_POST);
        runtime.WaitFor("forced group selection", [&] { return !selection.empty(); });
        const auto reassignActor = selection.front()->Recipient;
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> restart(runtime, [&](const auto& ev) {
            return ev->Recipient == reassignActor;
        });
        SendDeleteTestTablet(runtime, cluster.HiveTablet, MakeHolder<TEvHive::TEvDeleteTablet>(owner, 1, 0));
        RebootTablet(runtime, otherTablets[1], runtime.AllocateEdgeActor());
        MakeSureTabletIsUp(runtime, otherTablets[1], 0);

        const auto migratingTablet = otherTablets[2];
        const auto channelBefore = cluster.GetInfo(migratingTablet).GetTabletChannels(0).SerializeAsString();
        const auto childHive = MakeTabletID(false, 2);
        auto seize = MakeHolder<TEvHive::TEvSeizeTablets>();
        seize->Record.SetNewOwnerID(childHive);
        seize->Record.MutableFilterDomain()->CopyFrom(tenantDomain);
        runtime.SendToPipe(cluster.HiveTablet, sender, seize.Release(), 0, GetPipeConfigWithRetries());
        const auto seized = runtime.GrabEdgeEventRethrow<TEvHive::TEvSeizeTabletsReply>(sender);
        UNIT_ASSERT_VALUES_EQUAL(seized->Get()->Record.TabletsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(seized->Get()->Record.GetTablets(0).GetTabletID(), migratingTablet);

        UNIT_ASSERT(restart.empty());
        restart.Stop();
        selection.Stop().Unblock();

        const auto batch = cluster.GrabMonitorResponse();
        UNIT_ASSERT_VALUES_EQUAL(selections, 1);
        UNIT_ASSERT_VALUES_EQUAL(batch["total"].GetIntegerSafe(), 1);
        UNIT_ASSERT_VALUES_EQUAL(cluster.GetInfo(migratingTablet).GetTabletChannels(0).SerializeAsString(), channelBefore);

        const auto state = cluster.Monitor(TStringBuilder() << "page=TabletInfo&tablet=" << tabletId, HTTP_METHOD_GET);
        UNIT_ASSERT_VALUES_EQUAL(state["ChannelProfileReassignReason"].GetStringSafe(), "HIVE_REASSIGN_REASON_BALANCE");
        UNIT_ASSERT(state["ChannelProfileNewGroup"].GetStringSafe().EndsWith("010"));
    }

    Y_UNIT_TEST(TestBridgeForcedReassignWithoutBackupPile) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2);
        const TChannelsBindings channels(3, GetChannelBind("def1"));
        TBridgeHiveTablets cluster(runtime, bridge, 1, channels);
        const auto tabletId = cluster.Tablets.front();
        const auto groups = cluster.SelectGroups("def1");
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);

        const auto result = cluster.Monitor(TStringBuilder() << "page=ReassignTablet&tablet=" << tabletId
            << "&channel=1,0&forcedGroup=" << groups[0].GetGroupID() << "," << groups[1].GetGroupID(), HTTP_METHOD_POST);
        UNIT_ASSERT_VALUES_EQUAL(result["total"].GetIntegerSafe(), 1);
        const auto after = cluster.GetInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletChannels(0).GetHistory(1).GetGroup(), groups[0].GetGroupID());
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletChannels(1).GetHistory(1).GetGroup(), groups[1].GetGroupID());
    }

    void SetupBackupBlobDepotLocals(TTestBasicRuntime& runtime, const std::function<void(TAppPrepare&)>& configure = nullptr) {
        Setup(runtime, false, 2, configure, 1);
        for (ui32 nodeIndex = 0; nodeIndex < runtime.GetNodeCount(); ++nodeIndex) {
            auto local = MakeDefaultLocalConfig();
            local->TabletClassInfo[TTabletTypes::BlobDepot].SetupInfo = new TTabletSetupInfo(
                &NBlobDepot::CreateBlobDepot, TMailboxType::Simple, 0, TMailboxType::Simple, 0);
            CreateLocal(runtime, nodeIndex, std::move(local));
        }
    }

    TTestActorRuntimeBase::TEventObserverHolder MarkBackupPileGroup(TTestBasicRuntime& runtime, const ui32& groupId) {
        // Supply the backup-pile tag on the controller's physical group.
        return runtime.AddObserver<TEvBlobStorage::TEvControllerSelectGroupsResult>([&groupId](const auto& ev) {
            for (auto& match : *ev->Get()->Record.MutableMatchingGroups()) {
                for (auto& group : *match.MutableGroups()) {
                    if (group.GetGroupID() == groupId) {
                        TBridgePileId::FromPileIndex(1).CopyToProto(
                            &group, &NKikimrBlobStorage::TGroupMetrics::TGroupParameters::SetBackupPileId);
                    }
                }
            }
        });
    }

    ui64 CreateBackupBlobDepot(TBridgeHiveTablets& hive, ui64 ownerIdx, ui64 pileGeneration, bool waitForResult,
            NKikimrProto::EReplyStatus expectedStatus = NKikimrProto::OK) {
        const ui64 owner = MakeBSControllerID();
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(
            owner, ownerIdx, TTabletTypes::BlobDepot, TChannelsBindings(3, GetChannelBind("def1")));
        TBridgePileId::FromPileIndex(1).CopyToProto(&create->Record, &NKikimrHive::TEvCreateTablet::SetBackupPileId);
        create->Record.SetBackupPileAddedGeneration(pileGeneration);
        return SendCreateTestTablet(hive.Runtime, hive.HiveTablet, owner, std::move(create), 0, waitForResult, expectedStatus);
    }

    Y_UNIT_TEST(TestBridgeBackupBlobDepotPlacement) {
        constexpr ui64 pileGeneration = 11;
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP, pileGeneration);
        SetupBackupBlobDepotLocals(runtime);
        TBridgeHiveTablets hive(runtime, bridge, 0);
        const auto groups = hive.SelectGroups("def1");
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 primaryGroup = groups[0].GetGroupID();
        const ui32 backupGroup = groups[1].GetGroupID();
        auto markBackup = MarkBackupPileGroup(runtime, backupGroup);

        CreateBackupBlobDepot(hive, 1, pileGeneration - 1, false, NKikimrProto::NOTREADY);
        const ui64 backupTablet = CreateBackupBlobDepot(hive, 1, pileGeneration, true);

        runtime.GetAppData(0).FeatureFlags.SetEnablePacedBackupExport(true);
        auto replay = [&](bool withPile) {
            auto request = MakeHolder<TEvHive::TEvCreateTablet>(
                MakeBSControllerID(), 1, TTabletTypes::BlobDepot, TChannelsBindings(3, GetChannelBind("def1")));
            request->Record.SetCount(1);
            if (withPile) {
                TBridgePileId::FromPileIndex(1).CopyToProto(&request->Record, &NKikimrHive::TEvCreateTablet::SetBackupPileId);
                request->Record.SetBackupPileAddedGeneration(pileGeneration);
            }
            runtime.SendToPipe(hive.HiveTablet, hive.Sender, request.Release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto& reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(handle)->Record;
            UNIT_ASSERT_VALUES_EQUAL(reply.ResultsSize(), 1);
            return reply.GetResults(0);
        };
        const auto matching = replay(true);
        UNIT_ASSERT_VALUES_EQUAL(matching.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(matching.GetTabletID(), backupTablet);
        const auto mismatching = replay(false);
        UNIT_ASSERT_VALUES_EQUAL(mismatching.GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_C(mismatching.GetErrorReason() == NKikimrHive::ERROR_REASON_CREATE_PARAMETERS_MISMATCH, mismatching.ShortDebugString());

        const ui64 owner = MakeTabletID(false, 1);
        const ui64 primaryTablet = SendCreateTestTablet(runtime, hive.HiveTablet, owner,
            MakeHolder<TEvHive::TEvCreateTablet>(
                owner, 1, TTabletTypes::Dummy, TChannelsBindings(3, GetChannelBind("def1"))), 0, true);

        auto checkPlacement = [&](ui64 tabletId, ui32 nodeIndex, ui32 groupId) {
            MakeSureTabletIsUp(runtime, tabletId, 0);
            UNIT_ASSERT_VALUES_EQUAL(ResolveTablet(runtime, tabletId, 0).NodeId(), runtime.GetNodeId(nodeIndex));
            const auto info = hive.GetInfo(tabletId);
            UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), runtime.GetNodeId(nodeIndex));
            UNIT_ASSERT_VALUES_EQUAL(info.TabletChannelsSize(), 3);
            for (const auto& channel : info.GetTabletChannels()) {
                UNIT_ASSERT_VALUES_EQUAL(channel.HistorySize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(channel.GetHistory(0).GetGroup(), groupId);
            }
            return info.GetGeneration();
        };
        auto forceGroup = [&](ui64 tabletId, ui32 groupId) {
            const auto response = hive.Monitor(TStringBuilder() << "page=ReassignTablet&tablet=" << tabletId
                << "&channel=1&forcedGroup=" << groupId, HTTP_METHOD_POST);
            return response["total"].GetIntegerSafe();
        };
        UNIT_ASSERT_VALUES_EQUAL(forceGroup(backupTablet, primaryGroup), 0);
        UNIT_ASSERT_VALUES_EQUAL(forceGroup(primaryTablet, backupGroup), 0);
        checkPlacement(primaryTablet, 0, primaryGroup);
        const ui32 backupTabletGeneration = checkPlacement(backupTablet, 1, backupGroup);

        RebootTablet(runtime, hive.HiveTablet, hive.Sender);
        checkPlacement(primaryTablet, 0, primaryGroup);
        RebootTablet(runtime, backupTablet, hive.Sender);
        UNIT_ASSERT_GT(checkPlacement(backupTablet, 1, backupGroup), backupTabletGeneration);

        UNIT_ASSERT_VALUES_EQUAL(forceGroup(backupTablet, backupGroup), 1);
        const auto info = hive.GetInfo(backupTablet);
        const auto& channel = info.GetTabletChannels(1);
        UNIT_ASSERT(!channel.GetHistory().empty());
        UNIT_ASSERT_VALUES_EQUAL(channel.GetHistory(channel.HistorySize() - 1).GetGroup(), backupGroup);
    }

    Y_UNIT_TEST(TestBridgeBackupBlobDepotReusesPoolAfterPileReprovisioning) {
        constexpr ui64 initialPileGeneration = 11;
        constexpr ui64 replacementPileGeneration = 15;
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP, initialPileGeneration);
        SetupBackupBlobDepotLocals(runtime, [](TAppPrepare& app) {
            app.SetHiveStoragePoolFreshPeriod(TDuration::Hours(1).MilliSeconds());
        });
        TBridgeHiveTablets hive(runtime, bridge, 0);
        const auto hiveActor = GetHiveActor(runtime, hive.HiveTablet);
        const auto groups = hive.SelectGroups("def1");
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        const ui32 originalGroup = groups[0].GetGroupID();
        const ui32 replacementGroup = groups[1].GetGroupID();

        auto checkGroup = [&](ui64 tabletId, ui32 groupId) {
            const auto info = hive.GetInfo(tabletId);
            UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), runtime.GetNodeId(1));
            UNIT_ASSERT_VALUES_EQUAL(info.TabletChannelsSize(), 3);
            for (const auto& channel : info.GetTabletChannels()) {
                UNIT_ASSERT_VALUES_EQUAL(channel.HistorySize(), 1);
                UNIT_ASSERT_VALUES_EQUAL(channel.GetHistory(0).GetGroup(), groupId);
            }
        };

        auto markOriginal = MarkBackupPileGroup(runtime, originalGroup);
        checkGroup(CreateBackupBlobDepot(hive, 1, initialPileGeneration, true), originalGroup);

        bool capture = true;
        TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> oldSelection(runtime, [&](const auto& ev) {
            return capture && ev->Recipient == hiveActor;
        });
        runtime.Send(new IEventHandle(hiveActor, hive.Sender, new NHive::TEvPrivate::TEvRefreshStorageInfo()));
        runtime.WaitFor("refresh from before the backup pile was reprovisioned", [&] { return !oldSelection.empty(); });
        capture = false;
        markOriginal.Remove();

        auto markReplacement = MarkBackupPileGroup(runtime, replacementGroup);
        bridge.SetPileAddedGeneration(1, replacementPileGeneration);
        checkGroup(CreateBackupBlobDepot(hive, 2, replacementPileGeneration, true), replacementGroup);
        markReplacement.Remove();

        oldSelection.Stop().Unblock();
        checkGroup(CreateBackupBlobDepot(hive, 3, replacementPileGeneration, true), replacementGroup);
        UNIT_ASSERT_VALUES_EQUAL(GetHiveActor(runtime, hive.HiveTablet), hiveActor);
    }

    Y_UNIT_TEST(TestBridgeBackupBlobDepotPendingAssignmentAfterPileReuse) {
        constexpr ui64 initialPileGeneration = 11;
        constexpr ui64 replacementPileGeneration = 15;
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime, NKikimrBridge::BACKUP, initialPileGeneration);
        SetupBackupBlobDepotLocals(runtime);
        TBridgeHiveTablets hive(runtime, bridge, 0);
        const auto groups = hive.SelectGroups("def1");
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 2);
        ui32 backupGroup = groups[0].GetGroupID();
        auto markBackup = MarkBackupPileGroup(runtime, backupGroup);

        const auto originalHive = GetHiveActor(runtime, hive.HiveTablet);
        TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> groupSelection(runtime);
        const ui64 tabletId = CreateBackupBlobDepot(hive, 1, initialPileGeneration, false);
        runtime.WaitFor("initial group selection", [&] { return !groupSelection.empty(); });
        const auto pending = hive.GetInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(pending.GetState(), static_cast<ui32>(NHive::ETabletState::GroupAssignment));
        UNIT_ASSERT_VALUES_EQUAL(pending.TabletChannelsSize(), 0);

        TBlockEvents<TEvTablet::TEvBoot> boot(runtime, [&](const auto& ev) {
            return ev->Get()->TabletID == hive.HiveTablet;
        });
        ForwardToTablet(runtime, hive.HiveTablet, hive.Sender, new TEvents::TEvPoisonPill(), 0);
        runtime.WaitFor("replacement Hive boot", [&] { return !boot.empty(); });
        groupSelection.clear();
        bridge.Unsubscribe(originalHive);
        bridge.SetPileAddedGeneration(1, replacementPileGeneration);
        backupGroup = groups[1].GetGroupID();
        boot.Stop().Unblock();
        InvalidateTabletResolverCache(runtime, hive.HiveTablet, 0);
        const auto replacementHive = GetHiveActor(runtime, hive.HiveTablet);
        UNIT_ASSERT_UNEQUAL(replacementHive, originalHive);

        runtime.WaitFor("group selection from the replacement Hive", [&] { return !groupSelection.empty(); });
        TDispatchOptions assignment;
        assignment.FinalEvents.emplace_back([&](IEventHandle& ev) {
            return ev.GetTypeRewrite() == NHive::TEvPrivate::TEvRestartCancelled::EventType
                && ev.Sender == replacementHive && ev.Get<NHive::TEvPrivate::TEvRestartCancelled>()->TabletId.first == tabletId;
        });
        groupSelection.Stop().Unblock();
        UNIT_ASSERT_C(runtime.DispatchEvents(assignment, TDuration::Seconds(10)), "Hive did not cancel the stale tablet's assignment");
        const auto after = hive.GetInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(after.TabletChannelsSize(), 3);
        for (const auto& channel : after.GetTabletChannels()) {
            UNIT_ASSERT_VALUES_EQUAL(channel.HistorySize(), 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(after.GetNodeID(), 0);
        UNIT_ASSERT_VALUES_EQUAL(after.GetState(), static_cast<ui32>(NHive::ETabletState::GroupAssignment));

        const ui64 replacement = CreateBackupBlobDepot(hive, 2, replacementPileGeneration, true);
        const auto replacementInfo = hive.GetInfo(replacement);
        UNIT_ASSERT_VALUES_EQUAL(replacementInfo.GetNodeID(), runtime.GetNodeId(1));
        UNIT_ASSERT_VALUES_EQUAL(replacementInfo.TabletChannelsSize(), 3);
        for (const auto& channel : replacementInfo.GetTabletChannels()) {
            UNIT_ASSERT_VALUES_EQUAL(channel.HistorySize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(channel.GetHistory(0).GetGroup(), backupGroup);
        }
    }

    Y_UNIT_TEST(TestBridgeCreateTablet) {
        TTestBasicRuntime runtime(2, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        ui64 tablet1 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tablet1, 0);
        AssertTabletStartedOnNode(runtime, tablet1, 0);
        bridge.Promote(1);
        ui64 tablet2 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tablet2, 0);
        AssertTabletStartedOnNode(runtime, tablet2, 1);
        bridge.Disconnect(1);
        ui64 tablet3 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 2, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tablet3, 0);
        AssertTabletStartedOnNode(runtime, tablet3, 0);
        bridge.Reconnect();
        ui64 tablet4 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 3, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tablet4, 0);
        AssertTabletStartedOnNode(runtime, tablet4, 0);
        bridge.Synchronize();
        ui64 tablet5 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 4, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tablet5, 0);
        AssertTabletStartedOnNode(runtime, tablet5, 0);
        bridge.Disconnect(0);
        ui64 tablet6 = SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 5, tabletType, BINDED_CHANNELS), 0, true);
        MakeSureTabletIsUp(runtime, tablet6, 0);
        AssertTabletStartedOnNode(runtime, tablet6, 1);
    }

    void TestBridgeDisconnect(TTestBasicRuntime& runtime, TDummyBridge& bridge, ui64 numTablets, bool& activeZone) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const int nodeBase = runtime.GetNodeId(0);
        const ui32 numNodes = runtime.GetNodeCount();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;

        std::unordered_set<ui64> tablets;
        for (ui32 i = 0; i < numTablets; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.insert(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        using TDistribution = std::vector<std::vector<ui64>>;
        auto getDistribution = [hiveTablet, nodeBase, senderA, numNodes, &runtime]() -> TDistribution {
            TDistribution nodeTablets;
            while (true) {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                nodeTablets.clear();
                nodeTablets.resize(numNodes);
                bool unknown = false;
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetNodeID() == 0) {
                        continue;
                    }
                    if (tablet.GetVolatileState() == (ui32)NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN) {
                        unknown = true;
                    }
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < numNodes),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
                if (!unknown) {
                    break;
                }
            }
            return nodeTablets;
        };

        activeZone = true;

        bridge.Disconnect(0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvBootTablet, numTablets);
            runtime.DispatchEvents(options);
        }
        activeZone = false;

        auto distribution = getDistribution();
        for (ui32 i = 0; i < numNodes; i += 2) {
            UNIT_ASSERT(distribution[i].empty());
        }

    }

    Y_UNIT_TEST(TestBridgeDisconnect) {
        static constexpr ui32 NUM_NODES = 3;
        static constexpr ui32 NUM_TABLETS = 5;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true);
        bool unused;
        TestBridgeDisconnect(runtime, bridge, NUM_TABLETS, unused);
    }

    Y_UNIT_TEST(TestBridgeDisconnectWithReboots) {
        static constexpr ui32 NUM_NODES = 2;
        static constexpr ui32 NUM_TABLETS = 2;
        const ui64 hiveTablet = MakeDefaultHiveID();

        TListEventFilter filter = {NHive::TEvPrivate::EvProcessIncomingEvent};
        //THiveEveryEventFilter filter;

        RunTestWithReboots({hiveTablet}, [&]() {
            return filter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime(NUM_NODES, false);
            TDummyBridge bridge(runtime);
            Setup(runtime, true);
            setup(runtime);
            TestBridgeDisconnect(runtime, bridge, NUM_TABLETS, activeZone);
        });
    }

    bool WaitUntil(TTestBasicRuntime& runtime, const std::function<bool()>& condition) {
        bool done = condition();
        for (ui32 i = 0; i < 300 && !done; ++i) {
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            done = condition();
        }
        return done;
    }

    Y_UNIT_TEST(TestPacedInitialBootKeepsRecoverySlot) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
            app.HiveConfig.SetMaxTabletsScheduled(2);
            app.HiveConfig.SetRestartBootReservedPerNode(1);
            auto* backup = app.HiveConfig.MutableBackupInitialBoot();
            backup->SetMaxInFlight(8);
            backup->SetMaxInFlightPerNode(8);
            backup->SetRatePerSecond(100);
            backup->SetBurst(8);
        });
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto edge = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hive, 0);
        ui64 running = SendCreateTestTablet(runtime, hive, owner,
            MakeHolder<TEvHive::TEvCreateTablet>(owner, 99, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        auto initialPending = [&](ui64 tablet) {
            runtime.SendToPipe(hive, edge, new TEvHive::TEvRequestHiveInfo(tablet, false), 0, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(edge);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.TabletsSize(), 1);
            return reply->Get()->Record.GetTablets(0).GetInitialBootPending();
        };
        UNIT_ASSERT(!initialPending(running));
        THashSet<ui64> pending;
        TBlockEvents<TEvLocal::TEvTabletStatus> status(runtime, [&](const auto& ev) {
            const auto& r = ev->Get()->Record;
            return r.GetTabletID() != running && r.GetTabletID() != hive
                && r.GetStatus() == TEvLocal::TEvTabletStatus::StatusOk && !r.GetFollowerId();
        });
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 101, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetCount(4);
        create->Record.SetIsBackup(true);
        runtime.SendToPipe(hive, edge, create.Release(), 0, GetPipeConfigWithRetries());
        const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
        for (const auto& result : reply->Get()->Record.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
            pending.insert(result.GetTabletID());
        }
        UNIT_ASSERT_VALUES_EQUAL(pending.size(), 4);
        UNIT_ASSERT(WaitUntil(runtime, [&] { return !status.empty(); }));
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(status.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hive, NHive::COUNTER_BOOT_BACKUP_IN_FLIGHT), 1);
        for (auto id : pending) {
            UNIT_ASSERT(initialPending(id));
        }
        const auto restarts = GetCumulativeCounter(runtime, hive, NHive::COUNTER_BOOT_RESTART_STARTED);
        RebootTablet(runtime, running, edge);
        MakeSureTabletIsUp(runtime, running, 0);
        UNIT_ASSERT(GetCumulativeCounter(runtime, hive, NHive::COUNTER_BOOT_RESTART_STARTED) > restarts);
        UNIT_ASSERT_VALUES_EQUAL(status.size(), 1);
        status.Stop().Unblock();
        for (auto id : pending) {
            MakeSureTabletIsUp(runtime, id, 0);
            UNIT_ASSERT(!initialPending(id));
        }
        RebootTablet(runtime, hive, edge);
        for (auto id : pending) {
            UNIT_ASSERT(!initialPending(id));
        }
    }

    Y_UNIT_TEST(TestPacedInitialBootSurvivesHiveRestartBeforeFirstStart) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) { app.FeatureFlags.SetEnablePacedBackupExport(true); });
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto edge = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hive, 0);
        TBlockEvents<TEvLocal::TEvBootTablet> boots(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetInfo().GetTabletType() == TTabletTypes::Dummy;
        });
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 701, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetIsBackup(true);
        runtime.SendToPipe(hive, edge, create.Release(), 0, GetPipeConfigWithRetries());
        auto created = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
        const auto tablet = created->Get()->Record.GetTabletID();
        UNIT_ASSERT(tablet);
        runtime.WaitFor("first backup boot request", [&] { return !boots.empty(); });
        UNIT_ASSERT(GetHiveTabletInfo(runtime, hive, tablet, edge).GetInitialBootPending());
        RebootTablet(runtime, hive, edge);
        MakeSureTabletIsUp(runtime, hive, 0);
        UNIT_ASSERT(GetHiveTabletInfo(runtime, hive, tablet, edge).GetInitialBootPending());
        boots.Stop().Unblock();
        MakeSureTabletIsUp(runtime, tablet, 0);
        UNIT_ASSERT(!GetHiveTabletInfo(runtime, hive, tablet, edge).GetInitialBootPending());
    }

    Y_UNIT_TEST(TestPacedLookupReadsCommittedBootStateByIdentity) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) { app.FeatureFlags.SetEnablePacedBackupExport(true); });
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto edge = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hive, 0);
        const auto ready = SendCreateTestTablet(runtime, hive, owner,
            MakeHolder<TEvHive::TEvCreateTablet>(owner, 41, TTabletTypes::Dummy, BINDED_CHANNELS), 0, true);
        TBlockEvents<TEvLocal::TEvBootTablet> boots(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetInfo().GetTabletType() == TTabletTypes::Dummy;
        });
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 42, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetIsBackup(true);
        runtime.SendToPipe(hive, edge, create.Release(), 0, GetPipeConfigWithRetries());
        const auto created = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
        const ui64 pending = created->Get()->Record.GetTabletID();
        UNIT_ASSERT(pending);
        runtime.WaitFor("pending initial boot", [&] { return !boots.empty(); });
        auto read = [&](TVector<std::pair<ui64, ui64>> keys) {
            auto req = MakeHolder<TEvHive::TEvLookupTablet>();
            req->Record.SetOwner(owner);
            for (auto [idx, id] : keys) {
                auto& key = *req->Record.AddBootKeys();
                key.SetOwnerIdx(idx);
                key.SetTabletID(id);
            }
            runtime.SendToPipe(hive, edge, req.Release(), 0, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
            return reply->Get()->Record;
        };
        const auto observed = read({{41, ready}, {42, pending}, {99, ready}});
        UNIT_ASSERT_VALUES_EQUAL(observed.GetOrigin(), hive);
        UNIT_ASSERT_VALUES_EQUAL(observed.ResultsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(observed.GetResults(0).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(observed.GetResults(0).HasInitialBootPending() && !observed.GetResults(0).GetInitialBootPending());
        UNIT_ASSERT_VALUES_EQUAL(observed.GetResults(1).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT(observed.GetResults(1).GetInitialBootPending());
        UNIT_ASSERT_VALUES_EQUAL(observed.GetResults(2).GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT(!observed.GetResults(2).HasTabletID());
        boots.Stop().Unblock();
        MakeSureTabletIsUp(runtime, pending, 0);
        RebootTablet(runtime, hive, edge);
        MakeSureTabletIsUp(runtime, hive, 0);
        runtime.GetAppData().FeatureFlags.SetEnablePacedBackupExport(false);
        auto config = runtime.GetAppData().HiveConfig;
        config.SetMaxCreateTabletBatchSize(0);
        ApplyHiveConfig(runtime, hive, edge, config);
        const auto committed = read({{41, ready}, {42, pending}});
        UNIT_ASSERT_VALUES_EQUAL(committed.ResultsSize(), 2);
        for (const auto& entry : committed.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(entry.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(entry.HasInitialBootPending() && !entry.GetInitialBootPending());
        }
        const auto oversized = read(TVector<std::pair<ui64, ui64>>(TEvHive::TEvLookupTablet::MaxBootKeys + 1, {42, pending}));
        UNIT_ASSERT_VALUES_EQUAL(oversized.GetStatus(), NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(oversized.ResultsSize(), 0);
    }

    Y_UNIT_TEST(TestPacedInitialBootRateAndBurst) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
            auto* backup = app.HiveConfig.MutableBackupInitialBoot();
            backup->SetRatePerSecond(2);
            backup->SetBurst(2);
            backup->SetMaxInFlight(10);
            backup->SetMaxInFlightPerNode(10);
        });
        const ui64 hive = MakeDefaultHiveID();
        const auto edge = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hive, 0);
        runtime.EnableScheduleForActor(GetHiveActor(runtime, hive));
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(MakeTabletID(false, 1), 20, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetCount(8);
        create->Record.SetIsBackup(true);
        TVector<TInstant> starts;
        auto observer = runtime.AddObserver<TEvLocal::TEvBootTablet>([&](const auto& ev) {
            if (ev->Get()->Record.GetInfo().GetTabletType() == TTabletTypes::Dummy) {
                starts.push_back(runtime.GetCurrentTime());
            }
        });
        runtime.SendToPipe(hive, edge, create.Release(), 0, GetPipeConfigWithRetries());
        const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultsSize(), 8);
        UNIT_ASSERT(WaitUntil(runtime, [&] { return starts.size() >= 8; }));
        UNIT_ASSERT_VALUES_EQUAL(starts.size(), 8);
        for (size_t i = 2; i < starts.size(); ++i) {
            UNIT_ASSERT_C(starts[i] - starts.front() >= TDuration::MilliSeconds(500 * (i - 1)),
                "initial boot exceeded configured burst and rate");
        }
    }

    void CheckInitialBootAdmissionAfterFlagChange(bool disableBeforeCreate) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
            app.HiveConfig.SetMaxTabletsScheduled(8);
            auto* limits = app.HiveConfig.MutableBackupInitialBoot();
            limits->SetMaxInFlight(1);
            limits->SetMaxInFlightPerNode(8);
            limits->SetRatePerSecond(100);
            limits->SetBurst(8);
        });
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto edge = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hive, 0);
        const auto hiveActor = GetHiveActor(runtime, hive);
        runtime.EnableScheduleForActor(hiveActor);
        TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue> queue(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == hiveActor;
        });
        TBlockEvents<TEvLocal::TEvBootTablet> boots(runtime, [](const auto& ev) {
            return ev->Get()->Record.GetInfo().GetTabletType() == TTabletTypes::Dummy;
        });
        if (disableBeforeCreate) {
            runtime.GetAppData(0).FeatureFlags.SetEnablePacedBackupExport(false);
        }
        auto batch = MakeHolder<TEvHive::TEvCreateTablet>(owner, 100, TTabletTypes::Dummy, BINDED_CHANNELS);
        batch->Record.SetCount(3);
        batch->Record.SetIsBackup(true);
        runtime.SendToPipe(hive, edge, batch.Release(), 0, GetPipeConfigWithRetries());
        auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(edge);
        TVector<ui64> tablets;
        for (const auto& result : reply->Get()->Record.GetResults()) {
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NKikimrProto::OK);
            tablets.push_back(result.GetTabletID());
        }
        UNIT_ASSERT_VALUES_EQUAL(tablets.size(), 3);
        runtime.WaitFor("queued initial starts", [&] { return !queue.empty(); });
        runtime.GetAppData(0).FeatureFlags.SetEnablePacedBackupExport(false);
        const auto backupStarts = GetCumulativeCounter(runtime, hive, NHive::COUNTER_BOOT_BACKUP_STARTED);
        queue.Stop().Unblock();
        runtime.WaitFor("admitted initial start", [&] { return !boots.empty(); });
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(boots.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hive, NHive::COUNTER_BOOT_BACKUP_IN_FLIGHT), 1);

        auto lost = std::move(boots.front());
        boots.pop_front();
        auto failure = IEventHandle::ForwardOnNondelivery(
            std::unique_ptr<IEventHandle>(lost.Release()), TEvents::TEvUndelivered::ReasonActorUnknown);
        UNIT_ASSERT(failure);
        runtime.Send(failure.release());
        boots.Stop().Unblock();
        for (auto id : tablets) {
            MakeSureTabletIsUp(runtime, id, 0);
            UNIT_ASSERT(!GetHiveTabletInfo(runtime, hive, id, edge).GetInitialBootPending());
        }
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, hive, NHive::COUNTER_BOOT_BACKUP_STARTED) - backupStarts, 4);
        const auto ordinaryStarts = GetCumulativeCounter(runtime, hive, NHive::COUNTER_BOOT_RESTART_STARTED);
        auto legacy = MakeHolder<TEvHive::TEvCreateTablet>(owner, 200, TTabletTypes::Dummy, BINDED_CHANNELS);
        legacy->Record.SetIsBackup(true);
        const auto id = SendCreateTestTablet(runtime, hive, owner, std::move(legacy), 0, true);
        UNIT_ASSERT(!GetHiveTabletInfo(runtime, hive, id, edge).GetInitialBootPending());
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(runtime, hive, NHive::COUNTER_BOOT_RESTART_STARTED) - ordinaryStarts, 1);
    }

    Y_UNIT_TEST(TestPacedInitialBootKeepsAdmissionAfterFlagChange) {
        CheckInitialBootAdmissionAfterFlagChange(false);
    }

    Y_UNIT_TEST(TestPacedInitialBootAdmitsBatchWithReceiverFlagOff) {
        CheckInitialBootAdmissionAfterFlagChange(true);
    }

    Y_UNIT_TEST(TestPacedInitialBootMakesProgressWithWaitingFollowers) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.FeatureFlags.SetEnablePacedBackupExport(true);
            app.HiveConfig.SetMaxBootBatchSize(1);
        });
        const ui64 hive = MakeDefaultHiveID();
        const ui64 owner = MakeTabletID(false, 1);
        const auto edge = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hive, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hive, 0);
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(owner, 301, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetIsBackup(true);
        auto* follower = create->Record.AddFollowerGroups();
        follower->SetFollowerCount(1);
        follower->SetLocalNodeOnly(true);
        const auto tablet = SendCreateTestTablet(runtime, hive, owner, std::move(create), 0, false);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            runtime.SendToPipe(hive, edge, new TEvHive::TEvRequestHiveInfo(tablet, true), 0, GetPipeConfigWithRetries());
            const auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(edge);
            const auto& tablets = reply->Get()->Record.GetTablets();
            return tablets.size() == 2 && AllOf(tablets, [](const auto& item) {
                return item.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING;
            });
        }), "a follower waiting for its first leader consumed each scan before the initial boot queue was considered");
    }

    std::optional<bool> ReadPileDrain(TTestActorRuntime& runtime, ui64 hiveTablet, const TActorId& sender, ui32 pile) {
        auto query = MakeHolder<TEvTablet::TEvLocalMKQL>();
        query->Record.MutableProgram()->MutableProgram()->SetText(TStringBuilder()
            << "((let row (SelectRow 'BridgePile '('('Id (Uint32 '" << TBridgePileId::FromPileIndex(pile).GetLocalDb() << "))) '('Drain)))"
            << "(return (AsList (SetResult 'row row))))");
        runtime.SendToPipe(hiveTablet, sender, query.Release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(handle);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetStatus(), NKikimrProto::OK, response->Record.ShortDebugString());
        const auto& result = response->Record.GetExecutionEngineEvaluatedResponse().GetValue().GetStruct(0);
        if (!result.HasOptional() || !result.GetOptional().HasOptional()) {
            return std::nullopt;
        }
        const auto& drain = result.GetOptional().GetOptional().GetStruct(0);
        return drain.HasOptional() && drain.GetOptional().GetBool();
    }

    bool IsPileDrainPersisted(TTestActorRuntime& runtime, ui64 hiveTablet, const TActorId& sender, ui32 pile) {
        return ReadPileDrain(runtime, hiveTablet, sender, pile).value_or(false);
    }

    struct TBridgeDrainTest {
        TTestBasicRuntime Runtime;
        TDummyBridge Bridge;
        const ui64 HiveTablet = MakeDefaultHiveID();
        const ui64 OwnerTablet = MakeTabletID(false, 1);
        TActorId Sender;
        NKikimrConfig::THiveConfig HiveConfig;

        explicit TBridgeDrainTest(ui32 nodes = 2, std::function<void(NKikimrConfig::THiveConfig&)> configure = {})
            : Runtime(nodes, false)
            , Bridge(Runtime)
        {
            Setup(Runtime, true, 2, [&](TAppPrepare& app) {
                app.HiveConfig.SetDrainInflight(1);
                app.HiveConfig.SetEnableFastTabletMove(true);
                if (configure) {
                    configure(app.HiveConfig);
                }
                HiveConfig = app.HiveConfig;
            });
            Sender = Runtime.AllocateEdgeActor(0);
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            Bridge.Subscribe(GetHiveActor(Runtime, HiveTablet));
            Runtime.EnableScheduleForActor(GetHiveActor(Runtime, HiveTablet));
            UNIT_ASSERT_C(WaitUntil(Runtime, [&] {
                Runtime.SendToPipe(HiveTablet, Sender, new TEvHive::TEvRequestHiveDomainStats());
                TAutoPtr<IEventHandle> handle;
                const auto* response = Runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveDomainStats>(handle);
                std::unordered_set<ui32> aliveNodes;
                for (const auto& domain : response->Record.GetDomainStats()) {
                    aliveNodes.insert(domain.GetNodeIds().begin(), domain.GetNodeIds().end());
                }
                return aliveNodes.size() == Runtime.GetNodeCount();
            }), "Locals did not connect to Hive");
        }

        ui64 CreateTablet(ui64 index = 0, bool waitForBoot = true) {
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(OwnerTablet, index, TTabletTypes::Dummy, BINDED_CHANNELS);
            create->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
            return SendCreateTestTablet(Runtime, HiveTablet, OwnerTablet, std::move(create), 0, waitForBoot);
        }

        auto TabletInfo(ui64 tabletId) {
            return GetHiveTabletInfo(Runtime, HiveTablet, tabletId, Sender);
        }

        void SetDown(ui32 nodeIndex, bool down) {
            Runtime.SendToPipe(HiveTablet, Sender, new TEvHive::TEvSetDown(Runtime.GetNodeId(nodeIndex), down));
            TAutoPtr<IEventHandle> handle;
            const auto* response = Runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        }

        bool DrainPending() {
            return IsPileDrainPersisted(Runtime, HiveTablet, Sender, 0);
        }

        bool IsRunningInPile(ui64 tabletId, ui32 pile) {
            const auto info = TabletInfo(tabletId);
            return info.GetNodeID() && (info.GetNodeID() - Runtime.GetNodeId(0)) % 2 == pile &&
                info.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING;
        }

        // nodes with odd indexes are in pile 1: keeping pile 0 down makes hive use pile 1 when the placement allows it
        ui64 CreateTabletInPile1(ui64 index = 0) {
            SetDown(0, true);
            const ui64 tabletId = CreateTablet(index);
            SetDown(0, false);
            UNIT_ASSERT(IsRunningInPile(tabletId, 1));
            return tabletId;
        }
    };

    NActorsProto::TRemoteHttpInfo MakeMoveTabletRequest(ui64 tabletId, ui32 nodeId) {
        NActorsProto::TRemoteHttpInfo request;
        request.SetMethod(HTTP_METHOD_POST);
        request.SetPath("/app");
        const std::pair<TString, TString> params[] = {
            {"page", "MoveTablet"}, {"tablet", ToString(tabletId)}, {"node", ToString(nodeId)}, {"wait", "0"},
        };
        for (const auto& [key, value] : params) {
            auto* param = request.AddQueryParams();
            param->SetKey(key);
            param->SetValue(value);
        }
        return request;
    }

    void SetAllSynchronizedPiles(NKikimrConfig::THiveConfig& config) {
        config.SetBridgeTabletPlacement(NKikimrConfig::THiveConfig::ALL_SYNCHRONIZED_PILES);
    }

    Y_UNIT_TEST(TestBridgeAllSynchronizedPilesPlacement) {
        TBridgeDrainTest test(2, SetAllSynchronizedPiles);
        const ui64 tabletId = test.CreateTabletInPile1();
        test.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(test.IsRunningInPile(tabletId, 1), "tablet was moved away from a synchronized pile");
        UNIT_ASSERT(!IsPileDrainPersisted(test.Runtime, test.HiveTablet, test.Sender, 1));
    }

    Y_UNIT_TEST(TestBridgePrimaryPileOnlyPlacement) {
        TBridgeDrainTest test;
        test.SetDown(0, true);
        const ui64 tabletId = test.CreateTablet(0, false);
        test.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(!test.IsRunningInPile(tabletId, 1), "tablet started outside of the primary pile");
        test.SetDown(0, false);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return test.IsRunningInPile(tabletId, 0); }),
            "tablet did not start in the primary pile");
    }

    Y_UNIT_TEST(TestBridgeAllSynchronizedPilesLeavesNonSynchronizedPile) {
        TBridgeDrainTest test(2, SetAllSynchronizedPiles);
        const ui64 tabletId = test.CreateTabletInPile1();
        test.Bridge.SetPileState(1, NKikimrBridge::TClusterState::SUSPENDED);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return test.IsRunningInPile(tabletId, 0) && !IsPileDrainPersisted(test.Runtime, test.HiveTablet, test.Sender, 1);
        }), "tablet was not moved away from the pile that stopped being synchronized");
    }

    Y_UNIT_TEST(TestBridgeSwitchBackToPrimaryPileOnly) {
        TBridgeDrainTest test(2, SetAllSynchronizedPiles);
        const ui64 tabletId = test.CreateTabletInPile1();
        auto config = test.HiveConfig;
        config.SetBridgeTabletPlacement(NKikimrConfig::THiveConfig::PRIMARY_PILE_ONLY);
        ApplyHiveConfig(test.Runtime, test.HiveTablet, test.Sender, config);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return test.IsRunningInPile(tabletId, 0) && !IsPileDrainPersisted(test.Runtime, test.HiveTablet, test.Sender, 1);
        }), "tablet was not moved to the primary pile after switching back to PRIMARY_PILE_ONLY");
    }

    Y_UNIT_TEST(TestBridgeSwitchBackToPrimaryPileOnlyViaUi) {
        TBridgeDrainTest test(2, SetAllSynchronizedPiles);
        const ui64 tabletId = test.CreateTabletInPile1();
        NActorsProto::TRemoteHttpInfo request;
        request.SetMethod(HTTP_METHOD_POST);
        request.SetPath("/app");
        auto addParam = [&](const TString& key, const TString& value) {
            auto* param = request.AddQueryParams();
            param->SetKey(key);
            param->SetValue(value);
        };
        addParam("page", "Settings");
        addParam("BridgeTabletPlacement", ToString(static_cast<int>(NKikimrConfig::THiveConfig::PRIMARY_PILE_ONLY)));
        test.Runtime.SendToPipe(test.HiveTablet, test.Sender, new NMon::TEvRemoteHttpInfo(std::move(request)), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        test.Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return test.IsRunningInPile(tabletId, 0) && !IsPileDrainPersisted(test.Runtime, test.HiveTablet, test.Sender, 1);
        }), "tablet was not moved to the primary pile after switching back to PRIMARY_PILE_ONLY in the UI");
    }

    Y_UNIT_TEST(TestBridgePromotionWithAllSynchronizedPiles) {
        TBridgeDrainTest test(2, SetAllSynchronizedPiles);
        const ui64 tabletId = test.CreateTablet();
        UNIT_ASSERT(test.IsRunningInPile(tabletId, 0) || test.IsRunningInPile(tabletId, 1));
        const ui32 pile = test.IsRunningInPile(tabletId, 0) ? 0 : 1;
        test.Bridge.Promote(1);
        test.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(test.IsRunningInPile(tabletId, pile), "tablet was moved although both piles are synchronized");
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return !test.DrainPending(); }), "old primary pile drain did not finish");
    }

    Y_UNIT_TEST(TestMoveAfterLateStartingStatus) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetEnableFastTabletMove(true);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 ownerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        const TActorId hiveActor = GetHiveActor(runtime, hiveTablet);
        runtime.EnableScheduleForActor(hiveActor);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveDomainStats());
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveDomainStats>(handle);
            std::unordered_set<ui32> aliveNodes;
            for (const auto& domain : response->Record.GetDomainStats()) {
                aliveNodes.insert(domain.GetNodeIds().begin(), domain.GetNodeIds().end());
            }
            return aliveNodes.size() == runtime.GetNodeCount();
        }), "Locals did not connect to Hive");

        TBlockEvents<TEvLocal::TEvTabletStatus> blockStatus(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTabletID() != hiveTablet && record.GetStatus() == TEvLocal::TEvTabletStatus::StatusOk;
        });
        auto create = MakeHolder<TEvHive::TEvCreateTablet>(ownerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
        create->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, ownerTablet, std::move(create), 0, false);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return blockStatus.size() == 1; }), "initial boot did not report success");
        const TActorId sourceLocal = blockStatus.front()->Sender;
        const ui32 generation = blockStatus.front()->Get()->Record.GetGeneration();
        const ui32 targetNodeId = runtime.GetNodeId(sourceLocal.NodeId() == runtime.GetNodeId(0) ? 1 : 0);
        UNIT_ASSERT_VALUES_EQUAL(ui32(GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender).GetVolatileState()),
            ui32(NKikimrHive::TABLET_VOLATILE_STATE_STARTING));

        TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue> blockBootQueue(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == hiveActor;
        });
        runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo(MakeMoveTabletRequest(tabletId, targetNodeId)),
            0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(handle);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            return !blockBootQueue.empty() &&
                GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender).GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_BOOTING;
        }), "move did not queue the STARTING tablet for restart");

        TBlockEvents<TEvLocal::TEvStopTablet> blockStop(runtime, [&](const auto& ev) {
            return ev->Get()->Record.GetTabletId() == tabletId;
        });
        blockStatus.Stop().Unblock();
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return !blockStop.empty(); }), "late boot success was not rejected");
        UNIT_ASSERT_VALUES_EQUAL(blockStop.front()->GetRecipientRewrite(), sourceLocal);
        UNIT_ASSERT_VALUES_EQUAL(blockStop.front()->Get()->Record.GetGeneration(), generation);
        const auto pendingInfo = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
        UNIT_ASSERT_VALUES_EQUAL(ui32(pendingInfo.GetVolatileState()), ui32(NKikimrHive::TABLET_VOLATILE_STATE_BOOTING));
        UNIT_ASSERT_VALUES_EQUAL(pendingInfo.GetNodeID(), 0);
        UNIT_ASSERT_VALUES_EQUAL(pendingInfo.GetGeneration(), generation);
        blockStop.Stop().Unblock();
        blockBootQueue.Stop().Unblock();
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
            return info.GetNodeID() == targetNodeId && info.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING &&
                info.GetGeneration() == generation + 1;
        }), "the old boot success cancelled the move to the target node");
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_TABLETS_STARTING), 0);
    }

    struct TBootDeliveryTest {
        TTestBasicRuntime Runtime{1, false};
        const ui64 HiveTablet = MakeDefaultHiveID();
        TBlockEvents<TEvLocal::TEvBootTablet> Boots;
        TActorId HiveActor;
        TActorId Sender;
        ui64 TabletId;

        explicit TBootDeliveryTest(bool withFollower = false)
            : Boots(Runtime, [this](const auto& ev) {
                return ev->Get()->Record.GetInfo().GetTabletID() != HiveTablet;
            })
        {
            Setup(Runtime, true);
            Sender = Runtime.AllocateEdgeActor(0);
            CreateTestBootstrapper(Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            HiveActor = GetHiveActor(Runtime, HiveTablet);
            Runtime.EnableScheduleForActor(HiveActor);

            const ui64 ownerTablet = MakeTabletID(false, 1);
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(ownerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
            create->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
            if (withFollower) {
                auto* group = create->Record.AddFollowerGroups();
                group->SetFollowerCount(1);
                group->SetLocalNodeOnly(true);
            }
            TabletId = SendCreateTestTablet(Runtime, HiveTablet, ownerTablet, std::move(create), 0, false);
        }

        void WaitForBoot() {
            Runtime.WaitFor("tablet boot", [&] { return !Boots.empty(); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(Boots.size(), 1);
        }

        TEvLocal::TEvBootTablet::TPtr TakeBoot() {
            WaitForBoot();
            auto boot = std::move(Boots.front());
            Boots.pop_front();
            return boot;
        }

        void SendUndelivered(TEvLocal::TEvBootTablet::TPtr boot) {
            auto failure = IEventHandle::ForwardOnNondelivery(
                std::unique_ptr<IEventHandle>(boot.Release()), TEvents::TEvUndelivered::ReasonActorUnknown);
            UNIT_ASSERT(failure);
            Runtime.Send(failure.release());
        }

        void SendMove(ui32 node) {
            Runtime.Send(HiveActor, Sender, new NMon::TEvRemoteHttpInfo(MakeMoveTabletRequest(TabletId, node)));
        }

        void WaitForMove() {
            UNIT_ASSERT(Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(Sender, TDuration::Seconds(30)));
        }

        void WaitForTransactions() {
            Runtime.Send(HiveActor, Sender, new TEvHive::TEvSetDown(Max<ui32>(), false));
            const auto reply = Runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(Sender, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetStatus(), NKikimrProto::OK);
        }

        auto TabletInfo() {
            return GetHiveTabletInfo(Runtime, HiveTablet, TabletId, Sender);
        }
    };

    Y_UNIT_TEST(TestStaleBootUndeliveredOnSameLocal) {
        TBootDeliveryTest test;
        auto firstBoot = test.TakeBoot();
        const TActorId local = firstBoot->GetRecipientRewrite();
        const ui32 firstGeneration = firstBoot->Get()->Record.GetSuggestedGeneration();

        test.SendMove(local.NodeId());
        test.WaitForMove();
        test.WaitForBoot();
        UNIT_ASSERT_VALUES_EQUAL(test.Boots.front()->GetRecipientRewrite(), local);
        const ui32 secondGeneration = test.Boots.front()->Get()->Record.GetSuggestedGeneration();
        UNIT_ASSERT_VALUES_EQUAL(secondGeneration, firstGeneration + 1);

        test.SendUndelivered(std::move(firstBoot));
        test.WaitForTransactions();
        const auto current = test.TabletInfo();
        UNIT_ASSERT_VALUES_EQUAL(ui32(current.GetVolatileState()), ui32(NKikimrHive::TABLET_VOLATILE_STATE_STARTING));
        UNIT_ASSERT_VALUES_EQUAL(current.GetGeneration(), secondGeneration);

        test.SendUndelivered(test.TakeBoot());
        test.WaitForBoot();
        UNIT_ASSERT_VALUES_EQUAL(test.Boots.front()->GetRecipientRewrite(), local);
        UNIT_ASSERT_VALUES_EQUAL(test.Boots.front()->Get()->Record.GetSuggestedGeneration(), secondGeneration + 1);
        test.Boots.Stop().Unblock();
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return test.TabletInfo().GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING;
        }), "the retry did not complete");
    }

    Y_UNIT_TEST(TestQueuedBootRestartAfterMove) {
        TBootDeliveryTest test;
        auto boot = test.TakeBoot();
        const ui32 node = boot->GetRecipientRewrite().NodeId();
        test.WaitForTransactions();
        TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue> bootQueue(test.Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == test.HiveActor;
        });

        // Hive queues the delivery failure. The monitoring transaction runs directly and queues its move first.
        test.SendUndelivered(std::move(boot));
        test.SendMove(node);
        test.WaitForMove();
        test.WaitForTransactions();

        UNIT_ASSERT_VALUES_EQUAL(ui32(test.TabletInfo().GetVolatileState()), ui32(NKikimrHive::TABLET_VOLATILE_STATE_BOOTING));
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(test.Runtime, test.HiveTablet, NHive::COUNTER_BOOTQUEUE_SIZE), 1);
    }

    Y_UNIT_TEST(TestFollowerBootUndelivered) {
        TBootDeliveryTest test(/* withFollower */ true);
        test.WaitForBoot();
        const auto& leaderBoot = test.Boots.front()->Get()->Record;
        UNIT_ASSERT_EQUAL(leaderBoot.GetBootMode(), NKikimrLocal::BOOT_MODE_LEADER);
        const ui32 leaderGeneration = leaderBoot.GetSuggestedGeneration();
        test.Boots.Unblock(1);

        auto boot = test.TakeBoot();
        UNIT_ASSERT_EQUAL(boot->Get()->Record.GetBootMode(), NKikimrLocal::BOOT_MODE_FOLLOWER);
        const ui32 followerId = boot->Get()->Record.GetFollowerId();
        UNIT_ASSERT(followerId != 0);

        test.SendUndelivered(std::move(boot));
        test.WaitForBoot();
        const auto& retry = test.Boots.front()->Get()->Record;
        UNIT_ASSERT_EQUAL(retry.GetBootMode(), NKikimrLocal::BOOT_MODE_FOLLOWER);
        UNIT_ASSERT_VALUES_EQUAL(retry.GetFollowerId(), followerId);
        test.Boots.Stop().Unblock();

        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            test.Runtime.SendToPipe(test.HiveTablet, test.Sender, new TEvHive::TEvRequestHiveInfo(test.TabletId, true));
            TAutoPtr<IEventHandle> handle;
            const auto& info = test.Runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle)->Record;
            UNIT_ASSERT_VALUES_EQUAL(info.TabletsSize(), 2);
            const auto& leader = info.GetTablets(0);
            UNIT_ASSERT_VALUES_EQUAL(leader.GetGeneration(), leaderGeneration);
            UNIT_ASSERT_EQUAL(leader.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_RUNNING);
            const auto& follower = info.GetTablets(1);
            UNIT_ASSERT_VALUES_EQUAL(follower.GetFollowerID(), followerId);
            return follower.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING;
        }), "the follower retry did not complete");
    }

    Y_UNIT_TEST(TestBridgeDrainAfterLateStartingStatus) {
        TBridgeDrainTest test;
        auto& runtime = test.Runtime;
        TBlockEvents<TEvLocal::TEvTabletStatus> blockStatus(runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTabletID() != test.HiveTablet && record.GetStatus() == TEvLocal::TEvTabletStatus::StatusOk;
        });
        const ui64 tabletId = test.CreateTablet(0, false);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return blockStatus.size() == 1; }), "initial boot did not report success");
        UNIT_ASSERT_VALUES_EQUAL(blockStatus.front()->Sender.NodeId(), runtime.GetNodeId(0));
        UNIT_ASSERT_VALUES_EQUAL(ui32(test.TabletInfo(tabletId).GetVolatileState()), ui32(NKikimrHive::TABLET_VOLATILE_STATE_STARTING));

        TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue> blockBootQueue(runtime);
        test.Bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            return !blockBootQueue.empty() && GetCumulativeCounter(runtime, test.HiveTablet, NHive::COUNTER_DRAIN_EXECUTED) != 0;
        }), "drain did not queue the STARTING tablet for restart");

        // The old Local's real success arrives after the move was queued, before its new boot can run.
        blockStatus.Stop().Unblock();
        runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(test.DrainPending(), "the old boot completed the pile drain on its source pile");
        blockBootQueue.Stop().Unblock();
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return test.IsRunningInPile(tabletId, 1) && !test.DrainPending(); }),
            "the tablet stayed on the demoted pile after its old boot completed");
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, test.HiveTablet, NHive::COUNTER_TABLETS_STARTING), 0);
    }

    Y_UNIT_TEST(TestBridgePileDrainResumesWhenNodeBecomesUp) {
        TBridgeDrainTest test;
        const ui64 tabletId = test.CreateTablet();
        TBlockEvents<TEvLocal::TEvStatus> blockNodeStatus(test.Runtime);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        test.SetDown(1, true);
        test.Bridge.Promote(1);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT(test.IsRunningInPile(tabletId, 0));
        UNIT_ASSERT(test.DrainPending());

        // node statuses stay blocked: bringing the target Up is enough for the drain to resume
        test.SetDown(1, false);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return test.IsRunningInPile(tabletId, 1) && !test.DrainPending(); }),
            "pile drain did not resume after its target became Up");
    }

    Y_UNIT_TEST(TestBridgePileDrainMovesTabletAboveOverloadThreshold) {
        TBridgeDrainTest test(2, [](NKikimrConfig::THiveConfig& config) {
            config.SetMaxNodeUsageToKick(0.5);
            config.SetMetricsWindowSize(1);
        });
        const ui64 tabletId = test.CreateTablet();
        TBlockEvents<TEvLocal::TEvStatus> blockNodeStatus(test.Runtime);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));

        SendTabletCpuMetrics(test.Runtime, test.HiveTablet, tabletId, 750'000, test.Sender, 0);
        const TActorId targetSender = test.Runtime.AllocateEdgeActor(1);
        auto metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
        metrics->Record.MutableResourceMaximum()->SetCPU(1'000'000);
        test.Runtime.SendToPipe(test.HiveTablet, targetSender, metrics.Release(), 1);
        TAutoPtr<IEventHandle> handle;
        test.Runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);

        test.Bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return test.IsRunningInPile(tabletId, 1) && !test.DrainPending(); }),
            "pile drain did not move the tablet when its projected CPU usage exceeded the move threshold");
    }

    Y_UNIT_TEST(TestBridgePileDrainResumesOnPileUpdateAfterResourcesBecomeAvailable) {
        TBridgeDrainTest test;
        const ui64 tabletId = test.CreateTablet();
        TBlockEvents<TEvLocal::TEvStatus> blockNodeStatus(test.Runtime);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        const TActorId targetSender = test.Runtime.AllocateEdgeActor(1);
        auto setTargetMemoryLimit = [&](ui64 memory) {
            auto metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            metrics->Record.MutableResourceMaximum()->SetMemory(memory);
            test.Runtime.SendToPipe(test.HiveTablet, targetSender, metrics.Release(), 1);
            TAutoPtr<IEventHandle> handle;
            test.Runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
        };
        auto metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
        auto* tabletMetrics = metrics->Record.AddTabletMetrics();
        tabletMetrics->SetTabletID(tabletId);
        tabletMetrics->MutableResourceUsage()->SetMemory(1'000'000'000);
        test.Runtime.SendToPipe(test.HiveTablet, test.Sender, metrics.Release());
        TAutoPtr<IEventHandle> handle;
        test.Runtime.GrabEdgeEventRethrow<TEvLocal::TEvTabletMetricsAck>(handle);
        setTargetMemoryLimit(1);

        test.Bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return GetCumulativeCounter(test.Runtime, test.HiveTablet, NHive::COUNTER_DRAIN_FAILED) != 0;
        }), "pile drain did not encounter the target's memory limit");
        UNIT_ASSERT(test.IsRunningInPile(tabletId, 0));
        UNIT_ASSERT(test.DrainPending());

        setTargetMemoryLimit(1'000'000'000'000);
        test.Runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_C(test.IsRunningInPile(tabletId, 0), "pile drain resumed without a new node status or pile update");
        UNIT_ASSERT(test.DrainPending());

        test.Bridge.SetPileState(1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return test.IsRunningInPile(tabletId, 1) && !test.DrainPending(); }),
            "pile drain did not resume on a pile update after memory became available");
    }

    Y_UNIT_TEST(TestBridgePileDrainResumesOnPileUpdateAfterTimeout) {
        TBridgeDrainTest test;
        const std::array<ui64, 2> tablets = {test.CreateTablet(0), test.CreateTablet(1)};
        TBlockEvents<TEvLocal::TEvStatus> blockNodeStatus(test.Runtime);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockComplete(test.Runtime);
        test.Bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return blockComplete.size() == 1; }), "pile drain did not move its first tablet");
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        const TActorId drainActor = blockComplete.front()->GetRecipientRewrite();
        test.Runtime.Send(new IEventHandle(drainActor, test.Sender, new TEvents::TEvWakeup()));
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(test.DrainPending(), "timed out drain forgot the tablets still on its source pile");
        UNIT_ASSERT(test.IsRunningInPile(tablets[0], 0) || test.IsRunningInPile(tablets[1], 0));

        blockComplete.Stop().Unblock();
        test.Runtime.SimulateSleep(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(GetCumulativeCounter(test.Runtime, test.HiveTablet, NHive::COUNTER_DRAIN_EXECUTED), 1);
        UNIT_ASSERT(test.IsRunningInPile(tablets[0], 0) || test.IsRunningInPile(tablets[1], 0));
        UNIT_ASSERT(test.DrainPending());

        test.Bridge.SetPileState(1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return test.IsRunningInPile(tablets[0], 1) && test.IsRunningInPile(tablets[1], 1) && !test.DrainPending();
        }), "pile drain did not resume on a pile update after its timeout");
    }

    Y_UNIT_TEST(TestBridgePileDrainSkipsFillNode) {
        TBridgeDrainTest test(4);
        test.SetDown(0, true);
        const std::array<ui64, 2> tablets = {test.CreateTablet(0), test.CreateTablet(1)};
        test.SetDown(0, false);
        TActorId fillActor;
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockFillComplete(test.Runtime, [&](const auto& ev) {
            if (!fillActor) {
                fillActor = ev->GetRecipientRewrite();
            }
            return ev->GetRecipientRewrite() == fillActor;
        });
        test.Runtime.SendToPipe(test.HiveTablet, test.Sender, new TEvHive::TEvFillNode(test.Runtime.GetNodeId(0)));
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] { return blockFillComplete.size() == 1; }), "fill did not move a tablet to node 0");
        const ui64 filledTablet = blockFillComplete.front()->Get()->TabletId.first;
        UNIT_ASSERT_VALUES_EQUAL(test.TabletInfo(filledTablet).GetNodeID(), test.Runtime.GetNodeId(0));

        test.Bridge.Promote(1);
        test.Runtime.SimulateSleep(TDuration::MilliSeconds(100));
        UNIT_ASSERT_C(test.DrainPending(), "pile drain forgot the node reserved by a fill");
        UNIT_ASSERT_VALUES_EQUAL(test.TabletInfo(filledTablet).GetNodeID(), test.Runtime.GetNodeId(0));
        blockFillComplete.Stop().Unblock();
        TAutoPtr<IEventHandle> handle;
        const auto* response = test.Runtime.GrabEdgeEventRethrow<TEvHive::TEvFillNodeResult>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        test.Bridge.SetPileState(1, NKikimrBridge::TClusterState::SYNCHRONIZED);
        UNIT_ASSERT_C(WaitUntil(test.Runtime, [&] {
            return test.IsRunningInPile(tablets[0], 1) && test.IsRunningInPile(tablets[1], 1) && !test.DrainPending();
        }), "pile drain did not resume on a pile update after its fill finished");
    }

    enum class EBridgeDrainScenario {
        None,
        BeforePromotion,
        BeforeDisconnect,
        DisconnectBeforeResync,
        DisconnectWithDeadNodes,
        DisconnectWithoutTransport,
        PersistedDisconnectWithoutTransport,
        PromotionBeforeNodesAlive,
        PromotionNoUsableNode,
        DuringDrain,
        StaleDrain,
        ResyncOnDisconnectedPile,
    };

    void TestBridgeDemotion(EBridgeDrainScenario scenario) {
        static constexpr ui32 NUM_NODES = 4;
        static constexpr ui32 NUM_TABLETS = 4;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetDrainInflight(2);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const int nodeBase = runtime.GetNodeId(0);
        const ui32 numNodes = runtime.GetNodeCount();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId hiveActor = GetHiveActor(runtime, hiveTablet);
        bridge.Subscribe(hiveActor);
        runtime.EnableScheduleForActor(hiveActor);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;

        std::vector<ui64> tablets;
        for (ui32 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.push_back(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        auto hiveSettled = [&](ui32 expectedAliveNodes, bool resynced) -> bool {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveDomainStats());
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveDomainStats* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveDomainStats>(handle);
            std::unordered_set<ui32> aliveNodes;
            for (const auto& domain : response->Record.GetDomainStats()) {
                aliveNodes.insert(domain.GetNodeIds().begin(), domain.GetNodeIds().end());
                for (const auto& state : domain.GetStateStats()) {
                    if (resynced && state.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN && state.GetCount() > 0) {
                        return false;
                    }
                }
            }
            return aliveNodes.size() == expectedAliveNodes;
        };

        using TDistribution = std::vector<std::vector<ui64>>;
        auto getDistribution = [hiveTablet, nodeBase, senderA, numNodes, &runtime]() -> TDistribution {
            TDistribution nodeTablets(numNodes);
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetNodeID() == 0) {
                        continue;
                    }
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < numNodes),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        auto tabletsInPile = [](const TDistribution& distribution, ui32 pile) -> size_t {
            size_t sum = 0;
            for (ui32 i = pile; i < distribution.size(); i += 2) {
                sum += distribution[i].size();
            }
            return sum;
        };

        auto waitUntil = [&](auto&& condition) {
            return WaitUntil(runtime, condition);
        };

        auto restartHive = [&](ui32 aliveNodes, bool resynced = true) {
            RebootTablet(runtime, hiveTablet, senderA);
            UNIT_ASSERT_C(waitUntil([&] { return hiveSettled(aliveNodes, resynced); }), "Locals did not reconnect to the restarted Hive");
            bridge.Unsubscribe(hiveActor);
            hiveActor = GetHiveActor(runtime, hiveTablet);
            bridge.Subscribe(hiveActor);
            runtime.EnableScheduleForActor(hiveActor);
        };

        auto allInPile1 = [&] {
            auto distribution = getDistribution();
            return tabletsInPile(distribution, 0) == 0 && tabletsInPile(distribution, 1) == NUM_TABLETS;
        };

        auto setDown = [&](ui32 nodeIdx, bool down) {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvSetDown(nodeBase + nodeIdx, down));
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
        };

        UNIT_ASSERT_VALUES_EQUAL(tabletsInPile(getDistribution(), 0), NUM_TABLETS);

        if (scenario == EBridgeDrainScenario::DisconnectWithoutTransport ||
            scenario == EBridgeDrainScenario::PersistedDisconnectWithoutTransport) {
            auto oldPileNode = [&](ui32 nodeId) {
                return nodeId >= ui32(nodeBase) && nodeId < nodeBase + numNodes && (nodeId - nodeBase) % 2 == 0;
            };
            auto fromOldPile = [&](const auto& ev) { return oldPileNode(ev->Sender.NodeId()); };

            // Keep real reports of the old placement for a late resync after recovery.
            std::vector<std::pair<TActorId, NKikimrLocal::TEvSyncTablets>> oldReports;
            auto capture = runtime.AddObserver<TEvLocal::TEvSyncTablets>([&](auto& ev) {
                if (fromOldPile(ev) && ev->Get()->Record.OnlineTabletsSize() > 0) {
                    oldReports.emplace_back(ev->Sender, ev->Get()->Record);
                }
            });
            restartHive(numNodes);
            capture.Remove();
            std::unordered_set<ui64> reportedTablets;
            for (const auto& [_, report] : oldReports) {
                for (const auto& tablet : report.GetOnlineTablets()) {
                    if (std::find(tablets.begin(), tablets.end(), tablet.GetTabletId()) != tablets.end()) {
                        reportedTablets.insert(tablet.GetTabletId());
                    }
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(reportedTablets.size(), NUM_TABLETS);

            // Suppress old-pile traffic through the end of this scenario;
            // queued events are deliberately discarded. Only the captured
            // oldReports are replayed explicitly as late resyncs below.
            TBlockEvents<TEvLocal::TEvPing> oldPings(runtime, [&](const auto& ev) {
                return oldPileNode(ev->GetRecipientRewrite().NodeId());
            });
            TBlockEvents<TEvLocal::TEvRegisterNode> oldRegistrations(runtime, fromOldPile);
            TBlockEvents<TEvLocal::TEvSyncTablets> oldSync(runtime, fromOldPile);
            TBlockEvents<TEvLocal::TEvStatus> oldStatus(runtime, fromOldPile);
            TBlockEvents<TEvLocal::TEvTabletStatus> oldTabletStatus(runtime, fromOldPile);
            TBlockEvents<TEvInterconnect::TEvNodeDisconnected> oldDisconnects(runtime, [&](const auto& ev) {
                return oldPileNode(ev->Get()->NodeId);
            });
            TBlockEvents<TEvents::TEvUndelivered> oldUndelivered(runtime, [&](const auto& ev) {
                return ev->Get()->SourceType == TEvLocal::EvPing && oldPileNode(ev->Sender.NodeId());
            });

            std::unique_ptr<TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue>> oldBootQueue;
            if (scenario == EBridgeDrainScenario::PersistedDisconnectWithoutTransport) {
                const TActorId previousHive = hiveActor;
                oldBootQueue = std::make_unique<TBlockEvents<NHive::TEvPrivate::TEvProcessBootQueue>>(
                    runtime, [previousHive](const auto& ev) { return ev->GetRecipientRewrite() == previousHive; });
                bridge.Disconnect(0);
                UNIT_ASSERT_C(waitUntil([&] {
                    if (oldBootQueue->empty()) {
                        return false;
                    }
                    for (ui64 tablet : tablets) {
                        const auto info = GetHiveTabletInfo(runtime, hiveTablet, tablet, senderA);
                        if (info.GetNodeID() != 0 || info.GetVolatileState() != NKikimrHive::TABLET_VOLATILE_STATE_BOOTING) {
                            return false;
                        }
                    }
                    return true;
                }), "disconnected pile did not queue its tablets for a new placement");
                // Replies from these later committing transactions establish a durable
                // boundary after the pile-state update, while the boot queue is held.
                setDown(1, true);
                setDown(1, false);
                bridge.Unsubscribe(hiveActor);
            } else {
                bridge.Unsubscribe(hiveActor);
                bridge.Disconnect(0);
            }

            RebootTablet(runtime, hiveTablet, senderA);
            if (oldBootQueue) {
                oldBootQueue->Stop(); // its saved messages target the former Hive
            }
            hiveActor = GetHiveActor(runtime, hiveTablet);
            bridge.Subscribe(hiveActor);
            runtime.EnableScheduleForActor(hiveActor);

            auto runningInSurvivingPile = [&] {
                for (ui64 tablet : tablets) {
                    const auto info = GetHiveTabletInfo(runtime, hiveTablet, tablet, senderA);
                    if (info.GetVolatileState() != NKikimrHive::TABLET_VOLATILE_STATE_RUNNING ||
                        info.GetNodeID() < ui32(nodeBase) || (info.GetNodeID() - nodeBase) % 2 != 1) {
                        return false;
                    }
                }
                return true;
            };
            UNIT_ASSERT_C(waitUntil(runningInSurvivingPile),
                "tablets waited for transport or resync from the disconnected pile after Hive restart");
            UNIT_ASSERT_C(oldPings.empty(), "Hive tried to ping a node in the disconnected pile");

            std::vector<ui32> generations;
            for (ui64 tablet : tablets) {
                generations.push_back(GetHiveTabletInfo(runtime, hiveTablet, tablet, senderA).GetGeneration());
            }

            // Reload the cleaned placement while all old-pile reports remain
            // blocked. Surviving instances should resync without being restarted.
            bridge.Unsubscribe(hiveActor);
            RebootTablet(runtime, hiveTablet, senderA);
            hiveActor = GetHiveActor(runtime, hiveTablet);
            bridge.Subscribe(hiveActor);
            runtime.EnableScheduleForActor(hiveActor);
            UNIT_ASSERT_C(waitUntil(runningInSurvivingPile),
                "surviving placement did not recover after a second Hive restart");
            UNIT_ASSERT_C(oldPings.empty(), "Hive pinged the disconnected pile after reloading the cleaned placement");
            for (size_t i = 0; i < tablets.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tablets[i], senderA).GetGeneration(), generations[i]);
            }

            // These Locals are still alive. A late report must reject their old
            // instances, without reviving the old placement or restarting new ones.
            TBlockEvents<TEvLocal::TEvStopTablet> rejected(runtime, [&](const auto& ev) {
                return oldPileNode(ev->GetRecipientRewrite().NodeId());
            });
            oldSync.Stop();
            for (const auto& [local, record] : oldReports) {
                auto sync = MakeHolder<TEvLocal::TEvSyncTablets>();
                sync->Record.CopyFrom(record);
                runtime.Send(new IEventHandle(hiveActor, local, sync.Release()));
            }
            UNIT_ASSERT_C(waitUntil([&] {
                std::unordered_set<ui64> stoppedTablets;
                for (const auto& stop : rejected) {
                    const ui64 tablet = stop->Get()->Record.GetTabletId();
                    if (reportedTablets.contains(tablet)) {
                        stoppedTablets.insert(tablet);
                    }
                }
                return stoppedTablets.size() == NUM_TABLETS;
            }), "late resync did not stop all old instances in the disconnected pile");
            UNIT_ASSERT(runningInSurvivingPile());
            for (size_t i = 0; i < tablets.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tablets[i], senderA).GetGeneration(), generations[i]);
            }
            return;
        }

        if (scenario == EBridgeDrainScenario::DisconnectWithDeadNodes) {
            // pile 0 dies unseen by the old Hive: the new one loads its tablets as Unknown, and no Local resyncs them
            bridge.Unsubscribe(hiveActor);
            bridge.Disconnect(0);
            TBlockEvents<TEvLocal::TEvStatus> blockStatusDead(runtime, [](auto&& ev) {
                return ev->Get()->Record.GetStatus() == TEvLocal::TEvStatus::StatusDead;
            });
            for (ui32 nodeIndex = 0; nodeIndex < numNodes; nodeIndex += 2) {
                SendKillLocal(runtime, nodeIndex);
            }
            UNIT_ASSERT_C(waitUntil([&] { return blockStatusDead.size() >= numNodes / 2; }), "pile 0 Locals did not die");
            UNIT_ASSERT_VALUES_EQUAL_C(tabletsInPile(getDistribution(), 0), NUM_TABLETS, "the old Hive saw the nodes die");
            RebootTablet(runtime, hiveTablet, senderA);
            UNIT_ASSERT_C(waitUntil(allInPile1), "tablets of dead nodes stayed in the disconnected pile after Hive restart");
            return;
        }

        if (scenario == EBridgeDrainScenario::DisconnectBeforeResync) {
            bridge.Unsubscribe(hiveActor); // the old Hive must not see the disconnect
            bridge.Disconnect(0);
            restartHive(numNodes);
            UNIT_ASSERT_C(waitUntil(allInPile1), "tablets stayed in the disconnected pile after Hive restart");
            return;
        }

        if (scenario == EBridgeDrainScenario::BeforeDisconnect) {
            restartHive(numNodes);
            bridge.Disconnect(0);
            UNIT_ASSERT_C(waitUntil(allInPile1), "tablets stayed in the disconnected pile after Hive restart");
            return;
        }

        if (scenario == EBridgeDrainScenario::PromotionBeforeNodesAlive ||
            scenario == EBridgeDrainScenario::PromotionNoUsableNode ||
            scenario == EBridgeDrainScenario::ResyncOnDisconnectedPile) {
            const bool noUsableNode = scenario == EBridgeDrainScenario::PromotionNoUsableNode;
            TBlockEvents<TEvLocal::TEvStatus> blockStatus(runtime, [&](auto&& ev) {
                const ui32 nodeIdx = ev->Sender.NodeId() - nodeBase;
                return noUsableNode ? nodeIdx == 3 : nodeIdx % 2 == 1;
            });
            auto fromPile0 = [&](const auto& ev) { return (ev->Sender.NodeId() - nodeBase) % 2 == 0; };
            std::unique_ptr<TBlockEvents<TEvLocal::TEvSyncTablets>> blockSync;
            std::unique_ptr<TBlockEvents<TEvLocal::TEvStatus>> blockSourceStatus;
            auto holdSourceReports = [&] {
                blockSync = std::make_unique<TBlockEvents<TEvLocal::TEvSyncTablets>>(runtime, fromPile0);
                blockSourceStatus = std::make_unique<TBlockEvents<TEvLocal::TEvStatus>>(runtime, fromPile0);
            };
            if (scenario == EBridgeDrainScenario::ResyncOnDisconnectedPile) {
                holdSourceReports();
            }
            const ui32 aliveNodes = blockSync ? 0 : (noUsableNode ? numNodes - 1 : numNodes / 2);
            restartHive(aliveNodes, !blockSync);
            if (scenario == EBridgeDrainScenario::ResyncOnDisconnectedPile) {
                bridge.Disconnect(0);
            } else {
                if (noUsableNode) {
                    setDown(1, true);
                }
                bridge.Promote(1);
                runtime.SimulateSleep(TDuration::MilliSeconds(100));
                UNIT_ASSERT_VALUES_EQUAL(tabletsInPile(getDistribution(), 0), NUM_TABLETS);
                UNIT_ASSERT_C(IsPileDrainPersisted(runtime, hiveTablet, senderA, 0),
                    "pile drain flag cleared while no pile 1 node could take tablets");
                if (scenario == EBridgeDrainScenario::PromotionBeforeNodesAlive) {
                    holdSourceReports();
                    restartHive(0, false);
                    UNIT_ASSERT_C(IsPileDrainPersisted(runtime, hiveTablet, senderA, 0), "pile drain flag lost on Hive restart");
                }
            }
            if (blockSync) {
                UNIT_ASSERT_C(waitUntil([&] {
                    return blockSync->size() >= numNodes / 2 && blockSourceStatus->size() >= numNodes / 2;
                }), "source Locals did not resync");
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvStopTablet(tablets.front()));
                TAutoPtr<IEventHandle> handle;
                const auto* stopped = runtime.GrabEdgeEventRethrow<TEvHive::TEvStopTabletResult>(handle);
                UNIT_ASSERT_VALUES_EQUAL(stopped->Record.GetStatus(), NKikimrProto::OK);
                auto create = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, tabletType, BINDED_CHANNELS);
                const ui64 restartedTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(create), 0, false);
                UNIT_ASSERT_VALUES_EQUAL(restartedTablet, tablets.front());
                UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tablets.front(), senderA).GetNodeID(), 0);

                // Preserve Sync -> Status order from each Local while replaying a report for the old placement.
                blockSync->Stop().Unblock();
                // A disconnected pile loses all its tablets. A pile that is only not allowed anymore keeps the
                // instances Hive knows about, for its drain to move them gradually; the stale one is not revived.
                const size_t keptInPile0 = scenario == EBridgeDrainScenario::ResyncOnDisconnectedPile ? 0 : NUM_TABLETS - 1;
                UNIT_ASSERT_C(waitUntil([&] {
                    auto distribution = getDistribution();
                    return tabletsInPile(distribution, 0) == keptInPile0 && tabletsInPile(distribution, 1) == 0;
                }), "resync revived tablets in a pile that no longer allows their leaders");
                runtime.SimulateSleep(TDuration::MilliSeconds(100));
                UNIT_ASSERT_VALUES_EQUAL(tabletsInPile(getDistribution(), 0), keptInPile0);
                UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tablets.front(), senderA).GetNodeID(), 0);
                blockSourceStatus->Stop().Unblock();
            }
            blockStatus.Stop().Unblock();
            UNIT_ASSERT_C(waitUntil([&] { return allInPile1() && !IsPileDrainPersisted(runtime, hiveTablet, senderA, 0); }),
                "tablets stayed in pile 0 after pile 1 nodes connected");
            return;
        }

        if (scenario == EBridgeDrainScenario::BeforePromotion) {
            restartHive(numNodes);
        }

        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockComplete(runtime);

        bridge.Promote(1);

        UNIT_ASSERT_C(waitUntil([&] { return blockComplete.size() == 2; }), "pile drain did not start after promotion");

        if (scenario == EBridgeDrainScenario::DuringDrain) {
            blockComplete.Stop();
            // pile 0 Locals resync after the resumed drain started, so their tablets are Unknown to it
            auto fromPile0 = [&](auto&& ev) { return (ev->Sender.NodeId() - nodeBase) % 2 == 0; };
            TBlockEvents<TEvLocal::TEvSyncTablets> blockSync(runtime, fromPile0);
            TBlockEvents<TEvLocal::TEvStatus> blockStatus(runtime, fromPile0);
            restartHive(numNodes / 2, false);
            runtime.SimulateSleep(TDuration::MilliSeconds(100)); // the resumed drain ends
            UNIT_ASSERT_C(IsPileDrainPersisted(runtime, hiveTablet, senderA, 0), "pile drain flag cleared before pile 0 tablets resynced");
            blockSync.Stop().Unblock();
            blockStatus.Stop().Unblock();
            UNIT_ASSERT_C(waitUntil([&] { return allInPile1() && !IsPileDrainPersisted(runtime, hiveTablet, senderA, 0); }),
                "pile drain did not resume after Hive restart");
            return;
        }

        if (scenario == EBridgeDrainScenario::StaleDrain) {
            blockComplete.Stop();
            bridge.Unsubscribe(hiveActor); // the old Hive must not finish the drain
            bridge.Disconnect(1); // pile 0 is primary again
            restartHive(numNodes);
            UNIT_ASSERT_C(!IsPileDrainPersisted(runtime, hiveTablet, senderA, 0), "stale pile drain flag survived Hive restart");
            return;
        }

        UNIT_ASSERT_VALUES_EQUAL(tabletsInPile(getDistribution(), 0), NUM_TABLETS - 2);

        blockComplete.Stop().Unblock();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));

        UNIT_ASSERT_VALUES_EQUAL(tabletsInPile(getDistribution(), 0), 0);
    }

    Y_UNIT_TEST(TestBridgeDemotion) {
        TestBridgeDemotion(EBridgeDrainScenario::None);
    }

    Y_UNIT_TEST(TestBridgeDemotionAfterHiveRestart) {
        TestBridgeDemotion(EBridgeDrainScenario::BeforePromotion);
    }

    Y_UNIT_TEST(TestBridgeDisconnectAfterHiveRestart) {
        TestBridgeDemotion(EBridgeDrainScenario::BeforeDisconnect);
    }

    Y_UNIT_TEST(TestBridgeDisconnectBeforeResyncWithoutTransport) {
        TestBridgeDemotion(EBridgeDrainScenario::DisconnectWithoutTransport);
    }

    Y_UNIT_TEST(TestBridgePersistedDisconnectBeforeResyncWithoutTransport) {
        TestBridgeDemotion(EBridgeDrainScenario::PersistedDisconnectWithoutTransport);
    }

    Y_UNIT_TEST(TestBridgeDisconnectBeforeResync) {
        TestBridgeDemotion(EBridgeDrainScenario::DisconnectBeforeResync);
    }

    Y_UNIT_TEST(TestBridgePromotionBeforeNodesAlive) {
        TestBridgeDemotion(EBridgeDrainScenario::PromotionBeforeNodesAlive);
    }

    Y_UNIT_TEST(TestBridgePromotionNoUsableNode) {
        TestBridgeDemotion(EBridgeDrainScenario::PromotionNoUsableNode);
    }

    Y_UNIT_TEST(TestBridgeDrainAfterHiveRestartMidDrain) {
        TestBridgeDemotion(EBridgeDrainScenario::DuringDrain);
    }

    Y_UNIT_TEST(TestBridgeStaleDrainAfterHiveRestart) {
        TestBridgeDemotion(EBridgeDrainScenario::StaleDrain);
    }

    Y_UNIT_TEST(TestBridgeResyncOnDisconnectedPile) {
        TestBridgeDemotion(EBridgeDrainScenario::ResyncOnDisconnectedPile);
    }

    void TestBridgePileDrainRetriesSkippedNodeTablet(bool nodeDrainFinishesFirst) {
        TTestBasicRuntime runtime(4, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetDrainInflight(2);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        const ui32 nodeBase = runtime.GetNodeId(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        runtime.EnableScheduleForActor(GetHiveActor(runtime, hiveTablet));

        auto waitUntil = [&](auto&& condition) {
            return WaitUntil(runtime, condition);
        };
        auto setDown = [&](ui32 nodeIdx, bool down) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvSetDown(nodeBase + nodeIdx, down));
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvSetDownReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        };
        auto drainInfo = [&] {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestDrainInfo(nodeBase));
            TAutoPtr<IEventHandle> handle;
            return runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseDrainInfo>(handle)->Record;
        };

        UNIT_ASSERT_C(waitUntil([&] {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveDomainStats());
            TAutoPtr<IEventHandle> handle;
            const auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveDomainStats>(handle);
            std::unordered_set<ui32> aliveNodes;
            for (const auto& domain : response->Record.GetDomainStats()) {
                aliveNodes.insert(domain.GetNodeIds().begin(), domain.GetNodeIds().end());
            }
            return aliveNodes.size() == runtime.GetNodeCount();
        }), "Locals did not connect to Hive");

        // Both tablets must start on node 0 before node 2 becomes a possible drain target.
        setDown(2, true);
        auto createA = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS);
        createA->Record.AddAllowedNodeIDs(runtime.GetNodeId(0));
        createA->Record.AddAllowedNodeIDs(runtime.GetNodeId(1));
        createA->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
        const ui64 tabletA = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createA), 0, true);
        MakeSureTabletIsUp(runtime, tabletA, 0);
        auto createB = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 100501, TTabletTypes::Dummy, BINDED_CHANNELS);
        createB->Record.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
        const ui64 tabletB = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createB), 0, true);
        MakeSureTabletIsUp(runtime, tabletB, 0);
        UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tabletA, sender).GetNodeID(), nodeBase);
        UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tabletB, sender).GetNodeID(), nodeBase);
        setDown(2, false);

        // A has no allowed target in pile 0. Let B run on node 2, but keep the node drain active.
        TActorId nodeDrainActor;
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockNodeComplete(runtime, [&](auto&& ev) {
            if (ev->Get()->TabletId.first != tabletB) {
                return false;
            }
            if (!nodeDrainActor) {
                nodeDrainActor = ev->GetRecipientRewrite();
            }
            return ev->GetRecipientRewrite() == nodeDrainActor;
        });
        auto drain = MakeHolder<TEvHive::TEvDrainNode>(nodeBase);
        drain->Record.SetDrainInFlight(2); // scan past the skipped A even while B is in flight
        runtime.SendToPipe(hiveTablet, sender, drain.Release());
        UNIT_ASSERT_C(waitUntil([&] { return blockNodeComplete.size() == 1; }), "node drain did not move B");
        const auto infoB = GetHiveTabletInfo(runtime, hiveTablet, tabletB, sender);
        UNIT_ASSERT_VALUES_EQUAL(infoB.GetNodeID(), runtime.GetNodeId(2));
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(infoB.GetVolatileState()), static_cast<ui32>(NKikimrHive::TABLET_VOLATILE_STATE_RUNNING));
        UNIT_ASSERT_C(GetCumulativeCounter(runtime, hiveTablet, NHive::COUNTER_DRAIN_FAILED) > 0, "node drain did not skip A");
        UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tabletA, sender).GetNodeID(), nodeBase);

        // The pile drain moves B again, while A remains owned by the node drain.
        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockPileComplete(runtime, [&](auto&& ev) {
            return ev->Get()->TabletId.first == tabletB && ev->GetRecipientRewrite() != nodeDrainActor;
        });
        bridge.Promote(1);
        UNIT_ASSERT_C(waitUntil([&] { return blockPileComplete.size() == 1; }), "pile drain did not move B");
        UNIT_ASSERT_C(drainInfo().GetDrainInProgress().HasProgress(), "node drain finished before its held completion");
        UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tabletA, sender).GetNodeID(), nodeBase);
        UNIT_ASSERT_C(IsPileDrainPersisted(runtime, hiveTablet, sender, 0), "pile drain lost its pending flag");

        if (nodeDrainFinishesFirst) {
            // Resume is requested while the first pile drain actor is still waiting for B.
            blockNodeComplete.Stop().Unblock();
            UNIT_ASSERT_C(waitUntil([&] { return drainInfo().HasNotRunning(); }), "node drain did not finish");
            blockPileComplete.Stop().Unblock();
        } else {
            blockPileComplete.Stop().Unblock();
            runtime.SimulateSleep(TDuration::MilliSeconds(100));
            UNIT_ASSERT_C(IsPileDrainPersisted(runtime, hiveTablet, sender, 0),
                "pile drain flag cleared while A was still owned by a node drain");
            UNIT_ASSERT_VALUES_EQUAL(GetHiveTabletInfo(runtime, hiveTablet, tabletA, sender).GetNodeID(), nodeBase);
            blockNodeComplete.Stop().Unblock();
            UNIT_ASSERT_C(waitUntil([&] { return drainInfo().HasNotRunning(); }), "node drain did not finish");
        }
        UNIT_ASSERT_C(waitUntil([&] {
            return GetHiveTabletInfo(runtime, hiveTablet, tabletA, sender).GetNodeID() == runtime.GetNodeId(1)
                && !IsPileDrainPersisted(runtime, hiveTablet, sender, 0);
        }), "pile drain did not resume for A after the node drain finished");
        UNIT_ASSERT_VALUES_EQUAL_C(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_NODES_DOWN), 1,
            "pile drain cleared the node drain's Down state");
    }

    Y_UNIT_TEST(TestBridgePileDrainRetriesSkippedNodeTablet) {
        TestBridgePileDrainRetriesSkippedNodeTablet(false);
    }

    Y_UNIT_TEST(TestBridgePileDrainRetriesSkippedNodeTabletWhileActive) {
        TestBridgePileDrainRetriesSkippedNodeTablet(true);
    }

    Y_UNIT_TEST(TestBridgeDisconnectWithDeadNodes) {
        TestBridgeDemotion(EBridgeDrainScenario::DisconnectWithDeadNodes);
    }

    Y_UNIT_TEST(TestBridgePileDrainSingleActor) {
        static constexpr ui32 NUM_NODES = 4;
        static constexpr ui32 NUM_TABLETS = 4;
        static constexpr ui32 DRAIN_INFLIGHT = 2;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, false, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetDrainInflight(DRAIN_INFLIGHT);
        });
        for (ui32 nodeIndex : {0, 1, 3}) {
            CreateLocal(runtime, nodeIndex);
        }
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        runtime.EnableScheduleForActor(GetHiveActor(runtime, hiveTablet));
        for (ui32 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Dummy, BINDED_CHANNELS));
            MakeSureTabletIsUp(runtime, SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true), 0);
        }

        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockComplete(runtime);
        bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return blockComplete.size() >= DRAIN_INFLIGHT; }), "pile drain did not start");
        UNIT_ASSERT_VALUES_EQUAL(blockComplete.size(), DRAIN_INFLIGHT);

        bool node2Registered = false;
        auto observer = runtime.AddObserver<TEvLocal::TEvStatus>([&](auto&& ev) {
            node2Registered |= ev->Sender.NodeId() == runtime.GetNodeId(2);
        });
        CreateLocal(runtime, 2);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return node2Registered; }), "node 2 did not register");
        observer.Remove();

        bridge.Promote(1);
        runtime.SimulateSleep(TDuration::MilliSeconds(500));
        UNIT_ASSERT_VALUES_EQUAL_C(blockComplete.size(), DRAIN_INFLIGHT, "a second drain of the pile started");
    }

    Y_UNIT_TEST(TestBridgeResyncAfterSwitchoverKeepsDrainGradual) {
        static constexpr ui32 NUM_NODES = 4;
        static constexpr ui32 NUM_TABLETS = 8;
        static constexpr ui32 DRAIN_INFLIGHT = 1;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetDrainInflight(DRAIN_INFLIGHT);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        const ui32 nodeBase = runtime.GetNodeId(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId hiveActor = GetHiveActor(runtime, hiveTablet);
        bridge.Subscribe(hiveActor);
        runtime.EnableScheduleForActor(hiveActor);
        std::vector<ui64> tablets;
        for (ui32 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, TTabletTypes::Dummy, BINDED_CHANNELS));
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true));
            MakeSureTabletIsUp(runtime, tablets.back(), 0);
        }
        auto inPile = [&](ui32 pile) {
            ui32 count = 0;
            for (ui64 tablet : tablets) {
                const auto info = GetHiveTabletInfo(runtime, hiveTablet, tablet, sender);
                if (info.GetNodeID() != 0 && (info.GetNodeID() - nodeBase) % 2 == pile) {
                    ++count;
                }
            }
            return count;
        };
        UNIT_ASSERT_VALUES_EQUAL(inPile(0), NUM_TABLETS);

        // switchover: the drain of pile 0 starts and is held
        std::optional<TBlockEvents<NHive::TEvPrivate::TEvRestartComplete>> blockComplete(std::in_place, runtime);
        bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return blockComplete->size() >= DRAIN_INFLIGHT; }), "pile drain did not start");
        UNIT_ASSERT(IsPileDrainPersisted(runtime, hiveTablet, sender, 0));

        // Hive restarts mid-drain: the pile 0 Locals resync tablets that are not allowed in their pile anymore
        blockComplete.reset();
        blockComplete.emplace(runtime);
        ui32 stopsInPile0 = 0;
        auto countStops = runtime.AddObserver<TEvLocal::TEvStopTablet>([&](auto&& ev) {
            stopsInPile0 += (ev->GetRecipientRewrite().NodeId() - nodeBase) % 2 == 0;
        });
        bridge.Unsubscribe(hiveActor);
        RebootTablet(runtime, hiveTablet, sender);
        hiveActor = GetHiveActor(runtime, hiveTablet);
        bridge.Subscribe(hiveActor);
        runtime.EnableScheduleForActor(hiveActor);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            for (ui64 tablet : tablets) {
                const auto info = GetHiveTabletInfo(runtime, hiveTablet, tablet, sender);
                if (info.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN) {
                    return false;
                }
            }
            return true;
        }), "pile 0 Locals did not resync");
        runtime.SimulateSleep(TDuration::MilliSeconds(100));

        // only the drain moves tablets out of pile 0, at most DrainInflight at a time
        UNIT_ASSERT_C(stopsInPile0 <= DRAIN_INFLIGHT + 1, "resync stopped " << stopsInPile0 << " tablets in pile 0 at once");
        UNIT_ASSERT_C(inPile(0) >= NUM_TABLETS - 2 * DRAIN_INFLIGHT - 1, "resync moved " << inPile(1) << " tablets out of pile 0 at once");
        UNIT_ASSERT(IsPileDrainPersisted(runtime, hiveTablet, sender, 0));

        blockComplete->Stop().Unblock();
        countStops.Remove();
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            return inPile(1) == NUM_TABLETS && !IsPileDrainPersisted(runtime, hiveTablet, sender, 0);
        }), "pile drain did not finish after Hive restart");
    }

    Y_UNIT_TEST(TestBridgePileDrainInterruptedByRestart) {
        static constexpr ui32 NUM_NODES = 4;
        static constexpr ui32 NUM_TABLETS = 4;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetDrainInflight(1);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        runtime.EnableScheduleForActor(GetHiveActor(runtime, hiveTablet));
        std::vector<ui64> tablets;
        for (ui32 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i,
                TTabletTypes::Dummy, BINDED_CHANNELS));
            tablets.push_back(SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true));
            MakeSureTabletIsUp(runtime, tablets.back(), 0);
        }

        auto pileOf = [&](ui32 nodeId) { return (nodeId - runtime.GetNodeId(0)) % 2; };
        auto tabletsInPile = [&](ui32 pile) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto *response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            ui32 num = 0;
            for (const auto& tablet : response->Record.GetTablets()) {
                num += std::ranges::find(tablets, tablet.GetTabletID()) != tablets.end() && tablet.GetNodeID() &&
                    pileOf(tablet.GetNodeID()) == pile;
            }
            return num;
        };
        UNIT_ASSERT(tabletsInPile(0));

        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockComplete(runtime);
        bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return !blockComplete.empty(); }), "pile drain did not start");
        UNIT_ASSERT(tabletsInPile(0));

        RebootTablet(runtime, hiveTablet, sender);
        blockComplete.Stop().Unblock();
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return tabletsInPile(1) == NUM_TABLETS; }),
            "tablets are left in the drained pile");
    }

    // the pile turning HOT_STANDBY stays connected, so its tablets are not restarted, but they are moved out of it
    Y_UNIT_TEST(TestBridgeHotStandbyDrainsPile) {
        static constexpr ui32 NUM_NODES = 4;
        static constexpr ui32 NUM_TABLETS = 4;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2);
        TBridgeHiveTablets hive(runtime, bridge, NUM_TABLETS);
        auto tabletsInPile = [&](ui32 pile) { return hive.InPile(pile); };
        UNIT_ASSERT_VALUES_EQUAL(tabletsInPile(0), NUM_TABLETS);

        // pile 1 has become the primary one, and the former primary pile goes standby with the tablets left in it
        bridge.SetPrimary(1);
        bridge.SetPileState(0, NKikimrBridge::TClusterState::HOT_STANDBY);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return tabletsInPile(1) == NUM_TABLETS; }),
            "tablets are left in the HOT_STANDBY pile");
    }

    Y_UNIT_TEST(TestBridgeInactivePileForgotten) {
        static constexpr ui32 NUM_NODES = 4;
        static constexpr ui32 NUM_TABLETS = 2;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetDrainInflight(1);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        runtime.EnableScheduleForActor(GetHiveActor(runtime, hiveTablet));
        for (ui32 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i,
                TTabletTypes::Dummy, BINDED_CHANNELS));
            MakeSureTabletIsUp(runtime, SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true), 0);
        }

        auto pileDrain = [&](ui32 pileIndex) -> int {
            const auto drain = ReadPileDrain(runtime, hiveTablet, sender, pileIndex);
            return drain ? int(*drain) : -1;
        };
        UNIT_ASSERT_VALUES_EQUAL(pileDrain(0), 0);

        TBlockEvents<NHive::TEvPrivate::TEvRestartComplete> blockComplete(runtime);
        bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] { return !blockComplete.empty(); }), "pile drain did not start");
        UNIT_ASSERT_VALUES_EQUAL(pileDrain(0), 1);
        bridge.Disconnect(0);
        bridge.SetPileState(0, NKikimrBridge::TClusterState::INACTIVE);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(pileDrain(0), -1);

        blockComplete.Stop().Unblock();
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(pileDrain(0), -1);
        bridge.SetPileState(0, NKikimrBridge::TClusterState::DISCONNECTED);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        UNIT_ASSERT_VALUES_EQUAL(pileDrain(0), 0);

        bridge.SetPileState(0, NKikimrBridge::TClusterState::SYNCHRONIZED);
        runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        for (ui32 attempt = 0;; ++attempt) {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvDrainNode(runtime.GetNodeId(0)), 0,
                GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            const auto *response = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            UNIT_ASSERT(response);
            if (response->Record.GetStatus() == NKikimrProto::OK) {
                break;
            }
            // the drain of the pile may still be finishing
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::ALREADY);
            UNIT_ASSERT_LT(attempt, 10);
            runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        }
    }

    Y_UNIT_TEST(TestBridgeBalance) {
        static constexpr ui32 NUM_NODES = 5;
        static constexpr ui32 NUM_TABLETS = 5;
        TTestBasicRuntime runtime(NUM_NODES, false);
        TDummyBridge bridge(runtime);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetTabletKickCooldownPeriod(0);
            app.HiveConfig.SetResourceChangeReactionPeriod(0);
            app.HiveConfig.SetMinPeriodBetweenEmergencyBalance(0);
            app.HiveConfig.SetMinPeriodBetweenBalance(0);
            app.HiveConfig.SetCheckMoveExpediency(false);
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const int nodeBase = runtime.GetNodeId(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        SendKillLocal(runtime, 0);

        std::unordered_set<ui64> tablets;
        for (ui32 i = 0; i < NUM_TABLETS; ++i) {
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500 + i, tabletType, BINDED_CHANNELS));
            ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
            tablets.insert(tabletId);
            MakeSureTabletIsUp(runtime, tabletId, 0);
        }

        using TDistribution = std::vector<std::vector<ui64>>;
        auto getDistribution = [hiveTablet, nodeBase, senderA, &runtime]() -> TDistribution {
            TDistribution nodeTablets(NUM_NODES);
            {
                runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo());
                TAutoPtr<IEventHandle> handle;
                TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (tablet.GetNodeID() == 0) {
                        continue;
                    }
                    UNIT_ASSERT_C(((int)tablet.GetNodeID() - nodeBase >= 0) && (tablet.GetNodeID() - nodeBase < NUM_NODES),
                            "nodeId# " << tablet.GetNodeID() << " nodeBase# " << nodeBase);
                    nodeTablets[tablet.GetNodeID() - nodeBase].push_back(tablet.GetTabletID());
                }
            }
            return nodeTablets;
        };

        TDistribution initialDistribution = getDistribution();

        for (auto tabletId : tablets) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            NKikimrHive::TTabletMetrics* cpu = metrics->Record.AddTabletMetrics();
            cpu->SetTabletID(tabletId);
            cpu->MutableResourceUsage()->SetCPU(6'000'000);

            runtime.SendToPipe(hiveTablet, senderA, metrics.Release());
        }

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options);
        }

        UNIT_ASSERT(getDistribution() == initialDistribution);

        CreateLocal(runtime, 0);

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBalancerOut);
            runtime.DispatchEvents(options);
        }

        TDistribution distribution = getDistribution();
        UNIT_ASSERT(!distribution[0].empty());

    }

    Y_UNIT_TEST(TestBridgeFollowers) {
        static constexpr ui32 NUM_NODES = 4;
        TTestBasicRuntime runtime(NUM_NODES, 2u);
        TDummyBridge bridge(runtime);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;

        THolder<TEvHive::TEvCreateTablet> create(new TEvHive::TEvCreateTablet(testerTablet, 100500, tabletType, BINDED_CHANNELS));
        create->Record.SetObjectId(1);
        auto* followerGroup = create->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(1);
        followerGroup->SetFollowerCountPerDataCenter(true);
        followerGroup->SetRequireAllDataCenters(true);
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(create), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        NTabletPipe::TClientConfig pipeConfig;
        pipeConfig.ForceLocal = true;
        pipeConfig.AllowFollower = true;
        pipeConfig.ForceFollower = true;
        ui32 followers = 0;
        for (ui32 node = 0; node < NUM_NODES; ++node) {
            bool leader;
            if (CheckTabletIsUp(runtime, tabletId, node, &pipeConfig, &leader)) {
                if (!leader) {
                    followers++;
                }
            }
        }

        UNIT_ASSERT_VALUES_EQUAL(followers, 2); // followers in both piles
    }

    Y_UNIT_TEST(TestBridgeDrainWithFollowers) {
        static constexpr ui32 NUM_NODES = 4;
        TTestBasicRuntime runtime(NUM_NODES, 2u); // data center == pile
        TDummyBridge bridge(runtime);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        const ui32 nodeBase = runtime.GetNodeId(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));

        THolder<TEvHive::TEvCreateTablet> create(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        auto* followerGroup = create->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(1);
        followerGroup->SetFollowerCountPerDataCenter(true);
        followerGroup->SetRequireAllDataCenters(true);
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(create), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, [&] {
            const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
            return info.GetNodeID() && (info.GetNodeID() - nodeBase) % 2 == 1 &&
                info.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING &&
                !IsPileDrainPersisted(runtime, hiveTablet, sender, 0);
        }), "leader stayed in pile 0 or a follower held the pile drain");
    }

    Y_UNIT_TEST(TestBridgeFollowersAfterHiveRestart) {
        static constexpr ui32 NUM_NODES = 4;
        TTestBasicRuntime runtime(NUM_NODES, 2u); // data center == pile
        TDummyBridge bridge(runtime);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId sender = runtime.AllocateEdgeActor(0);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvSyncTablets, runtime.GetNodeCount());
            runtime.DispatchEvents(options);
        }
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));

        THolder<TEvHive::TEvCreateTablet> create(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, BINDED_CHANNELS));
        auto* followerGroup = create->Record.AddFollowerGroups();
        followerGroup->SetFollowerCount(1);
        followerGroup->SetFollowerCountPerDataCenter(true);
        followerGroup->SetRequireAllDataCenters(true);
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(create), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        auto followersInBothPiles = [&] {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(tabletId, true));
            TAutoPtr<IEventHandle> handle;
            std::array<ui32, 2> followers = {};
            for (const auto& tablet : runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle)->Record.GetTablets()) {
                if (tablet.GetFollowerID() && tablet.GetNodeID() &&
                    tablet.GetVolatileState() == NKikimrHive::TABLET_VOLATILE_STATE_RUNNING) {
                    ++followers[(tablet.GetNodeID() - runtime.GetNodeId(0)) % 2];
                }
            }
            return followers[0] == 1 && followers[1] == 1;
        };
        bridge.Promote(1);
        UNIT_ASSERT_C(WaitUntil(runtime, followersInBothPiles), "followers did not start in both piles before Hive restart");

        const TActorId hiveActor = GetHiveActor(runtime, hiveTablet);
        RebootTablet(runtime, hiveTablet, sender);
        bridge.Unsubscribe(hiveActor);
        bridge.Subscribe(GetHiveActor(runtime, hiveTablet));
        UNIT_ASSERT_C(WaitUntil(runtime, followersInBothPiles), "per-DC followers did not return to both piles after Hive restart");
    }

    Y_UNIT_TEST(SegmentsInSync) {
        static constexpr int NodeCount = 1;
        static constexpr auto NodeDeletePeriod = TDuration::Seconds(5);

        TTestBasicRuntime runtime(NodeCount, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetNodeDeletePeriod(NodeDeletePeriod.Seconds());
        });

        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NodeCount);
            runtime.DispatchEvents(options);
        }

        // recreate node
        TBlockEvents<TEvTabletPipe::TEvServerDisconnected> blockDisconnected(runtime);
        TBlockEvents<TEvLocal::TEvStatus> blockStatusDead(runtime, [](auto&& ev) {
            return ev->Get()->Record.GetStatus() == TEvLocal::TEvStatus::StatusDead;
        });
        SendKillLocal(runtime, 0);

        CreateLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus);
            runtime.DispatchEvents(options);
        }

        blockDisconnected.Unblock().Stop();
        blockStatusDead.Unblock().Stop();

        // delete node
        SendKillLocal(runtime, 0);
        {
            TDispatchOptions options;
            runtime.AdvanceCurrentTime(NodeDeletePeriod);
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvDeleteNode);
            runtime.DispatchEvents(options);
        }

        // some action
        BalanceTablets(runtime, hiveTablet);
        runtime.SimulateSleep(TDuration::Seconds(1));
    }

    Y_UNIT_TEST(LoadEverythingNoUpdateNodeSegmentsAfterDelete) {
        static constexpr int NodeCount = 1;
        static constexpr auto NodeDeletePeriod = TDuration::Seconds(5);

        TTestBasicRuntime runtime(NodeCount, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetNodeDeletePeriod(NodeDeletePeriod.Seconds());
        });

        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvLocal::EvStatus, NodeCount);
            runtime.DispatchEvents(options);
        }

        // kill node
        SendKillLocal(runtime, 0);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::TEvCommit::EventType);
            runtime.DispatchEvents(options);
        }

        runtime.AdvanceCurrentTime(NodeDeletePeriod + TDuration::Seconds(1));
        runtime.Register(CreateTabletKiller(hiveTablet));
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBootTablets);
            runtime.DispatchEvents(options);
        }

        // trigger balancer
        BalanceTablets(runtime, hiveTablet);
        runtime.SimulateSleep(TDuration::Seconds(1));
    }

    Y_UNIT_TEST(TestShrinkStoragePoolReply) {

        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 5);

        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const ui64 testerTablet = MakeTabletID(false, 1);

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, {3, GetChannelBind("def1")}));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        std::unordered_set<ui32> usedGroups;
        {
            runtime.SendToPipe(hiveTablet, senderA, new TEvHive::TEvRequestHiveInfo({
                .TabletId = tabletId,
                .ReturnChannelHistory = true,
            }));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);

            const auto& tablet = response->Record.GetTablets().Get(0);
            const auto& channels = tablet.GetTabletChannels();
            auto groupsRange = channels | std::views::transform([](auto& channel) { return channel.GetHistory().Get(0).GetGroup(); });
            usedGroups.insert(groupsRange.begin(), groupsRange.end());
        }

        ui64 version = 1;
        auto makeRequest = [&](ui64 newSize, NKikimrProto::EReplyStatus expectedStatus, ui64 version) {
            auto request = std::make_unique<TEvHive::TEvShrinkStoragePool>();
            request->Record.MutableSubDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
            request->Record.MutableSubDomain()->SetPathId(1);
            request->Record.SetStoragePool("def1");
            request->Record.SetNewSize(newSize);
            request->Record.SetVersion(version);
            runtime.SendToPipe(hiveTablet, senderA, request.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvShrinkStoragePoolReply>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), expectedStatus);
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetVersion(), version);
            return response->Record.GetGroupsToRemove();
        };

        auto groupsToRemove = makeRequest(3, NKikimrProto::OK, version);
        UNIT_ASSERT(std::ranges::none_of(groupsToRemove, [&](auto groupId) { return usedGroups.contains(groupId); }));
        auto groupsToRemove1 = makeRequest(3, NKikimrProto::OK, version); // idempotency
        UNIT_ASSERT(std::ranges::equal(groupsToRemove, groupsToRemove1));
        makeRequest(10, NKikimrProto::ERROR, ++version);
        makeRequest(0, NKikimrProto::ERROR, ++version);
        makeRequest(5, NKikimrProto::OK, ++version);

        // A reply from a tenant hive is forwarded to the initiator by TTxShrinkPoolReply
        {
            auto reply = std::make_unique<TEvHive::TEvShrinkStoragePoolReply>();
            reply->Record.SetStatus(NKikimrProto::ERROR);
            runtime.SendToPipe(hiveTablet, senderA, reply.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEventRethrow<TEvHive::TEvShrinkStoragePoolReply>(handle);
        }
        UNIT_ASSERT_GT(GetTabletTxCompleted(runtime, hiveTablet, "Hive/TxShrinkPoolReply"), 0);
    }

    void TestShrinkStoragePool(TTestBasicRuntime& runtime, bool& activeZone) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeConsoleID(), TTabletTypes::Console), &NConsole::CreateConsole);
        runtime.EnableScheduleForActor(hiveActor);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const ui64 testerTablet = MakeTabletID(false, 1);

        bool done = false;
        auto observer = runtime.AddObserver<TEvHive::TEvShrinkStoragePoolDone>([&](auto&&) { done = true; });

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, {3, GetChannelBind("def1")}));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        activeZone = true;
        ui32 group;
        for (int attempt = 0;; ++attempt) {
            UNIT_ASSERT_LE(attempt, 10);
            auto request = std::make_unique<TEvHive::TEvShrinkStoragePool>();
            request->Record.MutableSubDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
            request->Record.MutableSubDomain()->SetPathId(1);
            request->Record.SetStoragePool("def1");
            request->Record.SetNewSize(1);
            request->Record.SetVersion(1);
            runtime.SendToPipe(hiveTablet, senderA, request.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvShrinkStoragePoolReply>(handle, TDuration::MilliSeconds(100));
            if (response) {
                group = response->Record.GetGroupsToRemove(0);
                break;
            }
        }
        {
            // test concurrently creating tablet
            TBlockEvents<TEvBlobStorage::TEvControllerSelectGroupsResult> block(runtime);
            activeZone = false;
            THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100501, TTabletTypes::Dummy, {3, GetChannelBind("def1")}));
            SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, false);
            activeZone = true;
        }
        {
            auto observer = runtime.AddObserver<TEvTablet::TEvMoveData>([group] (auto&& ev) {
                const auto& groups = ev->Get()->Record.GetGroups();
                UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
                UNIT_ASSERT_VALUES_EQUAL(groups[0], group);
            });
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvMoveData);
            runtime.DispatchEvents(options);
        }
        for (int attempt = 0; attempt < 10; ++attempt) {
            for (ui32 channel = 0; channel < 3; ++channel) {
                auto ev = std::make_unique<TEvTablet::TEvCutTabletHistory>();
                ev->Record.SetTabletID(tabletId);
                ev->Record.SetChannel(channel);
                ev->Record.SetFromGeneration(0);
                ev->Record.SetGroupID(group);
                runtime.SendToPipe(hiveTablet, senderA, ev.release(), 0, GetPipeConfigWithRetries());
            }
            if (done) {
                break;
            }
            runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT(done);
        activeZone = false;
    }

    // A stalled shrink has to be diagnosable: the sensors must name how much is left and the page must name who holds it.
    Y_UNIT_TEST(TestShrinkStoragePoolObservability) {
        TTestBasicRuntime runtime(1, false);
        // Without the allow list Hive drops every Dummy cut and the shrink never finishes.
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            app.HiveConfig.SetCutHistoryAllowList("Dummy");
        });
        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeConsoleID(), TTabletTypes::Console), &NConsole::CreateConsole);
        runtime.EnableScheduleForActor(hiveActor);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const ui64 testerTablet = MakeTabletID(false, 1);

        bool done = false;
        auto observer = runtime.AddObserver<TEvHive::TEvShrinkStoragePoolDone>([&](auto&&) { done = true; });
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, {3, GetChannelBind("def1")}));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        // Read counters only once the tablet is up: before that Hive has nothing to answer a TEvGetCounters with.
        UNIT_ASSERT_VALUES_EQUAL_C(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_SHRINK_HISTORY_ENTRIES), 0,
            "remaining history is reported before any shrink was asked for");

        ui32 group;
        for (int attempt = 0;; ++attempt) {
            UNIT_ASSERT_LE(attempt, 10);
            auto request = std::make_unique<TEvHive::TEvShrinkStoragePool>();
            request->Record.MutableSubDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
            request->Record.MutableSubDomain()->SetPathId(1);
            request->Record.SetStoragePool("def1");
            request->Record.SetNewSize(1);
            request->Record.SetVersion(1);
            runtime.SendToPipe(hiveTablet, senderA, request.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvShrinkStoragePoolReply>(handle, TDuration::MilliSeconds(100));
            if (response) {
                group = response->Record.GetGroupsToRemove(0);
                break;
            }
        }
        ui32 moveDataSeen = 0;
        auto moveDataObserver = runtime.AddObserver<TEvTablet::TEvMoveData>([&](auto&&) { ++moveDataSeen; });
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvMoveData);
            runtime.DispatchEvents(options, TDuration::Seconds(30));
        }
        UNIT_ASSERT_C(moveDataSeen > 0, "the shrink never sent TEvMoveData, so there is nothing to observe");

        // Mid-shrink the gauges must show outstanding work and the page must list the holding tablet.
        UNIT_ASSERT_C(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_SHRINK_HISTORY_ENTRIES) > 0,
            "the shrink is running but no remaining history is reported");
        UNIT_ASSERT_C(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_SHRINK_HISTORY_TABLETS) > 0,
            "the shrink is running but no holding tablet is reported");
        UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_SHRINK_POOLS), 1);
        UNIT_ASSERT_C(GetCumulativeCounter(runtime, hiveTablet, NHive::COUNTER_SHRINK_MOVE_DATA_SENT) > 0, "no MoveData send was counted");

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_GET);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            auto* p2 = pb.AddQueryParams();
            p2->SetKey("page");
            p2->SetValue("ShrinkPool");
            runtime.SendToPipe(hiveTablet, senderA, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }
        TAutoPtr<IEventHandle> pageHandle;
        const auto* page = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(pageHandle, TDuration::Seconds(10));
        UNIT_ASSERT_C(page, "the ShrinkPool page never answered");
        UNIT_ASSERT_STRING_CONTAINS(page->Html, "def1");
        UNIT_ASSERT_STRING_CONTAINS(page->Html, ToString(tabletId));
        // The count alone does not say which groups are going away, so the ids must be rendered too.
        const size_t groupsAt = page->Html.find("inactive groups: ");
        UNIT_ASSERT_C(groupsAt != TString::npos, "the page does not report inactive groups at all");
        const size_t summaryEnd = page->Html.find("&middot;", groupsAt);
        UNIT_ASSERT_C(summaryEnd != TString::npos, "the inactive-groups summary is malformed");
        const TString groupsPart = page->Html.substr(groupsAt, summaryEnd - groupsAt);
        UNIT_ASSERT_C(groupsPart.Contains('('), "inactive groups are counted but not listed: " << groupsPart);

        {
            NActorsProto::TRemoteHttpInfo pb;
            pb.SetMethod(HTTP_METHOD_GET);
            pb.SetPath("/app");
            auto* p1 = pb.AddQueryParams();
            p1->SetKey("TabletID");
            p1->SetValue(TStringBuilder() << hiveTablet);
            runtime.SendToPipe(hiveTablet, senderA, new NMon::TEvRemoteHttpInfo(std::move(pb)), 0, GetPipeConfigWithRetries());
        }
        TAutoPtr<IEventHandle> mainHandle;
        const auto* mainPage = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(mainHandle, TDuration::Seconds(10));
        UNIT_ASSERT_C(mainPage, "the Hive main page never answered");
        // A diagnostic page nobody can navigate to is as good as absent.
        UNIT_ASSERT_STRING_CONTAINS_C(mainPage->Html, "page=ShrinkPool",
            "the Hive main page has no link to the ShrinkPool page");

        for (int attempt = 0; attempt < 10 && !done; ++attempt) {
            for (ui32 channel = 0; channel < 3; ++channel) {
                auto cut = std::make_unique<TEvTablet::TEvCutTabletHistory>();
                cut->Record.SetTabletID(tabletId);
                cut->Record.SetChannel(channel);
                cut->Record.SetFromGeneration(0);
                cut->Record.SetGroupID(group);
                runtime.SendToPipe(hiveTablet, senderA, cut.release(), 0, GetPipeConfigWithRetries());
            }
            runtime.DispatchEvents({}, TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT(done);
        UNIT_ASSERT_VALUES_EQUAL_C(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_SHRINK_HISTORY_ENTRIES), 0,
            "the shrink finished but remaining history is still reported");
    }

    Y_UNIT_TEST(TestShrinkStoragePoolWithReboots) {
        const ui64 hiveTablet = MakeDefaultHiveID();

        TListEventFilter filter = {NHive::TEvPrivate::EvProcessIncomingEvent, TEvTabletPipe::EvServerConnected};
        //THiveEveryEventFilter filter;

        RunTestWithReboots({hiveTablet}, [&]() {
            return filter.Prepare();
        }, [&](const TString &dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& activeZone) {
            if (ENABLE_DETAILED_HIVE_LOG) {
                Ctest << "At dispatch " << dispatchName << Endl;
            }
            TTestBasicRuntime runtime(1, false);
            Setup(runtime, true, 2, [](TAppPrepare& app) {
                app.HiveConfig.SetCutHistoryAllowList("Dummy");
            });
            setup(runtime);
            TestShrinkStoragePool(runtime, activeZone);
        });
    }

    Y_UNIT_TEST(TestCutHistoryRetainedAcrossHiveReconnect) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 2, [](TAppPrepare& app) {
            // Either group selected for removal must have tablet history to cut.
            app.HiveConfig.SetStorageSelectStrategy(NKikimrConfig::THiveConfig::HIVE_STORAGE_SELECT_STRATEGY_ROUND_ROBIN);
            app.HiveConfig.SetCutHistoryAllowList("Dummy");
        });

        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeConsoleID(), TTabletTypes::Console), &NConsole::CreateConsole);
        runtime.EnableScheduleForActor(hiveActor);
        const TActorId senderA = runtime.AllocateEdgeActor(0);
        const ui64 testerTablet = MakeTabletID(false, 1);

        bool done = false;
        auto doneObserver = runtime.AddObserver<TEvHive::TEvShrinkStoragePoolDone>([&](auto& ev) {
            if (ev->Get()->Record.GetStoragePool() == "def1") {
                done = true;
            }
        });

        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 100500, TTabletTypes::Dummy, {3, GetChannelBind("def1")}));
        ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);

        const auto initialInfo = GetHiveTabletInfo(runtime, hiveTablet, tabletId, senderA, true);
        std::optional<ui32> moveGroup;
        auto moveObserver = runtime.AddObserver<TEvTablet::TEvMoveData>([&](auto& ev) {
            const auto& groups = ev->Get()->Record.GetGroups();
            UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
            moveGroup = groups[0];
        });

        auto request = std::make_unique<TEvHive::TEvShrinkStoragePool>();
        request->Record.MutableSubDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
        request->Record.MutableSubDomain()->SetPathId(1);
        request->Record.SetStoragePool("def1");
        request->Record.SetNewSize(1);
        request->Record.SetVersion(1);
        runtime.SendToPipe(hiveTablet, senderA, request.release(), 0, GetPipeConfigWithRetries());
        TAutoPtr<IEventHandle> handle;
        auto response = runtime.GrabEdgeEventRethrow<TEvHive::TEvShrinkStoragePoolReply>(handle);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GroupsToRemoveSize(), 1);
        const ui32 group = response->Record.GetGroupsToRemove(0);
        runtime.WaitFor("MoveData for the shrinking pool", [&] { return moveGroup || done; }, TDuration::Seconds(30));
        UNIT_ASSERT_C(moveGroup, "Shrink finished without moving group " << group << ": " << initialInfo.ShortDebugString());
        UNIT_ASSERT_VALUES_EQUAL(*moveGroup, group);
        moveObserver.Remove();

        // Hold the new Hive's ping until the disconnected registrar has received the cuts.
        const TActorId registrar = runtime.GetLocalServiceId(MakeLocalRegistrarID(runtime.GetNodeId(0), hiveTablet), 0);
        const TActorId oldHive = GetHiveActor(runtime, hiveTablet);
        bool disconnected = false;
        auto disconnectObserver = runtime.AddObserver<TEvTabletPipe::TEvClientDestroyed>([&](auto& ev) {
            if (ev->GetRecipientRewrite() == registrar && ev->Get()->TabletId == hiveTablet) {
                disconnected = true;
            }
        });
        TBlockEvents<TEvLocal::TEvPing> blockPing(runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == registrar && ev->Sender != oldHive;
        });
        RebootTablet(runtime, hiveTablet, senderA);
        runtime.WaitFor("registrar disconnect and new Hive ping", [&] {
            return disconnected && !blockPing.empty();
        }, TDuration::Seconds(30));

        for (ui32 channel = 0; channel < initialInfo.TabletChannelsSize(); ++channel) {
            for (const auto& entry : initialInfo.GetTabletChannels(channel).GetHistory()) {
                if (entry.GetGroup() == group) {
                    auto cut = std::make_unique<TEvTablet::TEvCutTabletHistory>();
                    cut->Record.SetTabletID(tabletId);
                    cut->Record.SetChannel(channel);
                    cut->Record.SetFromGeneration(entry.GetGeneration());
                    cut->Record.SetGroupID(group);
                    runtime.Send(registrar, senderA, cut.release());
                }
            }
        }
        UNIT_ASSERT(!done);
        blockPing.Stop().Unblock();

        runtime.WaitFor("TEvShrinkStoragePoolDone after registrar reconnect replayed CutTabletHistory", [&] { return done; }, TDuration::Seconds(30));
    }

    enum class ELocalTabletReport {
        OnlineTablets,
        InbootTablets,
        StatusOk,
    };

    THolder<IEventBase> MakeLocalTabletReport(ELocalTabletReport report, ui64 tabletId, ui32 generation) {
        if (report == ELocalTabletReport::StatusOk) {
            return MakeHolder<TEvLocal::TEvTabletStatus>(
                TEvLocal::TEvTabletStatus::StatusOk, std::make_pair(tabletId, 0u), generation);
        }
        auto sync = MakeHolder<TEvLocal::TEvSyncTablets>();
        auto* info = report == ELocalTabletReport::InbootTablets
            ? sync->Record.AddInbootTablets()
            : sync->Record.AddOnlineTablets();
        info->SetTabletId(tabletId);
        info->SetFollowerId(0);
        info->SetGeneration(generation);
        info->SetBootMode(NKikimrLocal::BOOT_MODE_LEADER);
        return sync;
    }

    void TestLockedTabletMetricsAfterLateLocalReport(ELocalTabletReport report) {
        for (bool lockedTabletsSendMetrics : {false, true}) {
            for (ui32 ownerNodeIndex : {0u, 1u}) {
                TTestBasicRuntime runtime(2, false);
                Setup(runtime, true, 1, [&](TAppPrepare& app) {
                    app.HiveConfig.SetMetricsWindowSize(1);
                    app.HiveConfig.SetLockedTabletsSendMetrics(lockedTabletsSendMetrics);
                });
                const ui64 hiveTablet = MakeDefaultHiveID();
                const ui64 testerTablet = MakeTabletID(false, 1);
                const TActorId hiveActor = CreateTestBootstrapper(
                    runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
                runtime.EnableScheduleForActor(hiveActor);
                MakeSureTabletIsUp(runtime, hiveTablet, 0);

                auto create = MakeHolder<TEvHive::TEvCreateTablet>(
                    testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
                create->Record.AddAllowedNodeIDs(runtime.GetNodeId(0));
                const ui64 tabletId = SendCreateTestTablet(
                    runtime, hiveTablet, testerTablet, std::move(create), 0, true);
                MakeSureTabletIsUp(runtime, tabletId, 0);

                const TActorId sender = runtime.AllocateEdgeActor(0);
                const ui32 generation = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender).GetGeneration();
                UNIT_ASSERT(generation > 0);

                const TActorId owner = runtime.AllocateEdgeActor(ownerNodeIndex);
                SendLockTabletExecution(runtime, hiveTablet, tabletId, ownerNodeIndex,
                    NKikimrProto::OK, owner, 60000);
                MakeSureTabletIsDown(runtime, tabletId, 0);

                const auto checkTablet = [&]() {
                    const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
                    if (lockedTabletsSendMetrics) {
                        UNIT_ASSERT_VALUES_EQUAL((ui32)info.GetVolatileState(), (ui32)NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL((ui32)info.GetVolatileState(), (ui32)NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), 0);
                    UNIT_ASSERT(info.HasLockedToActor());
                    UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(info.GetLockedToActor()), owner);
                };
                const auto checkMetrics = [&](ui32 cpu) {
                    UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU),
                        lockedTabletsSendMetrics ? cpu : 0);
                    auto request = MakeHolder<TEvHive::TEvRequestHiveNodeStats>();
                    request->Record.SetReturnMetrics(true);
                    runtime.SendToPipe(hiveTablet, sender, request.Release(), 0, GetPipeConfigWithRetries());
                    TAutoPtr<IEventHandle> handle;
                    auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveNodeStats>(handle);
                    UNIT_ASSERT_VALUES_EQUAL(response->Record.NodeStatsSize(), 2);
                    for (const auto& node : response->Record.GetNodeStats()) {
                        const ui32 expectedCpu = lockedTabletsSendMetrics && node.GetNodeId() == owner.NodeId() ? cpu : 0;
                        UNIT_ASSERT_VALUES_EQUAL_C(node.GetMetrics().GetCPU(), expectedCpu, node.GetNodeId());
                    }
                };

                checkTablet();
                SendTabletCpuMetrics(runtime, hiveTablet, tabletId, 100, owner, ownerNodeIndex);
                checkMetrics(100);

                TBlockEvents<TEvLocal::TEvStopTablet> stopTablets(runtime, [&](const auto& ev) {
                    return ev->Get()->Record.GetTabletId() == tabletId;
                });
                // Replay the report twice to catch duplicate accounting as well as lost metrics.
                for (ui32 cpu : {100u, 200u}) {
                    auto event = MakeLocalTabletReport(report, tabletId, generation);
                    runtime.SendToPipe(hiveTablet, sender, event.Release(), 0, GetPipeConfigWithRetries());
                    runtime.WaitFor("stop the local instance reported after locking", [&] { return !stopTablets.empty(); });
                    UNIT_ASSERT_VALUES_EQUAL(stopTablets.size(), 1);
                    UNIT_ASSERT_VALUES_EQUAL(stopTablets.front()->GetRecipientRewrite().NodeId(), runtime.GetNodeId(0));
                    UNIT_ASSERT_VALUES_EQUAL(stopTablets.front()->Get()->Record.GetFollowerId(), 0);
                    stopTablets.Unblock();

                    // Assert before reconnecting the lock, which would hide lost accounting.
                    checkTablet();
                    checkMetrics(cpu);
                    SendTabletCpuMetrics(runtime, hiveTablet, tabletId, cpu + 100, owner, ownerNodeIndex);
                    checkMetrics(cpu + 100);
                }
            }
        }
    }

    Y_UNIT_TEST(TestLockedTabletMetricsAfterLateOnlineTablets) {
        TestLockedTabletMetricsAfterLateLocalReport(ELocalTabletReport::OnlineTablets);
    }

    Y_UNIT_TEST(TestLockedTabletMetricsAfterLateStatusOk) {
        TestLockedTabletMetricsAfterLateLocalReport(ELocalTabletReport::StatusOk);
    }

    Y_UNIT_TEST(TestLockedTabletMetricsAfterLateInbootTablets) {
        TestLockedTabletMetricsAfterLateLocalReport(ELocalTabletReport::InbootTablets);
    }

    Y_UNIT_TEST(TestLockedTabletMetricsAfterHiveRestart) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetMetricsWindowSize(1);
            app.HiveConfig.SetLockedTabletsSendMetrics(true);
        });

        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        const auto getTabletsCounter = [&]() {
            return GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU);
        };

        const auto sendMetrics = [&runtime, &hiveTablet](const TActorId& sender, std::vector<std::pair<ui64, ui32>> tabletsIdCpu) {
            THolder<TEvHive::TEvTabletMetrics> metrics = MakeHolder<TEvHive::TEvTabletMetrics>();
            for (const auto& info : tabletsIdCpu) {
                NKikimrHive::TTabletMetrics* metric = metrics->Record.AddTabletMetrics();
                metric->SetTabletID(info.first);
                metric->MutableResourceUsage()->SetCPU(info.second);
            }
            runtime.SendToPipe(hiveTablet, sender, metrics.Release());
            TAutoPtr<IEventHandle> handle;
            runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
        };

        const auto tabletState = [&runtime, &hiveTablet](ui64 tabletId) {
            TActorId sender = runtime.AllocateEdgeActor();
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
            TAutoPtr<IEventHandle> handle;
            TEvHive::TEvResponseHiveInfo* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
            for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                if (tabletId == tablet.GetTabletID()) {
                    return (int)tablet.GetVolatileState();
                }
            }
            return -1;
        };

        // Create a normal tablet
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const ui64 tabletId = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        // Create an external-boot tablet
        THolder<TEvHive::TEvCreateTablet> evExt(new TEvHive::TEvCreateTablet(testerTablet, 1, tabletType, BINDED_CHANNELS));
        evExt->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
        const ui64 tabletIdExt = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(evExt), 0, false);
        MakeSureTabletIsDown(runtime, tabletIdExt, 0);

        TActorId owner = runtime.AllocateEdgeActor(0);
        // Lock the external tablet with a large reconnect timeout so the lock
        // survives hive restart (ScheduleUnlockTabletExecution defers the unlock
        // by LockedReconnectTimeout).
        SendLockTabletExecution(runtime, hiveTablet, tabletIdExt, 0, NKikimrProto::OK, owner, 60000);
        UNIT_ASSERT_EQUAL(NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN, tabletState(tabletIdExt));

        // Send metrics for both tablets
        sendMetrics(runtime.AllocateEdgeActor(0), { std::make_pair(tabletId, 50) });
        sendMetrics(owner, { std::make_pair(tabletIdExt, 70) });
        const ui64 cpuBeforeRestart = getTabletsCounter();
        UNIT_ASSERT_VALUES_EQUAL(120, cpuBeforeRestart);

        // Reboot the Hive tablet — triggers TTxLoadEverything, then
        // ScheduleUnlockTabletExecution (deferred by 60s reconnect timeout).
        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));

        // Check recovery before reconnect: reconnect itself restores UNKNOWN
        // and would hide a broken TTxLoadEverything transition.
        UNIT_ASSERT_EQUAL(NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN, tabletState(tabletIdExt));

        // Fresh metrics must affect the counter while the lock awaits reconnect.
        sendMetrics(runtime.AllocateEdgeActor(0), { std::make_pair(tabletId, 50) });
        sendMetrics(owner, { std::make_pair(tabletIdExt, 90) });
        UNIT_ASSERT_VALUES_EQUAL(140, getTabletsCounter());

        // Reconnect before the 60s timeout and preserve the restored accounting.
        SendLockTabletExecution(runtime, hiveTablet, tabletIdExt, 0, NKikimrProto::OK, owner, 60000, true);
        UNIT_ASSERT_EQUAL(NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN, tabletState(tabletIdExt));
        UNIT_ASSERT_VALUES_EQUAL(140, getTabletsCounter());
    }

    Y_UNIT_TEST(TestLoadEverythingLockedTabletWithNonZeroLeaderNode) {
        for (bool lockedTabletsSendMetrics : {false, true}) {
            for (bool staleNodeHasLocal : {false, true}) {
                TTestBasicRuntime runtime(2, false);
                Setup(runtime, false, 1, [&](TAppPrepare& app) {
                    app.HiveConfig.SetMetricsWindowSize(1);
                    app.HiveConfig.SetLockedTabletsSendMetrics(lockedTabletsSendMetrics);
                });
                CreateLocal(runtime, 0); // The lock owner on node 1 has no Local.
                const ui64 hiveTablet = MakeDefaultHiveID();
                const ui64 testerTablet = MakeTabletID(false, 1);
                const TActorId hiveActor = CreateTestBootstrapper(
                    runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
                runtime.EnableScheduleForActor(hiveActor);
                MakeSureTabletIsUp(runtime, hiveTablet, 0);

                auto create = MakeHolder<TEvHive::TEvCreateTablet>(
                    testerTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
                const ui64 tabletId = SendCreateTestTablet(
                    runtime, hiveTablet, testerTablet, std::move(create), 0, true);
                const TActorId sender = runtime.AllocateEdgeActor(0);
                const TActorId owner = runtime.AllocateEdgeActor(1);
                SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 60000);
                MakeSureTabletIsDown(runtime, tabletId, 0);

                const auto localQuery = [&](const TString& program) {
                    auto query = MakeHolder<TEvTablet::TEvLocalMKQL>();
                    query->Record.MutableProgram()->MutableProgram()->SetText(program);
                    runtime.SendToPipe(hiveTablet, sender, query.Release(), 0, GetPipeConfigWithRetries());
                    TAutoPtr<IEventHandle> handle;
                    auto* response = runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(handle);
                    UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetStatus(), NKikimrProto::OK,
                        response->Record.ShortDebugString());
                    return response->Record.GetExecutionEngineEvaluatedResponse();
                };
                const TString key = TStringBuilder() << "'('('ID (Uint64 '" << tabletId << ")))";
                const auto persistedLeaderNode = [&]() {
                    const auto result = localQuery(TStringBuilder()
                        << "((let row (SelectRow 'Tablet " << key << " '('LeaderNode)))"
                        << "(return (AsList (SetResult 'row row))))");
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetValue().StructSize(), 1, result.ShortDebugString());
                    // SetResult wraps its value in Optional; SelectRow adds another Optional for the row.
                    const auto& optionalResult = result.GetValue().GetStruct(0);
                    UNIT_ASSERT_C(optionalResult.HasOptional(), result.ShortDebugString());
                    const auto& optionalRow = optionalResult.GetOptional();
                    UNIT_ASSERT_C(optionalRow.HasOptional(), result.ShortDebugString());
                    const auto& row = optionalRow.GetOptional();
                    UNIT_ASSERT_VALUES_EQUAL_C(row.StructSize(), 1, result.ShortDebugString());
                    UNIT_ASSERT_C(row.GetStruct(0).HasOptional(), result.ShortDebugString());
                    const auto& value = row.GetStruct(0).GetOptional();
                    UNIT_ASSERT_C(value.HasUint64(), result.ShortDebugString());
                    return value.GetUint64();
                };

                TBlockEvents<TEvLocal::TEvSyncTablets> blockSync(runtime);
                const ui32 staleNodeId = staleNodeHasLocal ? runtime.GetNodeId(0) : runtime.GetNodeId(1) + 1;
                // Write the old on-disk state directly: current OnlineTablets handling already clears LeaderNode.
                localQuery(TStringBuilder()
                    << "((let update (UpdateRow 'Tablet " << key
                    << " '('('LeaderNode (Uint64 '" << staleNodeId << ")))))"
                    << "(return (AsList update)))");
                UNIT_ASSERT_VALUES_EQUAL(persistedLeaderNode(), staleNodeId);

                RebootTablet(runtime, hiveTablet, sender);

                // Check recovery before Local sync or lock reconnect can change the tablet's state.
                const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
                UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), 0);
                UNIT_ASSERT_EQUAL(info.GetVolatileState(), lockedTabletsSendMetrics
                    ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                    : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
                UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(info.GetLockedToActor()), owner);
                UNIT_ASSERT_VALUES_EQUAL(persistedLeaderNode(), 0);

                SendTabletCpuMetrics(runtime, hiveTablet, tabletId, 200, owner, 1);
                UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU),
                    lockedTabletsSendMetrics ? 200 : 0);
                blockSync.Stop().Unblock();
            }
        }
    }

    Y_UNIT_TEST(TestLockedTabletVolatileStateDependsOnMetricsFlag) {
        for (bool lockedTabletsSendMetrics : {false, true}) {
            const ui64 hiveTablet = MakeDefaultHiveID();
            const ui64 testerTablet = MakeTabletID(false, 1);

            TTestBasicRuntime runtime(2, false);
            Setup(runtime, true, 1, [&](TAppPrepare& app) {
                app.HiveConfig.SetMetricsWindowSize(1);
                app.HiveConfig.SetLockedTabletsSendMetrics(lockedTabletsSendMetrics);
            });

            const TActorId hiveActor = CreateTestBootstrapper(
                runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive),
                &CreateDefaultHive);
            runtime.EnableScheduleForActor(hiveActor);
            MakeSureTabletIsUp(runtime, hiveTablet, 0);

            TTabletTypes::EType tabletType = TTabletTypes::Dummy;
            THolder<TEvHive::TEvCreateTablet> evExt(
                new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
            evExt->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
            const ui64 tabletIdExt = SendCreateTestTablet(
                runtime, hiveTablet, testerTablet, std::move(evExt), 0, false);
            MakeSureTabletIsDown(runtime, tabletIdExt, 0);

            TActorId owner = runtime.AllocateEdgeActor(0);
            SendLockTabletExecution(runtime, hiveTablet, tabletIdExt, 0,
                                    NKikimrProto::OK, owner, 60000);

            const auto tabletState = [&](ui64 id) {
                TActorId sender = runtime.AllocateEdgeActor();
                runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
                TAutoPtr<IEventHandle> handle;
                auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
                for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
                    if (id == tablet.GetTabletID()) {
                        return (int)tablet.GetVolatileState();
                    }
                }
                return -1;
            };

            UNIT_ASSERT_EQUAL(lockedTabletsSendMetrics
                                  ? NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN
                                  : NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_STOPPED,
                              tabletState(tabletIdExt));

            runtime.Register(CreateTabletKiller(hiveTablet));
            {
                TDispatchOptions options;
                options.FinalEvents.emplace_back(TEvLocal::EvStatus, runtime.GetNodeCount());
                runtime.DispatchEvents(options);
            }

            SendLockTabletExecution(runtime, hiveTablet, tabletIdExt, 0,
                                    NKikimrProto::OK, owner, 60000, true);

            UNIT_ASSERT_EQUAL(lockedTabletsSendMetrics
                                  ? NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN
                                  : NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_STOPPED,
                              tabletState(tabletIdExt));

            {
                THolder<TEvHive::TEvTabletMetrics> metrics =
                    MakeHolder<TEvHive::TEvTabletMetrics>();
                NKikimrHive::TTabletMetrics* metric =
                    metrics->Record.AddTabletMetrics();
                metric->SetTabletID(tabletIdExt);
                metric->MutableResourceUsage()->SetCPU(100);
                runtime.SendToPipe(hiveTablet, owner, metrics.Release());
                TAutoPtr<IEventHandle> handle;
                runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
            }

            ui64 cpuCounter = GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU);
            if (lockedTabletsSendMetrics) {
                UNIT_ASSERT_VALUES_EQUAL(100, cpuCounter);
            }
        }
    }

    Y_UNIT_TEST(TestSyncTabletsDoesNotLeaveStaleLeaderNodeForLockedTablet) {
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);

        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true, 1, [](TAppPrepare& app) {
            app.HiveConfig.SetLockedTabletsSendMetrics(true);
        });

        const TActorId hiveActor = CreateTestBootstrapper(
            runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        THolder<TEvHive::TEvCreateTablet> ev(
            new TEvHive::TEvCreateTablet(testerTablet, 0, tabletType, BINDED_CHANNELS));
        const ui64 tabletId = SendCreateTestTablet(
            runtime, hiveTablet, testerTablet, std::move(ev), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0);

        TActorId owner = runtime.AllocateEdgeActor(1);
        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1,
                                NKikimrProto::OK, owner, 60000);
        MakeSureTabletIsDown(runtime, tabletId, 0);

        bool blockStopResponse = true;
        TVector<THolder<IEventHandle>> blockedEvents;
        auto prevObserver = runtime.SetObserverFunc(
            [&](TAutoPtr<IEventHandle>& ev) {
                if (blockStopResponse &&
                    ev->GetTypeRewrite() == TEvLocal::TEvTabletStatus::EventType) {
                    blockedEvents.emplace_back(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            });

        {
            auto syncEvent = MakeLocalTabletReport(ELocalTabletReport::OnlineTablets, tabletId, 1);

            TActorId sender = runtime.AllocateEdgeActor(0);
            runtime.SendToPipe(hiveTablet, sender, syncEvent.Release(), 0,
                            GetPipeConfigWithRetries());

            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::TEvCommit::EventType, 1);
            runtime.DispatchEvents(options);
        }

        blockStopResponse = false;
        runtime.SetObserverFunc(prevObserver);

        RebootTablet(runtime, hiveTablet, runtime.AllocateEdgeActor(0));

        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        SendLockTabletExecution(runtime, hiveTablet, tabletId, 1,
                                NKikimrProto::OK, owner, 60000, true);

        TActorId sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvRequestHiveInfo(true));
        TAutoPtr<IEventHandle> handle;
        auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveInfo>(handle);
        for (const NKikimrHive::TTabletInfo& tablet : response->Record.GetTablets()) {
            if (tabletId == tablet.GetTabletID()) {
                UNIT_ASSERT_EQUAL(
                    NKikimrHive::ETabletVolatileState::TABLET_VOLATILE_STATE_UNKNOWN,
                    tablet.GetVolatileState());
                break;
            }
        }
    }

    Y_UNIT_TEST(TestLockedTabletMetricsAfterConfigChange) {
        for (bool ownerHasLocal : {false, true}) {
            TTestBasicRuntime runtime(2, false);
            NKikimrConfig::THiveConfig hiveConfig;
            Setup(runtime, false, 1, [&](TAppPrepare& app) {
                app.HiveConfig.SetMetricsWindowSize(1);
                app.HiveConfig.SetLockedTabletsSendMetrics(false);
                hiveConfig = app.HiveConfig;
            });
            CreateLocal(runtime, 0);
            if (ownerHasLocal) {
                CreateLocal(runtime, 1);
            }
            const ui64 hiveTablet = MakeDefaultHiveID();
            const ui64 testerTablet = MakeTabletID(false, 1);
            const TActorId hiveActor = CreateTestBootstrapper(
                runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            runtime.EnableScheduleForActor(hiveActor);
            MakeSureTabletIsUp(runtime, hiveTablet, 0);
            const TActorId sender = runtime.AllocateEdgeActor(0);
            const TActorId owner = runtime.AllocateEdgeActor(1);

            const auto createTablet = [&](ui64 ownerIdx, bool externalBoot) {
                auto create = MakeHolder<TEvHive::TEvCreateTablet>(
                    testerTablet, ownerIdx, TTabletTypes::Dummy, BINDED_CHANNELS);
                create->Record.AddAllowedNodeIDs(runtime.GetNodeId(0));
                if (externalBoot) {
                    create->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
                }
                return SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(create), 0, !externalBoot);
            };
            const ui64 normalTablet = createTablet(0, false);
            const ui64 externalTablet = createTablet(1, true);
            const ui64 unlockedTablet = createTablet(2, false);
            for (ui64 tabletId : {normalTablet, externalTablet}) {
                SendLockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner, 60000);
                MakeSureTabletIsDown(runtime, tabletId, 0);
            }

            const auto checkAccounting = [&](bool enabled, ui32 normalCpu, ui32 externalCpu) {
                for (ui64 tabletId : {normalTablet, externalTablet}) {
                    const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
                    UNIT_ASSERT_EQUAL(info.GetVolatileState(), enabled
                        ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                        : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
                    UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), 0);
                    UNIT_ASSERT(info.HasLockedToActor());
                    UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(info.GetLockedToActor()), owner);
                }
                const auto unlockedInfo = GetHiveTabletInfo(runtime, hiveTablet, unlockedTablet, sender);
                UNIT_ASSERT_EQUAL(unlockedInfo.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_RUNNING);
                UNIT_ASSERT_VALUES_EQUAL(unlockedInfo.GetNodeID(), runtime.GetNodeId(0));
                UNIT_ASSERT(!unlockedInfo.HasLockedToActor());
                const ui32 lockedCpu = enabled ? normalCpu + externalCpu : 0;
                UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU), 50 + lockedCpu);

                auto request = MakeHolder<TEvHive::TEvRequestHiveNodeStats>();
                request->Record.SetReturnMetrics(true);
                runtime.SendToPipe(hiveTablet, sender, request.Release(), 0, GetPipeConfigWithRetries());
                TAutoPtr<IEventHandle> handle;
                auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveNodeStats>(handle);
                UNIT_ASSERT_VALUES_EQUAL(response->Record.NodeStatsSize(), ownerHasLocal ? 2 : 1);
                for (const auto& node : response->Record.GetNodeStats()) {
                    const ui32 expectedCpu = node.GetNodeId() == runtime.GetNodeId(0) ? 50 : lockedCpu;
                    UNIT_ASSERT_VALUES_EQUAL_C(node.GetMetrics().GetCPU(), expectedCpu, node.GetNodeId());
                }
            };

            ui32 normalCpu = 100;
            ui32 externalCpu = 200;
            SendTabletCpuMetrics(runtime, hiveTablet, unlockedTablet, 50, sender, 0);
            SendTabletCpuMetrics(runtime, hiveTablet, normalTablet, normalCpu, owner, 1);
            SendTabletCpuMetrics(runtime, hiveTablet, externalTablet, externalCpu, owner, 1);
            checkAccounting(false, normalCpu, externalCpu);

            ui32 stopRequests = 0;
            auto stopObserver = runtime.AddObserver<TEvLocal::TEvStopTablet>([&](const auto& ev) {
                const ui64 tabletId = ev->Get()->Record.GetTabletId();
                if (tabletId == normalTablet || tabletId == externalTablet) {
                    ++stopRequests;
                }
            });
            ui32 lostLocks = 0;
            auto lostObserver = runtime.AddObserver<TEvHive::TEvLockTabletExecutionLost>([&](const auto& ev) {
                const ui64 tabletId = ev->Get()->Record.GetTabletID();
                if (tabletId == normalTablet || tabletId == externalTablet) {
                    ++lostLocks;
                }
            });
            // Repeated values check idempotence; toggles apply without reboot or lock reconnect.
            for (bool enabled : {true, true, false, false, true}) {
                hiveConfig.SetLockedTabletsSendMetrics(enabled);
                ApplyHiveConfig(runtime, hiveTablet, sender, hiveConfig);

                // Previously received metrics must be added or removed immediately on config acknowledgement.
                checkAccounting(enabled, normalCpu, externalCpu);
                normalCpu += 100;
                externalCpu += 100;
                SendTabletCpuMetrics(runtime, hiveTablet, normalTablet, normalCpu, owner, 1);
                SendTabletCpuMetrics(runtime, hiveTablet, externalTablet, externalCpu, owner, 1);
                checkAccounting(enabled, normalCpu, externalCpu);
            }
            UNIT_ASSERT_VALUES_EQUAL(stopRequests, 0);
            UNIT_ASSERT_VALUES_EQUAL(lostLocks, 0);
        }
    }

    Y_UNIT_TEST(TestSeizeReplyRegistersLockedTabletOwnerWithoutLocal) {
        for (bool lockedTabletsSendMetrics : {false, true}) {
            TTestBasicRuntime runtime(2, false);
            NKikimrConfig::THiveConfig hiveConfig;
            Setup(runtime, false, 1, [&](TAppPrepare& app) {
                app.HiveConfig.SetMetricsWindowSize(1);
                app.HiveConfig.SetLockedTabletsSendMetrics(lockedTabletsSendMetrics);
                hiveConfig = app.HiveConfig;
            });
            CreateLocal(runtime, 0);
            const ui64 hiveTablet = MakeDefaultHiveID();
            const ui64 tabletId = MakeTabletID(false, 100500);
            const ui64 testerTablet = MakeTabletID(false, 1);
            const TActorId hiveActor = CreateTestBootstrapper(
                runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
            runtime.EnableScheduleForActor(hiveActor);
            MakeSureTabletIsUp(runtime, hiveTablet, 0);
            const TActorId sender = runtime.AllocateEdgeActor(0);
            const TActorId owner = runtime.AllocateEdgeActor(1);

            // Normal migration excludes locked tablets. Exercise the receiver's lock restoration directly.
            auto seize = MakeHolder<TEvHive::TEvSeizeTabletsReply>();
            auto* tablet = seize->Record.AddTablets();
            tablet->SetTabletID(tabletId);
            tablet->SetTabletType(TTabletTypes::Dummy);
            tablet->SetState(static_cast<ui32>(NHive::ETabletState::ReadyToWork));
            tablet->SetGeneration(1);
            tablet->SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
            tablet->MutableTabletOwner()->SetOwner(testerTablet);
            tablet->MutableTabletOwner()->SetOwnerIdx(0);
            tablet->MutableObjectDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
            tablet->MutableObjectDomain()->SetPathId(1);
            ActorIdToProto(owner, tablet->MutableLockedToActor());
            tablet->SetLockedReconnectTimeout(60000);
            tablet->MutableResourceUsage()->SetCPU(100);
            runtime.SendToPipe(hiveTablet, sender, seize.Release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto* release = runtime.GrabEdgeEventRethrow<TEvHive::TEvReleaseTablets>(handle);
            UNIT_ASSERT_VALUES_EQUAL(release->Record.GetNewOwnerID(), hiveTablet);
            UNIT_ASSERT_VALUES_EQUAL(release->Record.TabletIDsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(release->Record.GetTabletIDs(0), tabletId);

            const auto checkAccounting = [&](bool enabled, ui32 cpu) {
                const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
                UNIT_ASSERT_EQUAL(info.GetVolatileState(), enabled
                    ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                    : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
                UNIT_ASSERT_VALUES_EQUAL(info.GetNodeID(), 0);
                UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(info.GetLockedToActor()), owner);
                UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU), enabled ? cpu : 0);
            };
            const auto changeMetricsFlag = [&](bool enabled) {
                hiveConfig.SetLockedTabletsSendMetrics(enabled);
                ApplyHiveConfig(runtime, hiveTablet, sender, hiveConfig);
            };

            // The owner has not sent anything to Hive, so importing the lock must create its node.
            checkAccounting(lockedTabletsSendMetrics, 100);
            // Config changes enumerate node.LockedTablets and expose a missing registration.
            changeMetricsFlag(!lockedTabletsSendMetrics);
            checkAccounting(!lockedTabletsSendMetrics, 100);
            SendTabletCpuMetrics(runtime, hiveTablet, tabletId, 200, owner, 1);
            checkAccounting(!lockedTabletsSendMetrics, 200);
            changeMetricsFlag(true);
            checkAccounting(true, 200);

            SendUnlockTabletExecution(runtime, hiveTablet, tabletId, 1, NKikimrProto::OK, owner);
            VerifyLockTabletExecutionLost(runtime, tabletId, owner, NKikimrHive::LOCK_LOST_REASON_UNLOCKED);
            const auto info = GetHiveTabletInfo(runtime, hiveTablet, tabletId, sender);
            UNIT_ASSERT(!info.HasLockedToActor());
            UNIT_ASSERT_EQUAL(info.GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
            UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_METRICS_CPU), 0);
        }
    }

    class TResourceAccountingHive : public NHive::TTestHive {
        class TTxTestAction : public NTabletFlatExecutor::TTransactionBase<TResourceAccountingHive> {
            using TBase = NTabletFlatExecutor::TTransactionBase<TResourceAccountingHive>;
            THolder<NTabletFlatExecutor::ITransaction> Inner;
            const TActorId ReplyTo;
            const bool Retry;
            ui32 CompletedExecutions = 0;

        public:
            TTxTestAction(TResourceAccountingHive* hive, NTabletFlatExecutor::ITransaction* inner,
                          TActorId replyTo, bool retry)
                : TBase(hive)
                , Inner(inner)
                , ReplyTo(replyTo)
                , Retry(retry)
            {}

            bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
                if (!Inner->Execute(txc, ctx)) {
                    return false;
                }
                if (++CompletedExecutions == 1 && Retry) {
                    // Force a retry after all persisted metrics have been added to the sums.
                    txc.Reschedule();
                    return false;
                }
                return true;
            }

            void Complete(const TActorContext& ctx) override {
                Inner->Complete(ctx);
                ctx.Send(ReplyTo, new TEvents::TEvWakeup(CompletedExecutions));
            }
        };

        STATEFN(StateTestAction) {
            if (ev->GetTypeRewrite() == TEvents::TEvWakeup::EventType) {
                const bool retryLoad = ev->Get<TEvents::TEvWakeup>()->Tag != 0;
                auto* transaction = retryLoad ? CreateLoadEverything() : CreateProcessTabletMetrics();
                Execute(new TTxTestAction(this, transaction, ev->Sender, retryLoad));
            } else {
                NHive::THive::StateWork(ev);
            }
        }

        void RunTestAction(TTestActorRuntime& runtime, bool retryLoad) {
            Become(&TResourceAccountingHive::StateTestAction);
            const TActorId sender = runtime.AllocateEdgeActor();
            runtime.Send(new IEventHandle(SelfId(), sender, new TEvents::TEvWakeup(retryLoad)));
            TAutoPtr<IEventHandle> handle;
            auto* response = runtime.GrabEdgeEventRethrow<TEvents::TEvWakeup>(handle);
            UNIT_ASSERT_VALUES_EQUAL(response->Tag, retryLoad ? 2 : 1);
        }

    public:
        using TTestHive::TTestHive;

        void PersistMetrics(TTestActorRuntime& runtime) {
            RunTestAction(runtime, false);
        }

        void ReloadWithRetry(TTestActorRuntime& runtime) {
            RunTestAction(runtime, true);
        }

        void CheckResourceTotals() const {
            using namespace NHive;
            TResourceRawValues raw = {};
            TResourceNormalizedValues normalized = {};
            for (const auto& [_, node] : Nodes) {
                raw += node.ResourceValues;
                normalized += NormalizeRawValues(node.ResourceValues, node.ResourceMaximumValues);
            }
            UNIT_ASSERT(TotalRawResourceValues == raw);
            UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::CPU>(TotalNormalizedResourceValues), std::get<NMetrics::EResource::CPU>(normalized), 1e-12);
            UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::Memory>(TotalNormalizedResourceValues), std::get<NMetrics::EResource::Memory>(normalized), 1e-12);
            UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::Network>(TotalNormalizedResourceValues), std::get<NMetrics::EResource::Network>(normalized), 1e-12);
            UNIT_ASSERT_DOUBLES_EQUAL(std::get<NMetrics::EResource::Counter>(TotalNormalizedResourceValues), std::get<NMetrics::EResource::Counter>(normalized), 1e-12);
            UNIT_ASSERT_VALUES_EQUAL(TabletCounters->Simple()[COUNTER_METRICS_CPU].Get(), std::get<NMetrics::EResource::CPU>(raw));
            UNIT_ASSERT_VALUES_EQUAL(TabletCounters->Simple()[COUNTER_METRICS_MEMORY].Get(), std::get<NMetrics::EResource::Memory>(raw));
            UNIT_ASSERT_VALUES_EQUAL(TabletCounters->Simple()[COUNTER_METRICS_NETWORK].Get(), std::get<NMetrics::EResource::Network>(raw));
            UNIT_ASSERT_VALUES_EQUAL(TabletCounters->Simple()[COUNTER_METRICS_COUNTER].Get(), std::get<NMetrics::EResource::Counter>(raw));
        }
    };

    struct TLockedTabletAccountingTest {
        TTestBasicRuntime Runtime{2, false};
        NKikimrConfig::THiveConfig Config;
        TResourceAccountingHive* Hive = nullptr;
        const ui64 HiveTablet = MakeDefaultHiveID();
        const ui64 TesterTablet = MakeTabletID(false, 1);
        TActorId Sender;
        TActorId Owner;
        ui64 TabletId = 0;

        explicit TLockedTabletAccountingTest(bool metricsEnabled = true) {
            Setup(Runtime, false, 1, [&](TAppPrepare& app) {
                app.HiveConfig.SetMetricsWindowSize(1);
                app.HiveConfig.SetLockedTabletsSendMetrics(metricsEnabled);
                app.HiveConfig.SetResourceChangeReactionPeriod(TDuration::Max().Seconds());
                Config = app.HiveConfig;
            });
            CreateLocal(Runtime, 0);
            const auto bootstrapper = CreateTestBootstrapper(
                Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive),
                [&](const TActorId& actor, TTabletStorageInfo* info) -> IActor* {
                    Hive = new TResourceAccountingHive(info, actor);
                    return Hive;
                });
            Runtime.EnableScheduleForActor(bootstrapper);
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            Sender = Runtime.AllocateEdgeActor(0);
            Owner = Runtime.AllocateEdgeActor(1);
            auto create = MakeHolder<TEvHive::TEvCreateTablet>(
                TesterTablet, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
            create->Record.SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
            TabletId = SendCreateTestTablet(Runtime, HiveTablet, TesterTablet, std::move(create), 0, false);
            Runtime.WaitFor("external tablet is ready", [&] {
                auto* tablet = Hive->FindTablet(TabletId);
                return tablet && tablet->State == NHive::ETabletState::ReadyToWork;
            });
            SendLockTabletExecution(Runtime, HiveTablet, TabletId, 1, NKikimrProto::OK, Owner, 60000);
        }

        void SendMetrics(ui32 cpu) {
            SendTabletCpuMetrics(Runtime, HiveTablet, TabletId, cpu, Owner, 1);
        }

        void ChangeMetricsFlag(bool enabled) {
            Config.SetLockedTabletsSendMetrics(enabled);
            ApplyHiveConfig(Runtime, HiveTablet, Sender, Config);
        }

        void CheckCPU(ui32 cpu) {
            UNIT_ASSERT_VALUES_EQUAL(GetSimpleCounter(Runtime, HiveTablet, NHive::COUNTER_METRICS_CPU), cpu);
            Hive->CheckResourceTotals();
        }
    };

    Y_UNIT_TEST(TestMonLandingEmptyHive) {
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, false, 1);
        const ui64 hiveTablet = MakeDefaultHiveID();
        const TActorId sender = runtime.AllocateEdgeActor();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        MakeSureTabletIsUp(runtime, hiveTablet, 0);

        runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo("/app?"), 0, GetPipeConfigWithRetries());
        const auto html = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(sender)->Get()->Html;
        UNIT_ASSERT_STRING_CONTAINS(html, "id='runningTablets'>0</td>");

        runtime.SendToPipe(hiveTablet, sender, new NMon::TEvRemoteHttpInfo("/app?page=LandingData&nodes=1"),
            0, GetPipeConfigWithRetries());
        const auto response = runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(sender);
        NJson::TJsonValue json;
        UNIT_ASSERT(NJson::ReadJsonTree(response->Get()->Json, &json));
        UNIT_ASSERT_VALUES_EQUAL(json["TotalTablets"].GetUIntegerSafe(), 0);
        UNIT_ASSERT_VALUES_EQUAL(json["RunningTablets"].GetUIntegerSafe(), 0);
        UNIT_ASSERT(json["Nodes"].IsArray());
        UNIT_ASSERT(json["Nodes"].GetArraySafe().empty());
    }

    Y_UNIT_TEST(TestMonLandingCountsLockedTablet) {
        for (bool metricsEnabled : {false, true}) {
            TLockedTabletAccountingTest test(metricsEnabled);
            auto checkCounts = [&] {
                test.Runtime.SendToPipe(test.HiveTablet, test.Sender, new NMon::TEvRemoteHttpInfo("/app?"),
                    0, GetPipeConfigWithRetries());
                const auto html = test.Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(test.Sender)->Get()->Html;
                UNIT_ASSERT_STRING_CONTAINS(html, "id='runningTablets'>1</td>");

                test.Runtime.SendToPipe(test.HiveTablet, test.Sender,
                    new NMon::TEvRemoteHttpInfo("/app?page=LandingData&nodes=1"), 0, GetPipeConfigWithRetries());
                const auto response = test.Runtime.GrabEdgeEventRethrow<NMon::TEvRemoteJsonInfoRes>(test.Sender);
                NJson::TJsonValue json;
                UNIT_ASSERT(NJson::ReadJsonTree(response->Get()->Json, &json));
                UNIT_ASSERT_VALUES_EQUAL(json["TotalTablets"].GetUIntegerSafe(), 1);
                UNIT_ASSERT_VALUES_EQUAL(json["RunningTablets"].GetUIntegerSafe(), 1);
            };
            checkCounts();
            test.SendMetrics(100);
            checkCounts();
            RebootTablet(test.Runtime, test.HiveTablet, test.Sender);
            MakeSureTabletIsUp(test.Runtime, test.HiveTablet, 0);
            checkCounts();
        }
    }

    Y_UNIT_TEST(TestDeletingLockedTabletMetricsAfterHiveRestart) {
        TLockedTabletAccountingTest test;
        test.SendMetrics(100);
        test.CheckCPU(100);
        test.Hive->PersistMetrics(test.Runtime); // Persist the metrics before deletion.
        TBlockEvents<TEvTabletBase::TEvDeleteTabletResult> blockDelete(test.Runtime);
        SendDeleteTestTablet(test.Runtime, test.HiveTablet,
            MakeHolder<TEvHive::TEvDeleteTablet>(test.TesterTablet, 0, 0));
        test.Runtime.WaitFor("storage deletion is waiting for completion", [&] { return !blockDelete.empty(); });
        test.CheckCPU(0);

        RebootTablet(test.Runtime, test.HiveTablet, test.Sender);
        MakeSureTabletIsUp(test.Runtime, test.HiveTablet, 0);
        const auto checkDeleting = [&] {
            auto* tablet = test.Hive->FindTabletEvenInDeleting(test.TabletId);
            UNIT_ASSERT(tablet);
            UNIT_ASSERT(tablet->IsDeleting());
            UNIT_ASSERT_EQUAL(tablet->GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
            UNIT_ASSERT(tablet->Node == nullptr);
            UNIT_ASSERT_VALUES_EQUAL(tablet->GetResourceValues().CPU, 100);
            test.CheckCPU(0);
        };
        checkDeleting();
        for (bool enabled : {false, true}) {
            test.ChangeMetricsFlag(enabled);
            checkDeleting();
        }
    }

    Y_UNIT_TEST(TestLockedTabletResourceTotalsAfterLoadRetry) {
        TLockedTabletAccountingTest test;
        test.SendMetrics(100);
        test.Hive->PersistMetrics(test.Runtime);
        test.CheckCPU(100);
        TBlockEvents<TEvLocal::TEvSyncTablets> blockSync(test.Runtime);
        test.Hive->ReloadWithRetry(test.Runtime);
        test.CheckCPU(100);
        auto* tablet = test.Hive->FindTablet(test.TabletId);
        UNIT_ASSERT(tablet);
        UNIT_ASSERT_EQUAL(tablet->GetVolatileState(), NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN);
        UNIT_ASSERT_VALUES_EQUAL(tablet->LockedToActor, test.Owner);
        SendUnlockTabletExecution(test.Runtime, test.HiveTablet, test.TabletId, 1, NKikimrProto::OK, test.Owner);
        VerifyLockTabletExecutionLost(test.Runtime, test.TabletId, test.Owner, NKikimrHive::LOCK_LOST_REASON_UNLOCKED);
        test.CheckCPU(0);
    }

    Y_UNIT_TEST(TestLockedTabletMetricsAfterOwnerLocalRegistration) {
        for (bool metricsEnabled : {false, true}) {
            TLockedTabletAccountingTest test(metricsEnabled);
            test.SendMetrics(100);
            test.CheckCPU(metricsEnabled ? 100 : 0);
            bool ownerSynced = false;
            auto observer = test.Runtime.AddObserver<TEvLocal::TEvSyncTablets>([&](auto& ev) {
                if (ev->Sender.NodeId() == test.Owner.NodeId()) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.OnlineTabletsSize(), 0);
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->Record.InbootTabletsSize(), 0);
                    ownerSynced = true;
                }
            });
            CreateLocal(test.Runtime, 1);
            test.Runtime.WaitFor("the lock owner's new Local has synchronized", [&] { return ownerSynced; });
            test.CheckCPU(metricsEnabled ? 100 : 0);
            auto* tablet = test.Hive->FindTablet(test.TabletId);
            UNIT_ASSERT(tablet);
            UNIT_ASSERT_VALUES_EQUAL(tablet->LockedToActor, test.Owner);
            UNIT_ASSERT_EQUAL(tablet->GetVolatileState(), metricsEnabled
                ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
            UNIT_ASSERT_VALUES_EQUAL(tablet->NodeId, 0);
            if (metricsEnabled) {
                UNIT_ASSERT(tablet->Node == test.Hive->FindNode(test.Owner.NodeId()));
            } else {
                UNIT_ASSERT(tablet->Node == nullptr);
            }
            test.SendMetrics(200);
            test.CheckCPU(metricsEnabled ? 200 : 0);
            SendUnlockTabletExecution(test.Runtime, test.HiveTablet, test.TabletId, 1, NKikimrProto::OK, test.Owner);
            VerifyLockTabletExecutionLost(test.Runtime, test.TabletId, test.Owner, NKikimrHive::LOCK_LOST_REASON_UNLOCKED);
            test.CheckCPU(0);
        }
    }

    struct TSeizedLockedTabletTest {
        using TReconnectTimeout = NHive::TEvPrivate::TEvUnlockTabletReconnectTimeout;
        static constexpr ui64 RECONNECT_TIMEOUT_MS = 60000;

        class THive : public TResourceAccountingHive {
        public:
            using TResourceAccountingHive::TResourceAccountingHive;

            bool IsNodeConnected(ui32 nodeId) const {
                return ConnectedNodes.contains(nodeId);
            }
        };

        TTestBasicRuntime Runtime{3, false};
        THive* Hive = nullptr;
        const ui64 HiveTablet = MakeDefaultHiveID();
        const ui64 TabletId = MakeTabletID(false, 100500);
        const bool MetricsEnabled;
        TActorId Sender;
        TActorId Owner;

        explicit TSeizedLockedTabletTest(bool metricsEnabled)
            : MetricsEnabled(metricsEnabled)
        {
            Setup(Runtime, false, 1, [&](TAppPrepare& app) {
                app.HiveConfig.SetMetricsWindowSize(1);
                app.HiveConfig.SetLockedTabletsSendMetrics(metricsEnabled);
                app.HiveConfig.SetResourceChangeReactionPeriod(TDuration::Max().Seconds());
            });
            CreateLocal(Runtime, 0);
            const auto bootstrapper = CreateTestBootstrapper(
                Runtime, CreateTestTabletInfo(HiveTablet, TTabletTypes::Hive),
                [&](const TActorId& actor, TTabletStorageInfo* info) -> IActor* {
                    Hive = new THive(info, actor);
                    return Hive;
                });
            Runtime.EnableScheduleForActor(bootstrapper);
            MakeSureTabletIsUp(Runtime, HiveTablet, 0);
            UNIT_ASSERT_C(Runtime.IsScheduleForActorEnabled(Hive->SelfId()), "Hive actor scheduling is disabled");
            Sender = Runtime.AllocateEdgeActor(0);
            Owner = Runtime.AllocateEdgeActor(1);
        }

        void Import(const TActorId& owner, ui32 cpu, std::function<void(NKikimrHive::TTabletInfo&)> configure = {}) {
            // The normal producer excludes locked tablets; exercise the receiver directly.
            auto seize = MakeHolder<TEvHive::TEvSeizeTabletsReply>();
            auto* tablet = seize->Record.AddTablets();
            tablet->SetTabletID(TabletId);
            tablet->SetTabletType(TTabletTypes::Dummy);
            tablet->SetState(static_cast<ui32>(NHive::ETabletState::ReadyToWork));
            tablet->SetGeneration(1);
            tablet->SetTabletBootMode(NKikimrHive::TABLET_BOOT_MODE_EXTERNAL);
            tablet->MutableTabletOwner()->SetOwner(MakeTabletID(false, 1));
            tablet->MutableTabletOwner()->SetOwnerIdx(0);
            tablet->MutableObjectDomain()->SetSchemeShard(TTestTxConfig::SchemeShard);
            tablet->MutableObjectDomain()->SetPathId(1);
            ActorIdToProto(owner, tablet->MutableLockedToActor());
            tablet->SetLockedReconnectTimeout(RECONNECT_TIMEOUT_MS);
            tablet->MutableResourceUsage()->SetCPU(cpu);
            tablet->MutableResourceUsage()->SetMemory(cpu * 10);
            tablet->MutableResourceUsage()->SetNetwork(cpu * 100);
            if (configure) {
                configure(*tablet);
            }
            Runtime.SendToPipe(HiveTablet, Sender, seize.Release(), 0, GetPipeConfigWithRetries());
            auto release = Runtime.GrabEdgeEventRethrow<TEvHive::TEvReleaseTablets>(Sender, TDuration::Seconds(10));
            UNIT_ASSERT_C(release, "No release request after importing lock for " << owner);
            UNIT_ASSERT_VALUES_EQUAL(release->Get()->Record.GetNewOwnerID(), HiveTablet);
            UNIT_ASSERT_VALUES_EQUAL(release->Get()->Record.TabletIDsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(release->Get()->Record.GetTabletIDs(0), TabletId);
        }

        void CheckAccounting(const TActorId& owner, ui32 cpu) {
            const ui32 accountedCpu = MetricsEnabled && owner ? cpu : 0;
            Runtime.SendToPipe(HiveTablet, Sender, new TEvTablet::TEvGetCounters);
            auto counters = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvGetCountersResponse>(Sender, TDuration::Seconds(10));
            UNIT_ASSERT_C(counters, "No counters response");
            UNIT_ASSERT_VALUES_EQUAL(counters->Get()->Record.GetTabletCounters().GetAppCounters()
                .GetSimpleCounters(NHive::COUNTER_METRICS_CPU).GetValue(), accountedCpu);
            auto* tablet = Hive->FindTablet(TabletId);
            UNIT_ASSERT(tablet);
            UNIT_ASSERT_VALUES_EQUAL(tablet->LockedToActor, owner);
            UNIT_ASSERT_VALUES_EQUAL(tablet->NodeId, 0);
            UNIT_ASSERT_EQUAL(tablet->GetVolatileState(), MetricsEnabled && owner
                ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
            UNIT_ASSERT(tablet->Node == (MetricsEnabled && owner ? Hive->FindNode(owner.NodeId()) : nullptr));
            for (ui32 index = 0; index < Runtime.GetNodeCount(); ++index) {
                const auto* node = Hive->FindNode(Runtime.GetNodeId(index));
                if (!node) {
                    UNIT_ASSERT_VALUES_UNEQUAL(Runtime.GetNodeId(index), owner.NodeId());
                    continue;
                }
                const ui32 expectedCpu = node->Id == owner.NodeId() ? accountedCpu : 0;
                UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::CPU>(node->ResourceValues), expectedCpu);
                UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::Memory>(node->ResourceValues), expectedCpu * 10);
                UNIT_ASSERT_VALUES_EQUAL(std::get<NMetrics::EResource::Network>(node->ResourceValues), expectedCpu * 100);
                UNIT_ASSERT_VALUES_EQUAL(node->LockedTablets.count(tablet), node->Id == owner.NodeId() ? 1 : 0);
                for (const auto& [state, tablets] : node->Tablets) {
                    const bool expected = MetricsEnabled && node->Id == owner.NodeId()
                        && state == NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN;
                    UNIT_ASSERT_VALUES_EQUAL(tablets.count(tablet), expected ? 1 : 0);
                }
            }
            Hive->CheckResourceTotals();
        }

        void WaitForReconnectTimeout(ui64 seqNo) {
            bool delivered = false;
            auto observer = Runtime.AddObserver<TReconnectTimeout>([&](auto& ev) {
                // Private event IDs can coincide across actors; check the recipient before reading the payload.
                if (ev->GetRecipientRewrite() == Hive->SelfId()
                        && ev->Get()->TabletId == TabletId && ev->Get()->SeqNo == seqNo) {
                    UNIT_ASSERT_EQUAL(ev->Get()->Reason, NKikimrHive::LOCK_LOST_REASON_NODE_DISCONNECTED);
                    delivered = true;
                }
            });
            // Advance the clock, then let the runtime deliver the queued timer normally.
            Runtime.AdvanceCurrentTime(TDuration::MilliSeconds(RECONNECT_TIMEOUT_MS));
            Runtime.WaitFor(TStringBuilder() << "reconnect timeout " << seqNo,
                [&] { return delivered; }, TDuration::Seconds(10));
        }

        ui64 DisconnectOwner(const TActorId& owner) {
            UNIT_ASSERT_VALUES_EQUAL(Hive->FindTablet(TabletId)->PendingUnlockSeqNo, 0);
            Runtime.WaitFor(TStringBuilder() << "subscribe to owner " << owner, [&] {
                return Hive->IsNodeConnected(owner.NodeId());
            }, TDuration::Seconds(10));
            UNIT_ASSERT(!Hive->FindNode(owner.NodeId())->Local);
            const ui32 ownerIndex = owner.NodeId() - Runtime.GetFirstNodeId();
            Runtime.Send(new IEventHandle(Runtime.GetInterconnectProxy(0, ownerIndex), Sender,
                new TEvInterconnect::TEvDisconnect()), 0);
            Runtime.WaitFor(TStringBuilder() << "disconnect owner and schedule timeout for " << owner, [&] {
                return Hive->FindTablet(TabletId)->PendingUnlockSeqNo != 0
                    && Hive->FindNode(owner.NodeId())->IsDisconnected()
                    && !Hive->IsNodeConnected(owner.NodeId());
            }, TDuration::Seconds(10));
            return Hive->FindTablet(TabletId)->PendingUnlockSeqNo;
        }

        void VerifyLockLost(const TActorId& owner, NKikimrHive::ELockLostReason reason) {
            auto lost = Runtime.GrabEdgeEventRethrow<TEvHive::TEvLockTabletExecutionLost>(owner, TDuration::Seconds(10));
            UNIT_ASSERT_C(lost, "No lock lost notification for " << owner);
            UNIT_ASSERT_VALUES_EQUAL(lost->Get()->Record.GetTabletID(), TabletId);
            UNIT_ASSERT_EQUAL(lost->Get()->Record.GetReason(), reason);
        }

        void ReconnectOwner(const TActorId& owner, NKikimrProto::EReplyStatus expectedStatus) {
            const ui32 ownerIndex = owner.NodeId() - Runtime.GetFirstNodeId();
            const TActorId sender = Runtime.AllocateEdgeActor(ownerIndex);
            auto request = MakeHolder<TEvHive::TEvLockTabletExecution>(TabletId);
            ActorIdToProto(owner, request->Record.MutableOwnerActor());
            request->Record.SetReconnect(true);
            request->Record.SetMaxReconnectTimeout(RECONNECT_TIMEOUT_MS);
            Runtime.SendToPipe(HiveTablet, sender, request.Release(), ownerIndex, GetPipeConfigWithRetries());
            auto response = Runtime.GrabEdgeEventRethrow<TEvHive::TEvLockTabletExecutionResult>(sender, TDuration::Seconds(10));
            UNIT_ASSERT_C(response, "No reconnect response for " << owner);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetTabletID(), TabletId);
            UNIT_ASSERT_EQUAL(response->Get()->Record.GetStatus(), expectedStatus);
        }
    };

    Y_UNIT_TEST(TestPacedInitialBootKeepsChildStateOnRepeatedTransfer) {
        for (bool pending : {true, false}) {
            TSeizedLockedTabletTest test(false);
            test.Import(test.Owner, 100, [pending](NKikimrHive::TTabletInfo& info) {
                info.SetInitialBootPending(pending);
            });
            const auto* tablet = test.Hive->FindTablet(test.TabletId);
            UNIT_ASSERT(tablet);
            UNIT_ASSERT_EQUAL(tablet->InitialBootPending, pending);

            test.Import(test.Owner, 200, [pending](NKikimrHive::TTabletInfo& info) {
                // Old parents omit the field. A delayed transfer may still have the original pending flag.
                if (!pending) {
                    info.SetInitialBootPending(true);
                }
            });
            UNIT_ASSERT_EQUAL(tablet->InitialBootPending, pending);
        }
    }

    Y_UNIT_TEST(TestRepeatedSeizeReplyKeepsFollowerIdentity) {
        TSeizedLockedTabletTest test(false);
        const auto addFollower = [&](NKikimrHive::TTabletInfo& info) {
            auto* group = info.AddFollowerGroups();
            group->SetFollowerCount(1);
            group->AddAllowedNodeIDs(test.Runtime.GetNodeId(0));
        };
        test.Import(test.Owner, 100, addFollower);
        const auto* tablet = test.Hive->FindTablet(test.TabletId);
        UNIT_ASSERT(tablet);
        UNIT_ASSERT_VALUES_EQUAL(tablet->FollowerGroups.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablet->Followers.size(), 1);
        const auto group = tablet->FollowerGroups.front().Id;
        const auto follower = tablet->Followers.front().Id;

        test.Import(test.Owner, 200, addFollower);
        UNIT_ASSERT_VALUES_EQUAL(tablet->FollowerGroups.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablet->Followers.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablet->FollowerGroups.front().Id, group);
        UNIT_ASSERT_VALUES_EQUAL(tablet->Followers.front().Id, follower);
        test.CheckAccounting(test.Owner, 200);
    }

    Y_UNIT_TEST(TestLegacySeizeReplayKeepsPlacementInChild) {
        TSeizedLockedTabletTest test(false);
        const auto allowed = test.Runtime.GetNodeId(0);
        const auto addOtherDomain = [](NKikimrHive::TTabletInfo& info) {
            auto* domain = info.AddAllowedDomains();
            *domain = info.GetObjectDomain();
            domain->SetPathId(2);
        };
        test.Import(test.Owner, 100, [&](NKikimrHive::TTabletInfo& info) {
            info.AddAllowedNodes(allowed);
            *info.AddAllowedDomains() = info.GetObjectDomain();
            addOtherDomain(info);
            info.SetBalancerPolicy(NKikimrHive::POLICY_IGNORE);
            info.MutableAllowedDataCenters()->AddDataCenter("west");
            info.MutableDataCentersPreference()->AddDataCentersGroups()->AddDataCenter("west");
            info.MutablePlacementCategory()->SetTabletCategoryID(42);
        });
        // Older parents omit placement settings and remove the object domain from the allowlist.
        test.Import(test.Owner, 200, addOtherDomain);
        const auto* tablet = test.Hive->FindTablet(test.TabletId);
        UNIT_ASSERT(tablet);
        UNIT_ASSERT_VALUES_EQUAL(tablet->NodeFilter.AllowedNodes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablet->NodeFilter.AllowedNodes.front(), allowed);
        UNIT_ASSERT_VALUES_EQUAL(tablet->NodeFilter.AllowedDomains.size(), 2);
        UNIT_ASSERT_EQUAL(tablet->NodeFilter.AllowedDomains.front(), tablet->ObjectDomain);
        UNIT_ASSERT_EQUAL(tablet->BalancerPolicy, NKikimrHive::POLICY_IGNORE);
        UNIT_ASSERT_VALUES_EQUAL(tablet->NodeFilter.AllowedDataCenters.DataCenterSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablet->DataCentersPreference.DataCentersGroupsSize(), 1);
        UNIT_ASSERT(tablet->Category);
        UNIT_ASSERT_VALUES_EQUAL(tablet->Category->Id, 42);
        test.CheckAccounting(test.Owner, 200);
    }

    Y_UNIT_TEST(TestBatchReplayWaitsForReleaseByParent) {
        TSeizedLockedTabletTest test(false);
        test.Runtime.GetAppData(0).FeatureFlags.SetEnablePacedBackupExport(true);
        test.Import(test.Owner, 100);
        // The sender received ReleaseTablets but has not acknowledged it yet.
        const ui64 owner = MakeTabletID(false, 1);
        auto replay = MakeHolder<TEvHive::TEvCreateTablet>(owner, 0, TTabletTypes::Dummy, BINDED_CHANNELS);
        replay->Record.SetCount(1);
        test.Runtime.SendToPipe(test.HiveTablet, test.Sender, replay.Release(), 0, GetPipeConfigWithRetries());
        const auto reply = test.Runtime.GrabEdgeEventRethrow<TEvHive::TEvCreateTabletReply>(test.Sender);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.ResultsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Record.GetResults(0).GetStatus(), NKikimrProto::TRYLATER);
    }

    Y_UNIT_TEST(TestRepeatedSeizeReplyUpdatesLockedTabletMetrics) {
        for (bool metricsEnabled : {false, true}) {
            TSeizedLockedTabletTest test(metricsEnabled);
            for (ui32 cpu : {100, 200, 200}) {
                test.Import(test.Owner, cpu);
                test.CheckAccounting(test.Owner, cpu);
                UNIT_ASSERT_VALUES_EQUAL(test.Hive->FindTablet(test.TabletId)->PendingUnlockSeqNo, 0);
            }
            // Transfer the lock while the old owner's resources are still accounted for.
            const TActorId newOwner = test.Runtime.AllocateEdgeActor(2);
            test.Import(newOwner, 300);
            test.CheckAccounting(newOwner, 300);
            SendUnlockTabletExecution(test.Runtime, test.HiveTablet, test.TabletId, 2, NKikimrProto::OK, newOwner);
            test.VerifyLockLost(newOwner, NKikimrHive::LOCK_LOST_REASON_UNLOCKED);
            test.CheckAccounting({}, 0);
        }
    }

    Y_UNIT_TEST(TestRepeatedSeizeReplyPreservesPendingUnlock) {
        for (bool metricsEnabled : {false, true}) {
            TSeizedLockedTabletTest test(metricsEnabled);
            test.Import(test.Owner, 100);
            const ui64 seqNo = test.DisconnectOwner(test.Owner);
            UNIT_ASSERT(seqNo != 0);
            test.Import(test.Owner, 200);
            test.CheckAccounting(test.Owner, 200);
            UNIT_ASSERT_VALUES_EQUAL(test.Hive->FindTablet(test.TabletId)->PendingUnlockSeqNo, seqNo);
            test.WaitForReconnectTimeout(seqNo);
            test.VerifyLockLost(test.Owner, NKikimrHive::LOCK_LOST_REASON_NODE_DISCONNECTED);
            test.CheckAccounting({}, 0);
        }
    }

    Y_UNIT_TEST(TestSeizeReplyOwnerChangeInvalidatesPendingUnlock) {
        for (bool metricsEnabled : {false, true}) {
            for (ui32 newOwnerIndex : {1, 2}) {
                TSeizedLockedTabletTest test(metricsEnabled);
                test.Import(test.Owner, 100);
                const ui64 oldSeqNo = test.DisconnectOwner(test.Owner);
                const TActorId newOwner = test.Runtime.AllocateEdgeActor(newOwnerIndex);
                test.Import(newOwner, 200);
                test.CheckAccounting(newOwner, 200);
                UNIT_ASSERT_VALUES_EQUAL(test.Hive->FindTablet(test.TabletId)->PendingUnlockSeqNo, 0);
                test.WaitForReconnectTimeout(oldSeqNo);
                test.CheckAccounting(newOwner, 200);

                // The old timeout cannot unlock the replacement owner; the new owner is watched too.
                const ui64 newSeqNo = test.DisconnectOwner(newOwner);
                UNIT_ASSERT_VALUES_UNEQUAL(newSeqNo, oldSeqNo);
                test.WaitForReconnectTimeout(newSeqNo);
                test.VerifyLockLost(newOwner, NKikimrHive::LOCK_LOST_REASON_NODE_DISCONNECTED);
                test.CheckAccounting({}, 0);
            }
        }
    }

    Y_UNIT_TEST(TestSeizeReplyWatchesLockedTabletOwnerWithoutLocal) {
        for (bool metricsEnabled : {false, true}) {
            for (bool reconnect : {false, true}) {
                TSeizedLockedTabletTest test(metricsEnabled);
                test.Import(test.Owner, 100);
                test.CheckAccounting(test.Owner, 100);
                // The owner has never sent a request to this Hive and has no Local.
                const ui64 oldSeqNo = test.DisconnectOwner(test.Owner);
                if (reconnect) {
                    test.ReconnectOwner(test.Owner, NKikimrProto::OK);
                    UNIT_ASSERT_VALUES_EQUAL(test.Hive->FindTablet(test.TabletId)->PendingUnlockSeqNo, 0);
                }
                test.WaitForReconnectTimeout(oldSeqNo);
                if (reconnect) {
                    test.CheckAccounting(test.Owner, 100);
                    const ui64 newSeqNo = test.DisconnectOwner(test.Owner);
                    UNIT_ASSERT_VALUES_UNEQUAL(newSeqNo, oldSeqNo);
                    test.WaitForReconnectTimeout(newSeqNo);
                }
                test.VerifyLockLost(test.Owner, NKikimrHive::LOCK_LOST_REASON_NODE_DISCONNECTED);
                test.CheckAccounting({}, 0);
                test.ReconnectOwner(test.Owner, NKikimrProto::ERROR);
            }
        }
    }

    Y_UNIT_TEST(TestLockedTabletStopsOutdatedLocalReportsAfterRestart) {
        for (bool metricsEnabled : {false, true}) {
            TLockedTabletAccountingTest test(metricsEnabled);
            test.SendMetrics(100);
            test.Hive->PersistMetrics(test.Runtime); // Persist metrics before rebooting.

            constexpr ui32 knownGeneration = 5;
            TBlockEvents<TEvLocal::TEvSyncTablets> blockSync(test.Runtime);
            auto query = MakeHolder<TEvTablet::TEvLocalMKQL>();
            // Reproduce legacy placement that recovery must clear before processing stale reports.
            query->Record.MutableProgram()->MutableProgram()->SetText(TStringBuilder()
                << "((let update (UpdateRow 'Tablet '('('ID (Uint64 '" << test.TabletId << ")))"
                << " '('('LeaderNode (Uint64 '" << test.Runtime.GetNodeId(0) << "))"
                << " '('KnownGeneration (Uint64 '" << knownGeneration << ")))))"
                << "(return (AsList update)))");
            test.Runtime.SendToPipe(test.HiveTablet, test.Sender, query.Release(), 0, GetPipeConfigWithRetries());
            auto response = test.Runtime.GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(test.Sender, TDuration::Seconds(10));
            UNIT_ASSERT(response);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrProto::OK,
                response->Get()->Record.ShortDebugString());

            RebootTablet(test.Runtime, test.HiveTablet, test.Sender);
            MakeSureTabletIsUp(test.Runtime, test.HiveTablet, 0);
            auto* tablet = test.Hive->FindTablet(test.TabletId);
            UNIT_ASSERT(tablet);
            const auto checkTablet = [&] {
                UNIT_ASSERT_VALUES_EQUAL(tablet->NodeId, 0);
                UNIT_ASSERT_VALUES_EQUAL(tablet->KnownGeneration, knownGeneration);
                UNIT_ASSERT_VALUES_EQUAL(tablet->LockedToActor, test.Owner);
                UNIT_ASSERT_EQUAL(tablet->GetVolatileState(), metricsEnabled
                    ? NKikimrHive::TABLET_VOLATILE_STATE_UNKNOWN
                    : NKikimrHive::TABLET_VOLATILE_STATE_STOPPED);
                UNIT_ASSERT(tablet->Node == (metricsEnabled ? test.Hive->FindNode(test.Owner.NodeId()) : nullptr));
                test.CheckCPU(metricsEnabled ? 100 : 0);
            };
            checkTablet();
            blockSync.Stop().Unblock();
            test.Runtime.WaitFor("reporting node is connected after Hive restart", [&] {
                auto* node = test.Hive->FindNode(test.Runtime.GetNodeId(0));
                return node && node->IsAlive();
            }, TDuration::Seconds(10));

            for (auto report : {ELocalTabletReport::OnlineTablets, ELocalTabletReport::InbootTablets,
                                ELocalTabletReport::StatusOk}) {
                auto event = MakeLocalTabletReport(report, test.TabletId, knownGeneration - 1);
                test.Runtime.SendToPipe(test.HiveTablet, test.Sender, event.Release(), 0, GetPipeConfigWithRetries());
                // The stop must go to the reporter, even though resources belong to a different node.
                auto stop = test.Runtime.GrabEdgeEventRethrow<TEvLocal::TEvStopTablet>(test.Sender, TDuration::Seconds(10));
                UNIT_ASSERT_C(stop, "No stop for stale report " << static_cast<ui32>(report) << ", metrics=" << metricsEnabled);
                UNIT_ASSERT_VALUES_EQUAL(stop->Get()->Record.GetTabletId(), test.TabletId);
                UNIT_ASSERT_VALUES_EQUAL(stop->Get()->Record.GetFollowerId(), 0);
                UNIT_ASSERT_VALUES_EQUAL(stop->Get()->Record.GetGeneration(), knownGeneration);
                checkTablet();
            }
        }
    }
}

Y_UNIT_TEST_SUITE(THeavyPerfTest) {
    Y_UNIT_TEST(TTestLoadEverything) {
        TTestBasicRuntime runtime(2, false);
        Setup(runtime, true);
        const ui64 hiveTablet = MakeDefaultHiveID();
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TActorId senderB = runtime.AllocateEdgeActor(0);
        runtime.SendToPipe(hiveTablet, senderB, new NHive::TEvPrivate::TEvGenerateTestData(), 0, GetPipeConfigWithRetries());
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::TEvCommit::EventType, 2);
            runtime.DispatchEvents(options);
        }

        runtime.Register(CreateTabletKiller(hiveTablet));

        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(NHive::TEvPrivate::EvBootTablets);
            runtime.DispatchEvents(options);
        }

    }
}

Y_UNIT_TEST_SUITE(TStorageBalanceTest) {
    static constexpr i64 DEFAULT_BIND_SIZE = 100'000'000;
    const std::vector<TString> STORAGE_POOLS = {"def1"};

    class TMockBSController {
    protected:
        std::unordered_map<TString, std::vector<NKikimrBlobStorage::TGroupMetrics::TGroupParameters>> GroupsByPool;
        std::unordered_map<ui32, std::pair<TString, size_t>> GroupIdToIdx;
        std::unordered_map<ui64, std::vector<ui32>> TabletToGroups;
        ui64 NoChangesCounter = 0;

        NKikimrBlobStorage::TGroupMetrics::TGroupParameters& FindGroup(ui32 groupId) {
            const auto& [pool, idx] = GroupIdToIdx[groupId];
            return GroupsByPool[pool][idx];
        }

        void UpdateSpace(const std::vector<ui32>& groups, i64 diff) {
            for (ui32 groupId : groups) {
                auto& group = FindGroup(groupId);
                group.SetAllocatedSize(group.GetAllocatedSize() + diff);
                auto* resources = group.MutableCurrentResources();
                resources->SetSpace(resources->GetSpace() + diff);
                resources->SetOccupancy(static_cast<double>(group.GetAllocatedSize()) / group.GetAssuredResources().GetSpace());
            }
        }

    public:
        void AddGroup(NKikimrBlobStorage::TGroupMetrics::TGroupParameters&& group) {
            NoChangesCounter = 0;
            const auto& name = group.GetStoragePoolName();
            auto& groups = GroupsByPool[name];
            GroupIdToIdx[group.GetGroupID()] = {name, groups.size()};
            groups.emplace_back(group);
            PrintState();
        }

        void OnBootTablet(const NKikimrTabletBase::TTabletStorageInfo& storageInfo) {
            NoChangesCounter = 0;
            auto tabletId = storageInfo.GetTabletID();
            auto it = TabletToGroups.find(tabletId);
            if (it != TabletToGroups.end()) {
                UpdateSpace(it->second, -DEFAULT_BIND_SIZE);
            }
            std::vector<ui32> channelGroups;
            for (const auto& channel : storageInfo.GetChannels()) {
                channelGroups.push_back(channel.GetHistory().rbegin()->GetGroupID());
            }
            UpdateSpace(channelGroups, +DEFAULT_BIND_SIZE);
            TabletToGroups.insert_or_assign(tabletId, channelGroups);
            PrintState();
        }

        NKikimrBlobStorage::TEvControllerSelectGroupsResult SelectGroups(const NKikimrBlobStorage::TEvControllerSelectGroups& request) {
            ++NoChangesCounter;
            NKikimrBlobStorage::TEvControllerSelectGroupsResult response;
            response.SetStatus(NKikimrProto::OK);
            for (const auto& gp : request.GetGroupParameters()) {
                const auto& name = gp.GetStoragePoolSpecifier().GetName();
                auto* matchingGroups = response.AddMatchingGroups();
                for (const auto& groupParams : GroupsByPool[name]) {
                    matchingGroups->MutableGroups()->Add()->CopyFrom(groupParams);
                }
            }
            PrintState();
            return response;
        }

        void PrintState() const {
            if (!ENABLE_DETAILED_HIVE_LOG) {
                return;
            }

            Cerr << "\033c";
            for (const auto& [pool, groups] : GroupsByPool) {
                Cerr << "[" << pool << "]" << Endl;
                for (const auto& group : groups) {
                    unsigned lineSize = std::min(std::round(group.GetAssuredResources().GetSpace() / DEFAULT_BIND_SIZE), 100.0);
                    unsigned taken = std::round(group.GetCurrentResources().GetOccupancy() * lineSize);
                    for (unsigned i = 0; i < lineSize; ++i) {
                        if (i < taken) {
                            Cerr << "*";
                        } else {
                            Cerr << "-";
                        }
                    }
                    Cerr << " (" << group.GetCurrentResources().GetOccupancy() << ")";
                    Cerr << Endl;
                }
                Cerr << Endl;
            }
        }

        auto GetObserver(TTestActorRuntime& runtime, TActorId edgeActor) {
            return [this, &runtime, edgeActor](TAutoPtr<IEventHandle>& ev) {
                switch (ev->GetTypeRewrite()) {
                    case TEvBlobStorage::EvControllerSelectGroups: {
                        const auto& record = ev->Get<TEvBlobStorage::TEvControllerSelectGroups>()->Record;
                        auto response = std::make_unique<TEvBlobStorage::TEvControllerSelectGroupsResult>();
                        response->Record.CopyFrom(SelectGroups(record));
                        runtime.Send(new IEventHandle(ev->Sender, edgeActor, response.release(), 0, ev->Cookie));
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                    case TEvLocal::EvBootTablet: {
                        const auto& info = ev->Get<TEvLocal::TEvBootTablet>()->Record.GetInfo();
                        OnBootTablet(info);
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }
                    case TEvHive::EvReassignTablet: {
                        auto& record = ev->Get<TEvHive::TEvReassignTablet>()->Record;
                        record.SetAsync(false);
                        return TTestActorRuntime::EEventAction::PROCESS;
                    }
                }
                return TTestActorRuntime::EEventAction::PROCESS;
            };
        }

        bool IsStable() const {
            return NoChangesCounter >= 5;
        }

        double GetOccupancyStDev(const TString& pool) {
            auto getOccupancy = [](auto&& g) {
                return g.GetCurrentResources().GetOccupancy();
            };
            return NTestSuiteTHiveTest::GetStDev(GroupsByPool[pool] | std::views::transform(getOccupancy));
        }
    };

    TChannelBind GetChannelBindForMock(const TString& storagePool) {
        TChannelBind bind;
        bind.SetStoragePoolName(storagePool);
        bind.SetSize(2 * DEFAULT_BIND_SIZE);
        return bind;
    }

    const TChannelsBindings BINDED_CHANNELS_FOR_MOCK(3, GetChannelBindForMock("def1"));

    Y_UNIT_TEST(TestScenario1) {
        TMockBSController bsc;
        ui32 groupId = 0x80000000;
        for (const auto& pool : STORAGE_POOLS) {
            NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
            group.SetGroupID(++groupId);
            group.SetStoragePoolName(pool);
            ui64 size = DEFAULT_BIND_SIZE * 300;
            group.MutableAssuredResources()->SetSpace(size);
            group.MutableAssuredResources()->SetOccupancy(0.0);
            bsc.AddGroup(std::move(group));
        }
        TTestBasicRuntime runtime(1, false);
        Setup(runtime, true, 8, [](TAppPrepare& app) {
            app.HiveConfig.SetMinPeriodBetweenReassign(0);
            app.HiveConfig.SetMinPeriodBetweenBalance(0);
            app.HiveConfig.SetStorageInfoRefreshFrequency(100);
            app.HiveConfig.SetMinStorageScatterToBalance(0.5);
        }, 1);
        TActorId actor = runtime.AllocateEdgeActor();
        runtime.SetObserverFunc(bsc.GetObserver(runtime, actor));
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (unsigned i = 0; i < 50; ++i) {
            ui64 tabletId = NTestSuiteTHiveTest::SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, i, tabletType, BINDED_CHANNELS_FOR_MOCK), 0, true);
            NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, tabletId, 0);
        }
        NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
        group.SetGroupID(++groupId);
        group.SetStoragePoolName("def1");
        ui64 size = DEFAULT_BIND_SIZE * 300;
        group.MutableAssuredResources()->SetSpace(size);
        group.MutableAssuredResources()->SetOccupancy(0.0);
        bsc.AddGroup(std::move(group));
        while (!bsc.IsStable()) {
            runtime.DispatchEvents({.CustomFinalCondition = [&bsc] { return bsc.IsStable(); }});
        }
        UNIT_ASSERT_LE(bsc.GetOccupancyStDev("def1"), 0.01);
    }

    Y_UNIT_TEST(TestScenario2) {
        TMockBSController bsc;
        ui32 groupId = 0x80000000;
        for (const auto& pool : STORAGE_POOLS) {
            for (unsigned i = 0; i < 10; ++i) {
                NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
                group.SetGroupID(++groupId);
                group.SetStoragePoolName(pool);
                ui64 size = DEFAULT_BIND_SIZE * 30;
                group.MutableAssuredResources()->SetSpace(size);
                group.MutableAssuredResources()->SetOccupancy(0.0);
                bsc.AddGroup(std::move(group));
            }
        }
        TTestBasicRuntime runtime(10, false);
        Setup(runtime, true, 13, [](TAppPrepare& app) {
            app.HiveConfig.SetMinPeriodBetweenReassign(0);
            app.HiveConfig.SetMinPeriodBetweenBalance(0);
            app.HiveConfig.SetStorageInfoRefreshFrequency(10);
            app.HiveConfig.SetMinStorageScatterToBalance(0.5);
        }, 1);
        TActorId actor = runtime.AllocateEdgeActor();
        runtime.SetObserverFunc(bsc.GetObserver(runtime, actor));
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (unsigned i = 0; i < 100; ++i) {
            ui64 tabletId = NTestSuiteTHiveTest::SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, i, tabletType, BINDED_CHANNELS_FOR_MOCK), 0, true);
            NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, tabletId, 0);
        }
        for (unsigned i = 0; i < 2; ++i) {
            NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
            group.SetGroupID(++groupId);
            group.SetStoragePoolName("def1");
            ui64 size = DEFAULT_BIND_SIZE * 10;
            group.MutableAssuredResources()->SetSpace(size);
            group.MutableAssuredResources()->SetOccupancy(0.0);
            bsc.AddGroup(std::move(group));
        }
        while (!bsc.IsStable()) {
            runtime.DispatchEvents({.CustomFinalCondition = [&bsc] { return bsc.IsStable(); }});
        }
        UNIT_ASSERT_LE(bsc.GetOccupancyStDev("def1"), 0.2);
    }

    Y_UNIT_TEST(TestScenario3) {
        TMockBSController bsc;
        ui32 groupId = 0x80000000;
        for (const auto& pool : STORAGE_POOLS) {
            for (unsigned i = 0; i < 1; ++i) {
                NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
                group.SetGroupID(++groupId);
                group.SetStoragePoolName(pool);
                ui64 size = DEFAULT_BIND_SIZE * 500;
                group.MutableAssuredResources()->SetSpace(size);
                group.MutableAssuredResources()->SetOccupancy(0.0);
                bsc.AddGroup(std::move(group));
            }
        }
        TTestBasicRuntime runtime(10, false);
        Setup(runtime, true, 13, [](TAppPrepare& app) {
            app.HiveConfig.SetMinPeriodBetweenReassign(0);
            app.HiveConfig.SetStorageInfoRefreshFrequency(10);
            app.HiveConfig.SetMinPeriodBetweenBalance(0);
            app.HiveConfig.SetMinStorageScatterToBalance(0.5);
        }, 1);
        TActorId actor = runtime.AllocateEdgeActor();
        runtime.SetObserverFunc(bsc.GetObserver(runtime, actor));
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, hiveTablet, 0);
        TTabletTypes::EType tabletType = TTabletTypes::Dummy;
        for (unsigned i = 0; i < 100; ++i) {
            ui64 tabletId = NTestSuiteTHiveTest::SendCreateTestTablet(runtime, hiveTablet, testerTablet, MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, i, tabletType, BINDED_CHANNELS_FOR_MOCK), 0, true);
            NTestSuiteTHiveTest::MakeSureTabletIsUp(runtime, tabletId, 0);
        }
        for (unsigned i = 0; i < 10; ++i) {
            NKikimrBlobStorage::TGroupMetrics::TGroupParameters group;
            group.SetGroupID(++groupId);
            group.SetStoragePoolName("def1");
            ui64 size = DEFAULT_BIND_SIZE * 500;
            group.MutableAssuredResources()->SetSpace(size);
            group.MutableAssuredResources()->SetOccupancy(0.0);
            bsc.AddGroup(std::move(group));
        }
        while (!bsc.IsStable()) {
            runtime.DispatchEvents({.CustomFinalCondition = [&bsc] { return bsc.IsStable(); }});
        }
        UNIT_ASSERT_LE(bsc.GetOccupancyStDev("def1"), 0.1);
    }
}

Y_UNIT_TEST_SUITE(TScaleRecommenderTest) {
    using namespace NTestSuiteTHiveTest;

    void ConfigureScaleRecommender(TTestBasicRuntime& runtime, ui64 hiveId, TSubDomainKey subdomainKey,
        ui32 targetCPUUtilization)
    {
        const auto sender = runtime.AllocateEdgeActor();

        auto request = std::make_unique<TEvHive::TEvConfigureScaleRecommender>();
        request->Record.MutableDomainKey()->SetSchemeShard(subdomainKey.GetSchemeShard());
        request->Record.MutableDomainKey()->SetPathId(subdomainKey.GetPathId());
        auto* policy = request->Record.MutablePolicies()->AddPolicies()->MutableTargetTrackingPolicy();
        policy->SetAverageCpuUtilizationPercent(targetCPUUtilization);

        runtime.SendToPipe(hiveId, sender, request.release());

        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvConfigureScaleRecommenderReply>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), NKikimrProto::OK);
    }

    void RefreshScaleRecommendation(TTestBasicRuntime& runtime, ui64 hiveId) {
        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveId, sender, new NHive::TEvPrivate::TEvRefreshScaleRecommendation());

        TDispatchOptions options;
        options.FinalEvents.emplace_back(NHive::TEvPrivate::EvRefreshScaleRecommendation);
        runtime.DispatchEvents(options);
    }

    void AssertScaleRecommendation(TTestBasicRuntime& runtime, ui64 hiveId, TSubDomainKey subdomainKey,
        NKikimrProto::EReplyStatus expectedStatus, ui32 expectedNodes = 0)
    {
        RefreshScaleRecommendation(runtime, hiveId);

        const auto sender = runtime.AllocateEdgeActor();
        runtime.SendToPipe(hiveId, sender, new TEvHive::TEvRequestScaleRecommendation(subdomainKey));

        TAutoPtr<IEventHandle> handle;
        const auto* response = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseScaleRecommendation>(handle);
        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetStatus(), expectedStatus);
        if (expectedNodes) {
            UNIT_ASSERT_VALUES_EQUAL(response->Record.GetRecommendedNodes(), expectedNodes);
        }
    }

    void SendUsage(TTestBasicRuntime& runtime, ui64 hiveId, ui64 nodeIdx, double cpuUsage) {
        const auto sender = runtime.AllocateEdgeActor(nodeIdx);

        auto ev = std::make_unique<TEvHive::TEvTabletMetrics>();
        ev->Record.SetTotalNodeCpuUsage(cpuUsage);
        runtime.SendToPipe(hiveId, sender, ev.release(), nodeIdx, GetPipeConfigWithRetries());

        TAutoPtr<IEventHandle> handle;
        runtime.GrabEdgeEvent<TEvLocal::TEvTabletMetricsAck>(handle);
    }

    std::pair<ui64,TSubDomainKey> SetupTest(TTestBasicRuntime& runtime, ui32 initialNodeCount) {
        Setup(runtime, true);

        // Setup hive
        const ui64 hiveTablet = MakeDefaultHiveID();
        const ui64 testerTablet = MakeTabletID(false, 1);
        const TActorId hiveActor = CreateTestBootstrapper(runtime, CreateTestTabletInfo(hiveTablet, TTabletTypes::Hive), &CreateDefaultHive);
        runtime.EnableScheduleForActor(hiveActor);
        CreateTestBootstrapper(runtime, CreateTestTabletInfo(TTestTxConfig::SchemeShard, TTabletTypes::SchemeShard), &CreateFlatTxSchemeShard);
        MakeSureTabletIsUp(runtime, hiveTablet, 0); // root hive good
        MakeSureTabletIsUp(runtime, TTestTxConfig::SchemeShard, 0); // root ss good

        TActorId sender = runtime.AllocateEdgeActor(0);
        InitSchemeRoot(runtime, sender);

        TSubDomainKey subdomainKey;

        // Create subdomain
        do {
            auto x = MakeHolder<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransaction>();
            auto* tran = x->Record.AddTransaction();
            tran->SetWorkingDir("/dc-1");
            tran->SetOperationType(NKikimrSchemeOp::ESchemeOpCreateSubDomain);
            auto* subd = tran->MutableSubDomain();
            subd->SetName("tenant1");
            runtime.SendToPipe(TTestTxConfig::SchemeShard, sender, x.Release());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NSchemeShard::TEvSchemeShard::TEvModifySchemeTransactionResult>(handle, TDuration::MilliSeconds(100));
            if (reply) {
                subdomainKey = TSubDomainKey(reply->Record.GetSchemeshardId(), reply->Record.GetPathId());
                UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), NKikimrScheme::EStatus::StatusAccepted);
                break;
            }
        } while (true);

        THolder<TEvHive::TEvCreateTablet> createHive = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 0, TTabletTypes::Hive, BINDED_CHANNELS);
        createHive->Record.AddAllowedDomains();
        createHive->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createHive->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 subHiveTablet = SendCreateTestTablet(runtime, hiveTablet, testerTablet, std::move(createHive), 0, false);

        runtime.SetObserverFunc([=](TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NSchemeShard::TEvSchemeShard::EvDescribeSchemeResult) {
                event->Get<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResult>()->MutableRecord()->
                MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetHive(subHiveTablet);
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        for (size_t i = 0; i < runtime.GetNodeCount(); ++i) {
            SendKillLocal(runtime, i);
        }

        ui32 nodesConnected = 0;
        auto observer = runtime.AddObserver<TEvLocal::TEvStatus>([&] (auto&&) { ++nodesConnected; });

        // Connect hive node
        CreateLocalForTenant(runtime, 0, "/dc-1/tenant1");
        MakeSureTabletIsUp(runtime, subHiveTablet, 0); // sub hive good

        THolder<TEvHive::TEvCreateTablet> createTablet = MakeHolder<TEvHive::TEvCreateTablet>(testerTablet, 1, TTabletTypes::Dummy, BINDED_CHANNELS);
        createTablet->Record.AddAllowedDomains();
        createTablet->Record.MutableAllowedDomains(0)->SetSchemeShard(subdomainKey.first);
        createTablet->Record.MutableAllowedDomains(0)->SetPathId(subdomainKey.second);
        ui64 tabletId = SendCreateTestTablet(runtime, subHiveTablet, testerTablet, std::move(createTablet), 0, true);
        MakeSureTabletIsUp(runtime, tabletId, 0); // dummy from sub hive also good

        // Connect all other nodes
        for (size_t i = 1; i < initialNodeCount; ++i) {
            CreateLocalForTenant(runtime, i, "/dc-1/tenant1");
        }

        runtime.WaitFor("nodes are connected to hives", [&] { return nodesConnected >= 2 * initialNodeCount; }); // each node connects to 2 hives

        return {subHiveTablet, subdomainKey};
    }

    void StartNode(TTestActorRuntime &runtime, ui32 nodeIndex) {
        CreateLocalForTenant(runtime, nodeIndex, "/dc-1/tenant1");
    }

    void StopNode(TTestActorRuntime &runtime, ui32 nodeIndex) {
        SendKillLocal(runtime, nodeIndex);
    }

    constexpr double LOW_CPU_USAGE = 0.3;
    constexpr double TARGET_CPU_USAGE = 0.6;
    constexpr double HIGH_CPU_USAGE = 0.95;

    Y_UNIT_TEST(BasicTest) {
        // Setup test runtime
        TTestBasicRuntime runtime(2, false);
        const auto& [subHiveTablet, subdomainKey] = SetupTest(runtime, 2);

        // Configure target CPU usage
        ConfigureScaleRecommender(runtime, subHiveTablet, subdomainKey, 60);

        // Set low CPU usage on nodes
        SendUsage(runtime, subHiveTablet, 0, LOW_CPU_USAGE);
        SendUsage(runtime, subHiveTablet, 1, LOW_CPU_USAGE);

        // Check scale in recommendation for low CPU usage
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::OK, 1);

        // Apply scale recommendation - stop one node
        StopNode(runtime, 1);

        // Set high CPU usage on node
        SendUsage(runtime, subHiveTablet, 0, HIGH_CPU_USAGE);

        // Check scale out recommendation for high CPU usage
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::OK, 2);
    }

    Y_UNIT_TEST(RollingRestart) {
        // Setup test runtime
        TTestBasicRuntime runtime(3, false);
        const auto& [subHiveTablet, subdomainKey] = SetupTest(runtime, 1);

        // Configure target CPU usage
        ConfigureScaleRecommender(runtime, subHiveTablet, subdomainKey, 60);

        // Set high CPU usage on node
        SendUsage(runtime, subHiveTablet, 0, HIGH_CPU_USAGE);

        // Recommended scale out: 1 -> 2
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::OK, 2);

        // Set target CPU usage on nodes
        SendUsage(runtime, subHiveTablet, 0, TARGET_CPU_USAGE);
        SendUsage(runtime, subHiveTablet, 1, TARGET_CPU_USAGE);

        // Start rolling restart node
        StartNode(runtime, 2);
        SendUsage(runtime, subHiveTablet, 2, LOW_CPU_USAGE);

        // No new scale recommended: 2 + 1 (rolling restart node) -> 2
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::OK, 2);

        // Stop rolling restart node
        StopNode(runtime, 2);

        // Set target CPU usage on nodes
        SendUsage(runtime, subHiveTablet, 0, TARGET_CPU_USAGE);
        SendUsage(runtime, subHiveTablet, 1, TARGET_CPU_USAGE);

        // No new scale recommended: 2 -> 2
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::OK, 2);
    }

    Y_UNIT_TEST(RollingRestartNoLastRecommendation) {
        // Setup test runtime
        TTestBasicRuntime runtime(3, false);
        const auto& [subHiveTablet, subdomainKey] = SetupTest(runtime, 2);

        // Configure target CPU usage
        ConfigureScaleRecommender(runtime, subHiveTablet, subdomainKey, 60);

        // Set target CPU usage on nodes
        SendUsage(runtime, subHiveTablet, 0, TARGET_CPU_USAGE);
        SendUsage(runtime, subHiveTablet, 1, TARGET_CPU_USAGE);

        // Start rolling restart node
        StartNode(runtime, 2);
        SendUsage(runtime, subHiveTablet, 2, LOW_CPU_USAGE);

        // No new scale recommended
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::NOTREADY);

        // Stop rolling restart node
        StopNode(runtime, 2);

        // Set target CPU usage on nodes
        SendUsage(runtime, subHiveTablet, 0, TARGET_CPU_USAGE);
        SendUsage(runtime, subHiveTablet, 1, TARGET_CPU_USAGE);

        // No new scale recommended
        AssertScaleRecommendation(runtime, subHiveTablet, subdomainKey, NKikimrProto::NOTREADY);
    }
}

}
