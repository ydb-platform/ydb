#include <ydb/core/base/tablet.h>
#include <ydb/core/protos/tx_proxy.pb.h>
#include <ydb/core/base/blobstorage_common.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/blobstorage/base/data_center_states.h>
#include <ydb/core/blobstorage/dsproxy/mock/dsproxy_mock.h>
#include <ydb/core/blobstorage/syncer/group_state.h>
#include <ydb/core/blobstorage/syncer/syncer.h>
#include <ydb/core/mind/bscontroller/bsc.h>
#include <ydb/core/mind/bscontroller/indir.h>
#include <ydb/core/mind/bscontroller/impl.h>
#include <ydb/core/mind/bscontroller/sys_view.h>
#include <ydb/core/mind/bscontroller/storage_stats_calculator.h>
#include <ydb/core/mind/bscontroller/types.h>
#include <ydb/core/mind/bscontroller/ut_helpers.h>
#include <ydb/core/protos/blob_depot_config.pb.h>
#include <ydb/core/protos/blobstorage_config.pb.h>
#include <ydb/core/protos/blobstorage_distributed_config.pb.h>
#include <ydb/core/protos/s3_settings.pb.h>
#include <ydb/core/sys_view/common/events.h>
#include <ydb/core/testlib/basics/helpers.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/testlib/helpers.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect.h>

#include <util/datetime/cputimer.h>
#include <util/generic/algorithm.h>
#include <util/generic/set.h>
#include <util/random/random.h>
#include <util/string/split.h>

#include <google/protobuf/text_format.h>

#include <algorithm>
#include <map>
#include <memory>
#include <optional>
#include <set>

using namespace NActors;
using namespace NKikimr;
using namespace NKikimr::NBsController;

class TInitialEventsFilter : TNonCopyable {
public:
    TTestActorRuntime::TEventFilter Prepare() {
        return [](TTestActorRuntimeBase& /*runtime*/, TAutoPtr<IEventHandle>& /*event*/) {
            return false;
        };
    }
};

struct TEnvironmentSetup {
    THolder<TTestBasicRuntime> Runtime;
    const ui32 NodeCount;
    const ui32 DataCenterCount;
    const ui32 Domain = 0;
    const ui64 TabletId = MakeBSControllerID();
    const TVector<ui64> TabletIds = {TabletId};
    const TDuration Timeout = TDuration::Seconds(30);
    const ui32 GroupId = 0;
    const ui32 NodeId = 0;
    ui64 NextHostConfigId = 1;
    TInitialEventsFilter InitialEventsFilter;

    using TNodeRecord = std::tuple<TString, i32, ui32>;
    using TPDiskDefinition = std::tuple<TString, NKikimrBlobStorage::EPDiskType, bool, bool, ui64>;
    using TPDiskRecord = std::tuple<ui32, TPDiskDefinition>;

    TSet<TPDiskRecord> ExpectedPDisks;

    TPDiskRecord ParsePDiskRecord(const NKikimrBlobStorage::TBaseConfig::TPDisk& pdisk) {
        return std::make_tuple(
            pdisk.GetNodeId(),
            std::make_tuple(
                pdisk.GetPath(),
                pdisk.GetType(),
                pdisk.GetSharedWithOs(),
                pdisk.GetReadCentric(),
                pdisk.GetKind()));
    }

    TSet<TPDiskRecord> ParsePDisks(const NKikimrBlobStorage::TBaseConfig& config) {
        TSet<TPDiskRecord> res;
        for (const NKikimrBlobStorage::TBaseConfig::TPDisk& pdisk : config.GetPDisk()) {
            res.insert(ParsePDiskRecord(pdisk));
        }
        return res;
    }

    TEnvironmentSetup(ui32 nodeCount, ui32 dataCenterCount)
        : NodeCount(nodeCount)
        , DataCenterCount(dataCenterCount)
    {
    }

    void Prepare(const TString& /*dispatchName*/, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
        outActiveZone = false;
        SetupRuntime(NodeCount, DataCenterCount);
        SetupLogging();
        SetupStorage();
        setup(*Runtime);
        SetupTablet();
    }

    TTestActorRuntime::TEventFilter PrepareInitialEventsFilter() {
        return InitialEventsFilter.Prepare();
    }

    NKikimrBlobStorage::TConfigResponse Invoke(const NKikimrBlobStorage::TConfigRequest& request, bool selfHeal = false,
            const THostRecordMap& hostRecords = {}) {
        const TActorId self = Runtime->AllocateEdgeActor();
        auto ev = MakeHolder<TEvBlobStorage::TEvControllerConfigRequest>();
        ev->Record.MutableRequest()->CopyFrom(request);
        ev->SelfHeal = selfHeal;
        if (hostRecords) {
            ev->EnforceHostRecords = hostRecords;
        }
        Runtime->SendToPipe(TabletId, self, ev.Release(), NodeId, GetPipeConfigWithRetries());
        auto response = Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerConfigResponse>(self);
        return response->Get()->Record.GetResponse();
    }

    TString RenderMonPage(const TString& query) {
        TActorId edge = Runtime->AllocateEdgeActor();
        Runtime->SendToPipe(TabletId, edge, new NMon::TEvRemoteHttpInfo(
            TStringBuilder() << "/app?TabletID=" << TabletId << "&" << query),
            NodeId, GetPipeConfigWithRetries());
        NMon::TEvRemoteHttpInfoRes::TPtr result = Runtime->GrabEdgeEventRethrow<NMon::TEvRemoteHttpInfoRes>(edge);
        return result->Get()->Html;
    }

    TString RenderInternalTables(const TString& query) {
        return RenderMonPage("page=InternalTables&" + query);
    }

    void RegisterNode() {
        for (ui32 i = 1; i <= NodeCount; ++i) {
            ui32 nodeIndex;
            for (nodeIndex = 0; nodeIndex < Runtime->GetNodeCount(); ++nodeIndex) {
                if (Runtime->GetNodeId(nodeIndex) == i) {
                    break;
                }
            }
            if (nodeIndex != Runtime->GetNodeCount()) {
                const TActorId self = Runtime->AllocateEdgeActor(nodeIndex);
                auto ev = MakeHolder<TEvBlobStorage::TEvControllerRegisterNode>(i, TVector<ui32>{}, TVector<ui32>{}, TVector<NPDisk::TDriveData>{});
                Runtime->SendToPipe(TabletId, self, ev.Release(), nodeIndex, GetPipeConfigWithRetries());
                auto response = Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(self);
            }
        }
    }

    NKikimrBlobStorage::TDefineStoragePool ReadPool(ui64 poolId = 1) {
        NKikimrBlobStorage::TConfigRequest request;
        auto* command = request.AddCommand()->MutableReadStoragePool();
        command->SetBoxId(1);
        command->AddStoragePoolId(poolId);
        const auto response = Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).StoragePoolSize(), 1);
        return response.GetStatus(0).GetStoragePool(0);
    }


    NKikimrBlobStorage::TEvControllerSelectGroupsResult SelectGroups(const NKikimrBlobStorage::TEvControllerSelectGroups& request) {
        const TActorId self = Runtime->AllocateEdgeActor();
        auto ev = MakeHolder<TEvBlobStorage::TEvControllerSelectGroups>();
        ev->Record.MergeFrom(request);
        Runtime->SendToPipe(TabletId, self, ev.Release(), NodeId, GetPipeConfigWithRetries());
        auto response = Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerSelectGroupsResult>(self);
        return response->Get()->Record;
    }

    TVector<std::tuple<TString, i32, ui32>> GetNodes() {
        const TActorId edge = Runtime->AllocateEdgeActor();
        Runtime->Send(IEventHandle::Create(GetNameserviceActorId(), edge, NActors::NewEvent<TEvInterconnect::TEvListNodes>()));
        auto response = Runtime->GrabEdgeEventRethrow<TEvInterconnect::TEvNodesInfo>(edge);
        TVector<std::tuple<TString, i32, ui32>> res;
        for (const auto& nodeInfo : response->Get()->Nodes) {
            res.emplace_back(nodeInfo.Host, nodeInfo.Port, nodeInfo.NodeId);
        }
        return res;
    }

    void DefineBox(ui64 boxId, const TString& name, const TVector<TPDiskDefinition>& pdisks,
                   const TVector<TNodeRecord>& nodes, NKikimrBlobStorage::TConfigRequest& request,
                   const ui64 generation = 0) {
        auto& hostcfg = *request.AddCommand()->MutableDefineHostConfig();
        hostcfg.SetHostConfigId(NextHostConfigId++);
        for (const auto& pdisk : pdisks) {
            TString path;
            NKikimrBlobStorage::EPDiskType type;
            bool sharedWithOs, readCentric;
            ui64 kind;
            std::tie(path, type, sharedWithOs, readCentric, kind) = pdisk;
            auto& drive = *hostcfg.AddDrive();
            drive.SetPath(path);
            drive.SetType(type);
            drive.SetSharedWithOs(sharedWithOs);
            drive.SetReadCentric(readCentric);
            drive.SetKind(kind);
        }

        auto& box = *request.AddCommand()->MutableDefineBox();
        box.SetBoxId(boxId);
        box.SetName(name);
        box.SetItemConfigGeneration(generation);
        for (const auto& node : nodes) {
            TString fqdn;
            i32 icPort;
            ui32 nodeId;
            std::tie(fqdn, icPort, nodeId) = node;

            auto& host = *box.AddHost();
            host.SetHostConfigId(hostcfg.GetHostConfigId());
            auto& key = *host.MutableKey();
            key.SetFqdn(fqdn);
            key.SetIcPort(icPort);

            for (const auto& pdisk : pdisks) {
                ExpectedPDisks.emplace(nodeId, pdisk);
            }
        }
    }

    void DefineStoragePool(ui64 boxId, ui64 storagePoolId, const TString& name, ui32 numGroups,
                           TMaybe<NKikimrBlobStorage::EPDiskType> pdiskType, TMaybe<bool> sharedWithOs,
                           NKikimrBlobStorage::TConfigRequest& request, const TString& erasure = "block-4-2",
                           const ui64 generation = 0) {
        auto& cmd = *request.AddCommand()->MutableDefineStoragePool();
        cmd.SetBoxId(boxId);
        cmd.SetStoragePoolId(storagePoolId);
        cmd.SetName(name);
        cmd.SetErasureSpecies(erasure);
        cmd.SetVDiskKind("Default");
        cmd.SetNumGroups(numGroups);
        cmd.SetItemConfigGeneration(generation);
        if (pdiskType || sharedWithOs) {
            auto& filter = *cmd.AddPDiskFilter();
            if (pdiskType) {
                filter.AddProperty()->SetType(*pdiskType);
            }
            if (sharedWithOs) {
                filter.AddProperty()->SetSharedWithOs(*sharedWithOs);
            }
        }
    }

    void SetupRuntime(ui32 nodeCount, ui32 dataCenterCount) {
        Runtime = MakeHolder<TTestBasicRuntime>(nodeCount, dataCenterCount);

        TAppPrepare app;
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("dc-1").Release());
        for (ui32 i = 0; i < nodeCount; ++i) {
            SetupStateStorage(*Runtime, i, true);
            SetupTabletResolver(*Runtime, i);
        }
        Runtime->Initialize(app.Unwrap());
    }

    void SetupLogging() {
        Runtime->SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_DEBUG);

        auto prio = NLog::PRI_ERROR;
        Runtime->SetLogPriority(NKikimrServices::TABLET_MAIN, prio);
        Runtime->SetLogPriority(NKikimrServices::TABLET_EXECUTOR, prio);
        Runtime->SetLogPriority(NKikimrServices::BS_NODE, prio);
        Runtime->SetLogPriority(NKikimrServices::PIPE_CLIENT, prio);
        Runtime->SetLogPriority(NKikimrServices::PIPE_SERVER, prio);
        Runtime->SetLogPriority(NKikimrServices::TABLET_RESOLVER, prio);
        Runtime->SetLogPriority(NKikimrServices::STATESTORAGE, prio);
        Runtime->SetLogPriority(NKikimrServices::BOOTSTRAPPER, prio);
    }

    void DisableLogging() {
        Runtime->SetLogPriority(NKikimrServices::BS_CONTROLLER, NLog::PRI_ERROR);
    }

    void SetupStorage() {
        const TActorId proxyId = MakeBlobStorageProxyID(GroupId);
        Runtime->RegisterService(proxyId, Runtime->Register(CreateBlobStorageGroupProxyMockActor(TGroupId::FromValue(GroupId)), NodeId), NodeId);

        class TMock : public TActor<TMock> {
        public:
            TMock()
                : TActor(&TThis::StateFunc)
            {}

            void Handle(TEvNodeWardenQueryStorageConfig::TPtr ev) {
                Send(ev->Sender, NActors::NewEvent<TEvNodeWardenStorageConfig>(std::make_shared<NKikimrBlobStorage::TStorageConfig>(),
                    false, nullptr));
            }

            STATEFN(StateFunc) {
                switch (ev->GetTypeRewrite()) {
                    hFunc(TEvNodeWardenQueryStorageConfig, Handle);
                }
            }
        };

        Runtime->RegisterService(MakeBlobStorageNodeWardenID(Runtime->GetNodeId(NodeId)), Runtime->Register(new TMock, NodeId), NodeId);
    }

    void SetupTablet() {
        const TActorId bootstrapper = CreateTestBootstrapper(*Runtime,
                                                       CreateTestTabletInfo(TabletId, TTabletTypes::BSController, TErasureType::ErasureNone, GroupId),
                                                       &CreateFlatBsController, NodeId);
        Runtime->EnableScheduleForActor(bootstrapper);
        {
            TDispatchOptions options;
            options.FinalEvents.emplace_back(TEvTablet::EvBoot);
            Runtime->DispatchEvents(options);
        }
    }

    void Finalize() {
        Runtime.Reset();
        ExpectedPDisks.clear();
    }
};

class TFinalizer {
    TEnvironmentSetup& Env;

public:
    TFinalizer(TEnvironmentSetup& env)
        : Env(env)
    {
    }

    ~TFinalizer() {
        Env.Finalize();
    }
};

namespace {

    using TBaseConfig = NKikimrBlobStorage::TBaseConfig;
    using TVSlot = TBaseConfig::TVSlot;

    bool SameVSlotId(const NKikimrBlobStorage::TVSlotId& lhs, const NKikimrBlobStorage::TVSlotId& rhs) {
        return lhs.GetNodeId() == rhs.GetNodeId()
            && lhs.GetPDiskId() == rhs.GetPDiskId()
            && lhs.GetVSlotId() == rhs.GetVSlotId();
    }

    TString QuoteBytes(const TString& bytes) {
        TString result;
        for (const unsigned char c : bytes) {
            result += Sprintf("\\x%02x", c);
        }
        return result;
    }

    NKikimrTabletTxBase::TEvLocalMKQLResponse RunLocalMkql(TEnvironmentSetup& env, const TString& program) {
        auto local = MakeHolder<TEvTablet::TEvLocalMKQL>();
        local->Record.MutableProgram()->MutableProgram()->SetText(program);
        const auto edge = env.Runtime->AllocateEdgeActor();
        env.Runtime->SendToPipe(env.TabletId, edge, local.Release(), env.NodeId, GetPipeConfigWithRetries());
        const auto response = env.Runtime->GrabEdgeEventRethrow<TEvTablet::TEvLocalMKQLResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Record.GetStatus(), NKikimrProto::OK,
            response->Get()->Record.ShortDebugString());
        return response->Get()->Record;
    }

    TString PDiskFilterV2Key(ui64 boxId, ui64 storagePoolId, const TString& filter) {
        return TStringBuilder() << "'('('BoxId (Uint64 '" << boxId << ")) '('StoragePoolId (Uint64 '" << storagePoolId
            << ")) '('Filter (String '\"" << QuoteBytes(filter) << "\")))";
    }

    bool PDiskFilterV2RowExists(TEnvironmentSetup& env, ui64 boxId, ui64 storagePoolId, const TString& filter) {
        const auto record = RunLocalMkql(env, TStringBuilder()
            << "((return (AsList (SetResult 'Row (SelectRow 'BoxStoragePoolPDiskFilterV2 "
            << PDiskFilterV2Key(boxId, storagePoolId, filter) << " '('Filter))))))");
        // Present: Struct { Optional { Optional { Struct { ... } } } }; missing: Struct { Optional { } }.
        return record.GetExecutionEngineEvaluatedResponse().GetValue().GetStruct(0).GetOptional().HasOptional();
    }

    bool IsVSlotOnPDisk(const TVSlot& vslot, const NKikimrBlobStorage::TPDiskId& pdisk) {
        const auto& vslotId = vslot.GetVSlotId();
        return vslotId.GetNodeId() == pdisk.GetNodeId()
            && vslotId.GetPDiskId() == pdisk.GetPDiskId();
    }

    TBaseConfig FetchBaseConfig(TEnvironmentSetup* env, bool retrieveDevices = false) {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableQueryBaseConfig()->SetRetrieveDevices(retrieveDevices);
        const auto response = env->Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
        UNIT_ASSERT_C(response.GetStatus(0).GetSuccess(), response.DebugString());
        return response.GetStatus(0).GetBaseConfig();
    }

    TVSlot FindVSlot(const TBaseConfig& baseConfig, const NKikimrBlobStorage::TVSlotId& id) {
        for (const auto& vslot : baseConfig.GetVSlot()) {
            if (SameVSlotId(vslot.GetVSlotId(), id)) {
                return vslot;
            }
        }
        UNIT_ASSERT_C(false, "VSlot not found");
        return {};
    }

    TVSlot FindActiveVSlot(const TBaseConfig& baseConfig, const TVSlot& logicalVDisk) {
        for (const auto& group : baseConfig.GetGroup()) {
            if (group.GetGroupId() != logicalVDisk.GetGroupId()) {
                continue;
            }
            for (const auto& id : group.GetVSlotId()) {
                const TVSlot vslot = FindVSlot(baseConfig, id);
                if (vslot.GetFailRealmIdx() == logicalVDisk.GetFailRealmIdx()
                        && vslot.GetFailDomainIdx() == logicalVDisk.GetFailDomainIdx()
                        && vslot.GetVDiskIdx() == logicalVDisk.GetVDiskIdx()) {
                    return vslot;
                }
            }
        }
        UNIT_ASSERT_C(false, "active VSlot not found");
        return {};
    }

    NKikimrBlobStorage::TPDiskId FindSparePDisk(const TBaseConfig& baseConfig, ui32 groupId) {
        TSet<ui32> occupiedNodes;
        for (const auto& group : baseConfig.GetGroup()) {
            if (group.GetGroupId() == groupId) {
                for (const auto& id : group.GetVSlotId()) {
                    occupiedNodes.insert(id.GetNodeId());
                }
                break;
            }
        }
        UNIT_ASSERT_C(!occupiedNodes.empty(), "group not found");

        for (const auto& pdisk : baseConfig.GetPDisk()) {
            if (!occupiedNodes.contains(pdisk.GetNodeId())) {
                NKikimrBlobStorage::TPDiskId target;
                target.SetNodeId(pdisk.GetNodeId());
                target.SetPDiskId(pdisk.GetPDiskId());
                return target;
            }
        }
        UNIT_ASSERT_C(false, "spare PDisk not found");
        return {};
    }

    void AddVDiskId(const TVSlot& source, NKikimrBlobStorage::TPopulatePDisk* command) {
        VDiskIDFromVDiskID(TVDiskID(
            source.GetGroupId(),
            source.GetGroupGeneration(),
            source.GetFailRealmIdx(),
            source.GetFailDomainIdx(),
            source.GetVDiskIdx()),
            command->AddVDiskId());
    }

    NKikimrBlobStorage::TConfigRequest MakeReassignRequest(const TVSlot& source, ui32 groupGeneration) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *command = request.AddCommand()->MutableReassignGroupDisk();
        command->SetGroupId(source.GetGroupId());
        command->SetGroupGeneration(groupGeneration);
        command->SetFailRealmIdx(source.GetFailRealmIdx());
        command->SetFailDomainIdx(source.GetFailDomainIdx());
        command->SetVDiskIdx(source.GetVDiskIdx());
        return request;
    }

    NKikimrBlobStorage::TConfigRequest MakePopulateRequest(const TVSlot& source,
            const NKikimrBlobStorage::TPDiskId& destination, bool suppressDonorMode = false) {
        NKikimrBlobStorage::TConfigRequest request;
        auto *command = request.AddCommand()->MutablePopulatePDisk();
        command->MutableDestinationPDisk()->MutableTargetPDiskId()->CopyFrom(destination);
        command->SetSuppressDonorMode(suppressDonorMode);
        AddVDiskId(source, command);
        return request;
    }

    void EnableDonorMode(TEnvironmentSetup* env) {
        NKikimrBlobStorage::TConfigRequest request;
        request.AddCommand()->MutableEnableDonorMode()->SetEnable(true);
        const auto response = env->Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
    }

}

namespace {

    struct TDataCenterStatesEnv : TEnvironmentSetup {
        using TFailRealm = NKikimrBlobStorage::TDataCenterState;
        using TDataCenter = NKikimrBlobStorage::TDataCenterState;
        TMap<ui32, TString> NodeDataCenters;

        TDataCenterStatesEnv(const std::function<void(TTestActorRuntime&)>& setup = {})
            : TEnvironmentSetup(24, 3)
        {
            bool activeZone;
            Prepare("", [&](TTestActorRuntime& runtime) {
                if (setup) {
                    setup(runtime);
                }
            }, activeZone);
            DisableLogging();
            NKikimrBlobStorage::TConfigRequest request;
            DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, GetNodes(), request);
            DefineStoragePool(1, 1, "managed", 3, NKikimrBlobStorage::ROT, false, request, "mirror-3-dc");
            DefineStoragePool(1, 2, "other", 1, NKikimrBlobStorage::ROT, false, request, "mirror-3-dc");
            DefineStoragePool(1, 3, "block", 1, NKikimrBlobStorage::ROT, false, request);
            const auto response = Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            const auto config = FetchBaseConfig(this);
            for (const auto& node : config.GetNode()) {
                NodeDataCenters[node.GetNodeId()] = node.GetLocation().GetDataCenter();
            }
        }

        NKikimrBlobStorage::TConfigRequest Define(std::initializer_list<std::pair<TString, TDataCenter::EState>> states) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* command = request.AddCommand()->MutableDefineDataCenterStates();
            for (const auto& [dc, state] : states) {
                auto* item = command->AddDataCenter();
                item->SetName(dc);
                item->SetState(state);
            }
            return request;
        }

        NKikimrBlobStorage::TConfigRequest SetPoolTargetInvariant(ui64 poolId,
                std::optional<NKikimrBlobStorage::TGroupState::ETargetInvariant> target) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* update = request.AddCommand()->MutableUpdateStoragePoolSettings();
            update->SetBoxId(1);
            update->SetStoragePoolId(poolId);
            if (target) {
                update->MutableSettings()->SetTargetInvariant(*target);
            } else {
                update->AddReset("TargetInvariant");
            }
            return request;
        }

        NKikimrBlobStorage::TConfigRequest SetGroupStates(ui32 groupId,
                const std::array<TFailRealm::EState, 3>& states,
                EMirror3dcGroupState groupState) {
            NKikimrBlobStorage::TConfigRequest request;
            request.SetIgnoreGroupFailModelChecks(true);
            NKikimrBlobStorage::TDefineGroupState::TGroupDefinition* command =
                request.AddCommand()->MutableDefineGroupState()->AddGroups();
            command->SetGroupId(groupId);
            command->SetGroupState(groupState);
            for (TFailRealm::EState state : states) {
                command->AddFailRealmStates(state);
            }
            return request;
        }

        NKikimrBlobStorage::TConfigRequest DefineRealms(const TMap<ui32, NKikimrBlobStorage::TGroupInfo>& groups) {
            NKikimrBlobStorage::TConfigRequest request;
            auto* command = request.AddCommand()->MutableDefineGroupState();
            for (const auto& [id, group] : groups) {
                if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                    continue;
                }
                auto* definition = command->AddGroups();
                definition->SetGroupId(id);
                definition->SetGroupState(group.GetMirror3dcState());
                for (const auto& realm : group.GetRings()) {
                    definition->AddFailRealmStates(realm.GetState());
                }
            }
            return request;
        }

        NKikimrBlobStorage::TConfigRequest SetCopyGuarantee(ui32 copies) {
            auto groups = ReadGroups();
            for (auto& [id, group] : groups) {
                if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                    continue;
                }
                using TState = NKikimrBlobStorage::TGroupState;
                ui32 excluded = 0;
                ui32 recovering = 0;
                for (auto& realm : *group.MutableRings()) {
                    if (copies && IsLeaving(realm.GetState())) {
                        realm.SetState(TFailRealm::EXCLUDED);
                    }
                    excluded += IsDown(realm.GetState());
                    recovering += realm.GetState() == TFailRealm::RECOVERING;
                }
                auto state = TState::NORMAL;
                if (recovering) {
                    state = excluded ? (copies == 2 ? TState::DC_SOLO_RECOVERY_INV2
                        : TState::DC_SOLO_RECOVERY_INV1)
                        : TState::DC_RECOVERY_INV1;
                } else if (excluded == 2) {
                    UNIT_ASSERT(copies == 1 || copies == 2);
                    state = copies == 2 ? TState::DC_SOLO_INV2 : TState::DC_SOLO_INV1;
                } else if (excluded == 1) {
                    state = copies == 2 ? TState::DC_FAILURE_INV2
                        : copies == 1 ? TState::DC_FAILURE_INV1 : TState::DC_FAILURE;
                }
                group.SetMirror3dcState(state);
            }
            auto request = DefineRealms(groups);
            // Fixture-only: copy guarantees are established outside the replication actor.
            request.SetIgnoreGroupFailModelChecks(true);
            return request;
        }

        NKikimrBlobStorage::TConfigRequest CompleteRecovery() {
            auto groups = ReadGroups();
            for (auto& [id, group] : groups) {
                if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                    continue;
                }
                TMirror3dcGroupConfiguration config{group.GetMirror3dcState(),
                    {group.GetRings(0).GetState(), group.GetRings(1).GetState(), group.GetRings(2).GetState()}};
                while (const auto next = RecoveringComplete(config)) {
                    config = *next;
                }
                group.SetMirror3dcState(config.State);
                for (ui32 realm = 0; realm < 3; ++realm) {
                    group.MutableRings(realm)->SetState(config.Realms[realm]);
                }
            }
            auto request = DefineRealms(groups);
            request.SetIgnoreGroupFailModelChecks(true);
            return request;
        }

        void UpdateHostLocations(const THostRecordMap& hosts) {
            auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>();
            for (const auto& [host, port, id] : GetNodes()) {
                const auto& location = hosts->GetLocation(id);
                nodes->emplace_back(id, host, host, host, port, location);
            }
            Runtime->SendToPipe(TabletId, Runtime->AllocateEdgeActor(), new TEvInterconnect::TEvNodesInfo(nodes), NodeId);
            Runtime->SimulateSleep(TDuration::MilliSeconds(1));
        }

        TMap<ui32, NKikimrBlobStorage::TGroupInfo> ReadGroups() {
            TMap<ui32, NKikimrBlobStorage::TGroupInfo> result;
            Runtime->SimulateSleep(TDuration::MilliSeconds(1)); // Drain proposals already sent by the group state actor.
            const auto config = FetchBaseConfig(this);
            TMap<ui32, TString> locations;
            for (const auto& node : config.GetNode()) {
                locations[node.GetNodeId()] = node.GetLocation().GetDataCenter();
            }
            for (const auto& group : config.GetGroup()) {
                const auto edge = Runtime->AllocateEdgeActor();
                auto event = MakeHolder<TEvBlobStorage::TEvControllerGetGroup>(0, group.GetGroupId());
                Runtime->SendToPipe(TabletId, edge, event.Release(), 0, GetPipeConfigWithRetries(), {}, Max<ui64>());
                const auto response = Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(edge);
                const auto& record = response->Get()->Record;
                UNIT_ASSERT_VALUES_EQUAL(record.GetStatus(), NKikimrProto::OK);
                UNIT_ASSERT_VALUES_EQUAL(record.GetServiceSet().GroupsSize(), 1);
                const NKikimrBlobStorage::TGroupInfo& info = record.GetServiceSet().GetGroups(0);
                if (info.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                    UNIT_ASSERT_VALUES_EQUAL(group.FailRealmsSize(), 3);
                    for (ui32 realm = 0; realm < 3; ++realm) {
                        UNIT_ASSERT_VALUES_EQUAL(ui32(group.GetFailRealms(realm).GetState()), ui32(info.GetRings(realm).GetState()));
                        TSet<TString> names;
                        for (const auto& domain : info.GetRings(realm).GetFailDomains()) {
                            for (const auto& disk : domain.GetVDiskLocations()) {
                                names.insert(locations.at(disk.GetNodeID()));
                            }
                        }
                        UNIT_ASSERT_VALUES_EQUAL(group.GetFailRealms(realm).GetDataCenter(),
                            names.size() == 1 ? *names.begin() : TString());
                    }
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(group.FailRealmsSize(), 0);
                }
                result.emplace(group.GetGroupId(), record.GetServiceSet().GetGroups(0));
            }
            return result;
        }

        void CheckStates(const TMap<ui32, NKikimrBlobStorage::TGroupInfo>& groups, TFailRealm::EState state,
                const TString& dataCenter = "2") const {
            for (const auto& [id, group] : groups) {
                if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(group.RingsSize(), 3);
                for (const auto& realm : group.GetRings()) {
                    const auto node = realm.GetFailDomains(0).GetVDiskLocations(0).GetNodeID();
                    const auto expected = NodeDataCenters.at(node) == dataCenter ? state : TFailRealm::INCLUDED;
                    UNIT_ASSERT_VALUES_EQUAL(ui32(realm.GetState()), ui32(expected));
                }
            }
        }
    };

    std::shared_ptr<NKikimrBlobStorage::TStorageConfig> MakeStaticConfigWithDonor(ui32 nodeId) {
        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        auto *serviceSet = config->MutableBlobStorageConfig()->MutableServiceSet();
        auto *pdisk = serviceSet->AddPDisks();
        pdisk->SetNodeID(nodeId);
        pdisk->SetPDiskID(1);
        pdisk->SetPDiskGuid(1);
        pdisk->SetPath("/dev/static");

        const TVDiskID donorId(0, 1, 0, 0, 0);
        const TVDiskID replacementId(0, 2, 0, 0, 0);
        auto *oldDisk = serviceSet->AddVDisks();
        VDiskIDFromVDiskID(donorId, oldDisk->MutableVDiskID());
        auto *oldLocation = oldDisk->MutableVDiskLocation();
        oldLocation->SetNodeID(nodeId);
        oldLocation->SetPDiskID(1);
        oldLocation->SetPDiskGuid(1);
        oldLocation->SetVDiskSlotID(100);

        auto *replacement = serviceSet->AddVDisks();
        replacement->CopyFrom(*oldDisk);
        VDiskIDFromVDiskID(replacementId, replacement->MutableVDiskID());
        replacement->MutableVDiskLocation()->SetVDiskSlotID(101);
        auto *donor = replacement->AddDonors();
        donor->MutableVDiskId()->CopyFrom(oldDisk->GetVDiskID());
        donor->MutableVDiskLocation()->CopyFrom(*oldLocation);

        auto *group = serviceSet->AddGroups();
        group->SetGroupID(0);
        group->SetGroupGeneration(2);
        group->SetErasureSpecies(TErasureType::ErasureNone);
        group->AddRings()->AddFailDomains()->AddVDiskLocations()->CopyFrom(replacement->GetVDiskLocation());
        return config;
    }

} // anonymous namespace

Y_UNIT_TEST_SUITE(BsControllerNodeReports) {
    using TDiskReport = TEvBlobStorage::TEvControllerUpdateDiskStatus;

    struct TEnv : TEnvironmentSetup {
        TActorId Sender[2];
        TActorId Pipe[2];
        TVSlot Slot;
        ui32 Owner;
        ui32 Other;
        NKikimrBlobStorage::TVDiskStatus Status;

        explicit TEnv(bool staticGroup = false)
            : TEnvironmentSetup(2, 1)
        {
            SetupRuntime(NodeCount, DataCenterCount);
            SetupStorage();
            SetupTablet();
            if (staticGroup) {
                Runtime->SendToPipe(TabletId, Runtime->AllocateEdgeActor(), new TEvNodeWardenStorageConfig(
                    MakeStaticConfigWithDonor(Runtime->GetNodeId(0)), false, nullptr), NodeId, GetPipeConfigWithRetries());
            } else {
                NKikimrBlobStorage::TConfigRequest request;
                DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, GetNodes(), request);
                DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, {}, request, "none");
                const auto response = Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            }

            const auto base = FetchBaseConfig(this);
            UNIT_ASSERT_VALUES_EQUAL(base.GroupSize(), 1);
            Slot = FindVSlot(base, base.GetGroup(0).GetVSlotId(0));
            const auto& id = Slot.GetVSlotId();
            Owner = id.GetNodeId() - Runtime->GetNodeId(0);
            UNIT_ASSERT(Owner < NodeCount);
            Other = 1 - Owner;
            Status.SetNodeId(id.GetNodeId());
            Status.SetPDiskId(id.GetPDiskId());
            Status.SetVSlotId(id.GetVSlotId());
            for (const auto& disk : base.GetPDisk()) {
                if (disk.GetNodeId() == id.GetNodeId() && disk.GetPDiskId() == id.GetPDiskId()) {
                    Status.SetPDiskGuid(disk.GetGuid());
                }
            }
            VDiskIDFromVDiskID(TVDiskID(Slot.GetGroupId(), Slot.GetGroupGeneration(), 0, 0, 0), Status.MutableVDiskId());
            Status.SetStatus(NKikimrBlobStorage::READY);
        }

        void Send(ui32 index, IEventBase* msg) {
            Runtime->SendToPipe(Pipe[index], Sender[index], msg, index);
        }

        NKikimrBlobStorage::TNodeWardenServiceSet Register(ui32 index, const NKikimrBlobStorage::TVDiskStatus* status = nullptr) {
            Sender[index] = Runtime->AllocateEdgeActor(index);
            Pipe[index] = Runtime->ConnectToPipe(TabletId, Sender[index], index, GetPipeConfigWithRetries());
            auto ev = MakeHolder<TEvBlobStorage::TEvControllerRegisterNode>();
            ev->Record.SetNodeID(Sender[index].NodeId());
            if (status) {
                ev->Record.AddVDiskStatus()->CopyFrom(*status);
            }
            Send(index, ev.Release());
            auto response = Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(Sender[index]);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetStatus(), NKikimrProto::OK);
            return response->Get()->Record.GetServiceSet();
        }
    };

    Y_UNIT_TEST(RestartReport) {
        TEnv env;
        env.Register(env.Other);
        const auto& id = env.Slot.GetVSlotId();
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        auto* disk = request.AddCommand()->MutableRestartPDisk()->MutableTargetPDiskId();
        disk->SetNodeId(id.GetNodeId());
        disk->SetPDiskId(id.GetPDiskId());
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        auto report = [&](ui32 index) {
            auto ev = MakeHolder<TEvBlobStorage::TEvControllerNodeReport>(id.GetNodeId());
            auto* item = ev->Record.AddPDiskReports();
            item->SetPDiskId(id.GetPDiskId());
            item->SetPhase(NKikimrBlobStorage::TEvControllerNodeReport::PD_RESTARTED);
            env.Send(index, ev.Release());
            return env.Register(env.Owner).GetPDisks(0).GetEntityStatus();
        };
        UNIT_ASSERT(report(env.Other) == NKikimrBlobStorage::RESTART);
        UNIT_ASSERT(report(env.Owner) == NKikimrBlobStorage::INITIAL);
    }

    Y_UNIT_TEST(WipeReport) {
        TEnv env;
        const auto localDisk = env.Register(env.Other).GetPDisks(0);
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupFailModelChecks(true);
        auto* restart = request.AddCommand()->MutableRestartPDisk()->MutableTargetPDiskId();
        restart->SetNodeId(localDisk.GetNodeID());
        restart->SetPDiskId(localDisk.GetPDiskID());
        auto* wipe = request.AddCommand()->MutableWipeVDisk();
        wipe->MutableVSlotId()->CopyFrom(env.Slot.GetVSlotId());
        wipe->MutableVDiskId()->CopyFrom(env.Status.GetVDiskId());
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        auto report = [&](ui32 index) {
            auto ev = MakeHolder<TEvBlobStorage::TEvControllerNodeReport>(env.Runtime->GetNodeId(index));
            auto* item = ev->Record.AddVDiskReports();
            item->MutableVSlotId()->CopyFrom(wipe->GetVSlotId());
            item->MutableVDiskId()->CopyFrom(wipe->GetVDiskId());
            item->SetPhase(NKikimrBlobStorage::TEvControllerNodeReport::WIPED);
            return ev;
        };
        auto mixed = report(env.Other);
        auto* pdisk = mixed->Record.AddPDiskReports();
        pdisk->SetPDiskId(localDisk.GetPDiskID());
        pdisk->SetPhase(NKikimrBlobStorage::TEvControllerNodeReport::PD_RESTARTED);
        env.Send(env.Other, mixed.Release());
        UNIT_ASSERT(env.Register(env.Owner).GetVDisks(0).GetDoWipe());
        UNIT_ASSERT(env.Register(env.Other).GetPDisks(0).GetEntityStatus() == NKikimrBlobStorage::INITIAL);
        env.Send(env.Owner, report(env.Owner).Release());
        UNIT_ASSERT(!env.Register(env.Owner).GetVDisks(0).GetDoWipe());
    }

    Y_UNIT_TEST(UpdateNodeDrives) {
        TEnv env;
        env.Register(env.Owner);
        env.Register(env.Other);
        const ui32 nodeId = env.Slot.GetVSlotId().GetNodeId();
        auto update = [&](ui32 index, const TString& serial) {
            auto ev = MakeHolder<TEvBlobStorage::TEvControllerUpdateNodeDrives>();
            ev->Record.SetNodeId(nodeId);
            if (serial) {
                auto* drive = ev->Record.AddDrivesData();
                drive->SetPath("/dev/disk");
                drive->SetDeviceType(NKikimrBlobStorage::ROT);
                drive->SetSerialNumber(serial);
            }
            env.Send(index, ev.Release());
            return FetchBaseConfig(&env, true);
        };
        auto check = [&](const TBaseConfig& base) {
            UNIT_ASSERT_VALUES_EQUAL(base.DeviceSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(base.GetDevice(0).GetNodeId(), nodeId);
            UNIT_ASSERT_VALUES_EQUAL(base.GetDevice(0).GetSerialNumber(), "original");
            for (const auto& disk : base.GetPDisk()) {
                if (disk.GetNodeId() == nodeId) {
                    UNIT_ASSERT_VALUES_EQUAL(disk.GetExpectedSerial(), "original");
                    UNIT_ASSERT_VALUES_EQUAL(disk.GetLastSeenSerial(), "original");
                }
            }
        };
        check(update(env.Owner, "original"));
        check(update(env.Other, "changed"));
        check(update(env.Other, {}));
        UNIT_ASSERT_VALUES_EQUAL(update(env.Owner, {}).DeviceSize(), 0);
    }

    i64 PoolAvailableSize(TEnvironmentSetup& env, const TString& id, const TString& name) {
        const ::NMonitoring::TDynamicCounterPtr counters = GetServiceCounters(
            env.Runtime->GetAppData(env.NodeId).Counters, "storage_pool_stat");
        const ::NMonitoring::TDynamicCounterPtr pool = counters->FindSubgroup("storagePoolId", id);
        UNIT_ASSERT(pool);
        const ::NMonitoring::TDynamicCounterPtr subgroup = pool->FindSubgroup("storagePool", name);
        UNIT_ASSERT(subgroup);
        const ::NMonitoring::TDynamicCounters::TCounterPtr gauge = subgroup->FindCounter("availableSize");
        UNIT_ASSERT(gauge);
        UNIT_ASSERT(!gauge->ForDerivative());
        return gauge->Val();
    }

    Y_UNIT_TEST(StoragePoolAvailableSize) {
        TEnvironmentSetup env(8, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, env.GetNodes(), request);
        env.DefineStoragePool(1, 1, "source", 2, NKikimrBlobStorage::ROT, {}, request);
        env.DefineStoragePool(1, 2, "target", 0, NKikimrBlobStorage::ROT, {}, request);
        const auto created = env.Invoke(request);
        UNIT_ASSERT_C(created.GetSuccess(), created.DebugString());
        const auto base = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(base.GroupSize(), 2);
        const ui32 firstGroup = base.GetGroup(0).GetGroupId();

        // Each block-4-2 group has one VDisk per node. Only the last report completes both groups.
        for (ui32 node = 0; node < env.NodeCount; ++node) {
            UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:1", "source"), 0);
            const TActorId sender = env.Runtime->AllocateEdgeActor(node);
            const TActorId pipe = env.Runtime->ConnectToPipe(env.TabletId, sender, node, GetPipeConfigWithRetries());
            env.Runtime->SendToPipe(pipe, sender, new TEvBlobStorage::TEvControllerRegisterNode(sender.NodeId(),
                TVector<ui32>{}, TVector<ui32>{}, TVector<NPDisk::TDriveData>{}), node);
            env.Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(sender);
            std::unique_ptr<TDiskReport> report = std::make_unique<TDiskReport>();
            for (const auto& slot : base.GetVSlot()) {
                if (slot.GetVSlotId().GetNodeId() != sender.NodeId()) {
                    continue;
                }
                auto* metrics = report->Record.AddVDisksMetrics();
                metrics->MutableVSlotId()->CopyFrom(slot.GetVSlotId());
                VDiskIDFromVDiskID(TVDiskID(slot.GetGroupId(), slot.GetGroupGeneration(), slot.GetFailRealmIdx(),
                    slot.GetFailDomainIdx(), slot.GetVDiskIdx()), metrics->MutableVDiskId());
                metrics->SetAllocatedSize(20);
                metrics->SetAvailableSize(81 + node);
                if (slot.GetGroupId() == firstGroup) {
                    metrics->SetLightYellowLimitBytes(85 - node);
                } else {
                    metrics->SetVDiskSlotUsage(100.0 * (20.0 / (84 + node)));
                }
            }
            env.Runtime->SendToPipe(pipe, sender, report.release(), node);
            FetchBaseConfig(&env);
        }
        constexpr i64 firstSize = 78 * 8;
        constexpr i64 secondSize = 84 * 8;
        UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:1", "source"), firstSize + secondSize);
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:1", "source"), firstSize + secondSize);

        request.Clear();
        auto* move = request.AddCommand()->MutableMoveGroups();
        move->SetBoxId(1);
        move->SetOriginStoragePoolId(1);
        move->SetOriginStoragePoolGeneration(1);
        move->SetTargetStoragePoolId(2);
        move->SetTargetStoragePoolGeneration(1);
        move->AddExplicitGroupId(firstGroup);
        const auto moved = env.Invoke(request);
        UNIT_ASSERT_C(moved.GetSuccess(), moved.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:1", "source"), secondSize);
        UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:2", "target"), firstSize);
    }

    Y_UNIT_TEST(LegacyStoragePoolAvailableSizeAfterQuotaReduction) {
        TEnv env;
        env.Register(env.Owner);
        constexpr ui64 chunkSize = 128ULL << 20;
        const auto report = [&](const NKikimrBlobStorage::TVDiskMetrics& sample) {
            std::unique_ptr<TDiskReport> update = std::make_unique<TDiskReport>();
            auto* metrics = update->Record.AddVDisksMetrics();
            metrics->CopyFrom(sample);
            metrics->MutableVDiskId()->CopyFrom(env.Status.GetVDiskId());
            metrics->MutableVSlotId()->CopyFrom(env.Slot.GetVSlotId());
            env.Send(env.Owner, update.release());
            FetchBaseConfig(&env);
            return PoolAvailableSize(env, "1:1", "pool");
        };
        const auto reboot = [&] {
            RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
            env.Register(env.Owner);
            return PoolAvailableSize(env, "1:1", "pool");
        };

        NKikimrBlobStorage::TVDiskMetrics sample;
        sample.SetAllocatedSize(194 * chunkSize);
        sample.SetAvailableSize(65 * chunkSize);
        sample.SetLightYellowLimitBytes(227 * chunkSize);
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 227 * chunkSize);
        NKikimrBlobStorage::TVDiskMetrics status;
        status.SetReplicated(true);
        UNIT_ASSERT_VALUES_EQUAL(report(status), 227 * chunkSize);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 227 * chunkSize);

        // A legacy PDisk still owns 194 chunks after the quota shrinks to 97.
        sample.ClearLightYellowLimitBytes();
        sample.SetAvailableSize(0);
        sample.SetVDiskRawUsage(200.0);
        sample.SetVDiskSlotUsage(100.0 * (194.0 / 81.0));
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 81 * chunkSize);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 81 * chunkSize);

        // Both usage percentages change by less than one point with no free space.
        sample.SetVDiskRawUsage(100.0);
        sample.SetVDiskSlotUsage(100.0 * (194.0 / 168.0));
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 168 * chunkSize);
        sample.SetVDiskRawUsage(100.0 * (194.0 / 193.0));
        sample.SetVDiskSlotUsage(100.0 * (194.0 / 167.0));
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 167 * chunkSize);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 167 * chunkSize);

        sample.ClearVDiskSlotUsage();
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 0);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 0);

        // Legacy PDisk reports 100% when the LightYellow limit is zero.
        sample.SetVDiskRawUsage(100.0 * (194.0 / 8.0));
        sample.SetVDiskSlotUsage(100.0);
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 0);

        // Four chunks exactly reach LightYellow at a quota of twelve chunks.
        sample.SetAllocatedSize(4 * chunkSize);
        sample.SetAvailableSize(8 * chunkSize);
        sample.SetVDiskRawUsage(100.0 * (4.0 / 12.0));
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 4 * chunkSize);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 4 * chunkSize);

        // Shrinking the quota to eight leaves free space but no LightYellow capacity.
        sample.SetAvailableSize(4 * chunkSize);
        sample.SetVDiskRawUsage(50.0);
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 0);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 0);

        // The same byte counts can also mean eight of sixteen half-sized chunks.
        sample.SetLightYellowLimitBytes(4 * chunkSize);
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 4 * chunkSize);

        // With tight space colors the zero limit occurs at twenty chunks.
        sample.ClearLightYellowLimitBytes();
        sample.SetAllocatedSize(7 * chunkSize);
        sample.SetAvailableSize(13 * chunkSize);
        sample.SetVDiskRawUsage(35.0);
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 0);

        // Two of ten 130 MiB chunks reach LightYellow. A zero limit at twenty
        // chunks would require 65 MiB chunks, which PDisk cannot format.
        constexpr ui64 physicalChunkSize = 130ULL << 20;
        sample.SetAllocatedSize(2 * physicalChunkSize);
        sample.SetAvailableSize(8 * physicalChunkSize);
        sample.SetVDiskRawUsage(20.0);
        UNIT_ASSERT_VALUES_EQUAL(report(sample), 2 * physicalChunkSize);
        UNIT_ASSERT_VALUES_EQUAL(reboot(), 2 * physicalChunkSize);
    }

    Y_UNIT_TEST(MetricsAfterReassignment) {
        TEnv env;
        env.Register(env.Owner);
        const auto report = [&](ui64 sequence, ui64 limit, ui32 slotId) {
            std::unique_ptr<TDiskReport> update = std::make_unique<TDiskReport>();
            update->Record.SetMetricsSequence(sequence);
            auto* metrics = update->Record.AddVDisksMetrics();
            metrics->MutableVDiskId()->CopyFrom(env.Status.GetVDiskId());
            metrics->MutableVSlotId()->CopyFrom(env.Slot.GetVSlotId());
            metrics->MutableVSlotId()->SetVSlotId(slotId);
            metrics->SetLightYellowLimitBytes(limit);
            env.Send(env.Owner, update.release());
            FetchBaseConfig(&env);
            return PoolAvailableSize(env, "1:1", "pool");
        };
        const ui32 slotId = env.Slot.GetVSlotId().GetVSlotId();
        UNIT_ASSERT_VALUES_EQUAL(report(1, 100, slotId), 100);
        UNIT_ASSERT_VALUES_EQUAL(report(4, 70, slotId + 1), 100);
        UNIT_ASSERT_VALUES_EQUAL(report(3, 80, slotId), 80);
        UNIT_ASSERT_VALUES_EQUAL(report(2, 90, slotId), 80);
        EnableDonorMode(&env);
        auto request = MakeReassignRequest(env.Slot, env.Slot.GetGroupGeneration());
        request.SetIgnoreGroupFailModelChecks(true);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        const auto replacement = FindActiveVSlot(FetchBaseConfig(&env), env.Slot);
        UNIT_ASSERT_UNEQUAL(replacement.GetVSlotId().GetNodeId(), env.Slot.GetVSlotId().GetNodeId());
        UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:1", "pool"), 0);

        // A delayed PDisk sample from the previous owner can lack the group generation.
        auto ev = MakeHolder<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
        auto* metrics = ev->Record.AddVDisksMetrics();
        metrics->MutableVDiskId()->CopyFrom(env.Status.GetVDiskId());
        metrics->MutableVDiskId()->ClearGroupGeneration();
        metrics->MutableVSlotId()->CopyFrom(env.Slot.GetVSlotId());
        metrics->SetAllocatedSize(1234);
        metrics->SetLightYellowLimitBytes(100);
        env.Send(env.Owner, ev.Release());
        const auto current = FindVSlot(FetchBaseConfig(&env), replacement.GetVSlotId());
        UNIT_ASSERT_VALUES_EQUAL(current.GetAllocatedSize(), replacement.GetAllocatedSize());
        UNIT_ASSERT_VALUES_EQUAL(PoolAvailableSize(env, "1:1", "pool"), 0);
    }

    Y_UNIT_TEST_TWIN(DiskStatus, staticGroup) {
        TEnv env(staticGroup);
        env.Register(env.Owner);
        env.Register(env.Other);
        auto update = [&](ui32 index, ui64 sequence) {
            auto ev = MakeHolder<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
            ev->Record.SetMetricsSequence(sequence);
            auto* metrics = ev->Record.AddVDisksMetrics();
            metrics->MutableVDiskId()->CopyFrom(env.Status.GetVDiskId());
            metrics->SetAllocatedSize(1234);
            ev->Record.AddVDiskStatus()->CopyFrom(env.Status);
            env.Send(index, ev.Release());
            return FindVSlot(FetchBaseConfig(&env), env.Slot.GetVSlotId());
        };
        const auto ignored = update(env.Other, 10);
        UNIT_ASSERT_VALUES_EQUAL(ignored.GetAllocatedSize(), env.Slot.GetAllocatedSize());
        UNIT_ASSERT_VALUES_EQUAL(ignored.GetStatus(), env.Slot.GetStatus());
        UNIT_ASSERT(!ignored.GetReady());
        const auto accepted = update(env.Owner, 1);
        UNIT_ASSERT_VALUES_EQUAL(accepted.GetAllocatedSize(), 1234);
        UNIT_ASSERT_VALUES_EQUAL(accepted.GetStatus(), "READY");
    }

    Y_UNIT_TEST_TWIN(RegistrationStatus, staticGroup) {
        TEnv env(staticGroup);
        env.Register(env.Other, &env.Status);
        const auto ignored = FindVSlot(FetchBaseConfig(&env), env.Slot.GetVSlotId());
        UNIT_ASSERT_VALUES_EQUAL(ignored.GetStatus(), env.Slot.GetStatus());
        UNIT_ASSERT(!ignored.GetReady());
        env.Register(env.Owner, &env.Status);
        UNIT_ASSERT_VALUES_EQUAL(FindVSlot(FetchBaseConfig(&env), env.Slot.GetVSlotId()).GetStatus(), "READY");
    }
}

Y_UNIT_TEST_SUITE(BsControllerConfig) {
    Y_UNIT_TEST(RejectSeparateStorageYamlOnMigration) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);

        // Switching back to one file clears the YAML but retains the expected version.
        const auto yaml = CompressYamlConfig({"metadata: {kind: MainConfig, version: 1}\nconfig: {}", 1,
            "metadata: {kind: MainConfig, version: 2}\nconfig: {}"});
        RunLocalMkql(env, TStringBuilder() << "((return (AsList (UpdateRow 'State '('('FixedKey (Bool 'true))) "
            << "'('('YamlConfig (String '\"" << QuoteBytes(yaml) << "\")) '('ExpectedStorageYamlConfigVersion (Uint64 '1)))))))");
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        FetchBaseConfig(&env);

        const auto storageYaml = NYamlConfig::CompressYamlString("metadata: {kind: StorageConfig, version: 0}\nconfig: {}");
        RunLocalMkql(env, TStringBuilder() << "((return (AsList (UpdateRow 'State '('('FixedKey (Bool 'true))) "
            << "'('('StorageYamlConfig (String '\"" << QuoteBytes(storageYaml) << "\")))))))");

        TActorId controller;
        bool rejected = false;
        auto observer = env.Runtime->AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvNodeWardenQueryStorageConfig::EventType) {
                controller = ev->Sender;
            } else if (controller && ev->Recipient == controller && ev->GetTypeRewrite() == TEvents::TSystem::Poison) {
                rejected = true;
            }
        });
        ForwardToTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor(), new TEvents::TEvPoisonPill());
        env.Runtime->WaitFor("controller to reject separate storage.yaml", [&] { return rejected; }, env.Timeout);
    }

    Y_UNIT_TEST(RejectSeparateStorageYamlOnDistconfDisable) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        auto request = MakeHolder<TEvBlobStorage::TEvControllerDistconfRequest>();
        request->Record.SetOperation(NKikimrBlobStorage::TEvControllerDistconfRequest::DisableDistconf);
        request->Record.SetDryRun(true);
        request->Record.SetDedicatedConfigMode(true);
        request->Record.SetCompressedMainConfig(NYamlConfig::CompressYamlString(
            "metadata: {kind: MainConfig, version: 1}\nconfig: {}"));
        request->Record.SetCompressedStorageConfig(NYamlConfig::CompressYamlString(
            "metadata: {kind: StorageConfig, version: 0}\nconfig: {}"));
        const auto edge = env.Runtime->AllocateEdgeActor();
        env.Runtime->SendToPipe(env.TabletId, edge, request.Release(), env.NodeId, GetPipeConfigWithRetries());
        const auto response = env.Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerDistconfResponse>(edge);
        const auto& result = response->Get()->Record;
        UNIT_ASSERT_C(result.GetStatus() == NKikimrBlobStorage::TEvControllerDistconfResponse::Error, result.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetErrorReason(), "storage.yaml");
    }

    Y_UNIT_TEST(InternalTablesPagination) {
        TEnvironmentSetup env(2, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        TVector<TEnvironmentSetup::TNodeRecord> nodes = env.GetNodes();
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "first-box", {{"/dev/first", NKikimrBlobStorage::ROT, false, false, 0}}, {nodes[0]}, request);
        env.DefineBox(2, "empty-box", {{"/dev/second", NKikimrBlobStorage::ROT, false, false, 0}}, {nodes[1]}, request);
        env.DefineStoragePool(1, 1, "first-pool", 0, NKikimrBlobStorage::ROT, false, request, "none");
        env.DefineStoragePool(1, 2, "second-pool", 0, NKikimrBlobStorage::ROT, false, request, "none");
        NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        TString all = env.RenderInternalTables("");
        UNIT_ASSERT_STRING_CONTAINS(all, "/dev/first");
        UNIT_ASSERT_STRING_CONTAINS(all, "/dev/second");
        UNIT_ASSERT(!all.Contains(">Next</a>"));
        TString first = env.RenderInternalTables("RowsCount=1");
        UNIT_ASSERT(first.Contains("/dev/first") != first.Contains("/dev/second"));
        UNIT_ASSERT_STRING_CONTAINS(first, "table=pdisks&RowsCount=1&RowsOffset=1");
        TString last = env.RenderInternalTables("table=pdisks&RowsCount=1&RowsOffset=1");
        UNIT_ASSERT(last.Contains("/dev/first") != first.Contains("/dev/first"));
        UNIT_ASSERT(last.Contains("/dev/second") != first.Contains("/dev/second"));
        UNIT_ASSERT(!last.Contains(">Next</a>"));
        UNIT_ASSERT_STRING_CONTAINS(last, "table=pdisks&RowsCount=1&RowsOffset=0");
        TString pastEnd = env.RenderInternalTables("RowsOffset=18446744073709551615&RowsCount=999999");
        UNIT_ASSERT(!pastEnd.Contains("/dev/"));
        UNIT_ASSERT_STRING_CONTAINS(pastEnd, "table=pdisks&RowsCount=1000&RowsOffset=0");

        // The page boundary can split a box. A box without pools still contributes one row.
        TString middle = env.RenderInternalTables("table=boxes&RowsCount=1&RowsOffset=1");
        UNIT_ASSERT_STRING_CONTAINS(middle, "second-pool");
        UNIT_ASSERT(!middle.Contains("first-pool"));
        UNIT_ASSERT(!middle.Contains("empty-box"));
        UNIT_ASSERT_STRING_CONTAINS(middle, "table=boxes&RowsCount=1&RowsOffset=2");
        TString empty = env.RenderInternalTables("table=boxes&RowsCount=1&RowsOffset=2");
        UNIT_ASSERT_STRING_CONTAINS(empty, "No storage pools");
        UNIT_ASSERT(!empty.Contains("first-box"));
        UNIT_ASSERT(!empty.Contains(">Next</a>"));
    }

    Y_UNIT_TEST(InternalTablesDonorLinksAcrossPages) {
        TEnvironmentSetup env(2, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, env.GetNodes(), request);
        env.DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, {}, request, "none");
        NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        EnableDonorMode(&env);

        TBaseConfig before = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 1);
        TVSlot source = FindVSlot(before, before.GetGroup(0).GetVSlotId(0));
        request = MakePopulateRequest(source, FindSparePDisk(before, source.GetGroupId()));
        request.SetIgnoreGroupFailModelChecks(true); // The test environment does not run VDisks.
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        TVSlot acceptor = FindActiveVSlot(FetchBaseConfig(&env), source);
        UNIT_ASSERT_VALUES_EQUAL(acceptor.DonorsSize(), 1);

        TVDiskID donorId = VDiskIDFromVDiskID(acceptor.GetDonors(0).GetVDiskId());
        TVDiskID acceptorId(acceptor.GetGroupId(), acceptor.GetGroupGeneration(), acceptor.GetFailRealmIdx(),
            acceptor.GetFailDomainIdx(), acceptor.GetVDiskIdx());
        TString groupQuery = TStringBuilder() << "page=GroupDetail&GroupId=" << source.GetGroupId();
        TString href = TStringBuilder() << "href='?TabletID=" << env.TabletId << "&" << groupQuery << "#";
        TString donorPage = env.RenderInternalTables("table=vdisks&RowsCount=1");
        TString acceptorPage = env.RenderInternalTables("table=vdisks&RowsCount=1&RowsOffset=1");
        TString donorRow = "id=\"" + donorId.ToString() + "\"";
        TString acceptorRow = "id=\"" + acceptorId.ToString() + "\"";
        if (!donorPage.Contains(donorRow)) {
            donorPage.swap(acceptorPage);
        }
        UNIT_ASSERT_STRING_CONTAINS(donorPage, donorRow);
        UNIT_ASSERT(!donorPage.Contains(acceptorRow));
        UNIT_ASSERT_STRING_CONTAINS(donorPage, href + acceptorId.ToString() + "'");
        UNIT_ASSERT_STRING_CONTAINS(acceptorPage, acceptorRow);
        UNIT_ASSERT(!acceptorPage.Contains(donorRow));
        UNIT_ASSERT_STRING_CONTAINS(acceptorPage, href + donorId.ToString() + "'");
        TString group = env.RenderMonPage(groupQuery);
        UNIT_ASSERT_STRING_CONTAINS(group, donorRow);
        UNIT_ASSERT_STRING_CONTAINS(group, acceptorRow);
    }

    Y_UNIT_TEST(InternalTablesLargePDiskList) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        TVector<TEnvironmentSetup::TPDiskDefinition> disks;
        for (ui32 i = 0; i < 1001; ++i) {
            disks.emplace_back(TStringBuilder() << "/dev/paged-" << i, NKikimrBlobStorage::ROT, false, false, 0);
        }
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "box", disks, env.GetNodes(), request);
        NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        auto diskCount = [](const TString& html) {
            return StringSplitter(html).SplitByString("/dev/paged-").Count() - 1;
        };
        TString first = env.RenderInternalTables("");
        UNIT_ASSERT_VALUES_EQUAL(diskCount(first), 1000);
        UNIT_ASSERT_STRING_CONTAINS(first, "table=pdisks&RowsCount=1000&RowsOffset=1000");
        UNIT_ASSERT_VALUES_EQUAL(diskCount(env.RenderInternalTables("RowsCount=999999")), 1000);
        TString last = env.RenderInternalTables("RowsOffset=1000");
        UNIT_ASSERT_VALUES_EQUAL(diskCount(last), 1);
        UNIT_ASSERT(!last.Contains(">Next</a>"));
    }

    Y_UNIT_TEST(QueryBaseConfigReportsStaticDonors) {
        TEnvironmentSetup env(1, 1);
        TFinalizer finalizer(env);
        env.SetupRuntime(env.NodeCount, env.DataCenterCount);
        env.SetupStorage();

        const ui32 nodeId = env.Runtime->GetNodeId(0);
        const TVDiskID donorId(0, 1, 0, 0, 0);
        auto config = MakeStaticConfigWithDonor(nodeId);

        TTestActorRuntimeBase::TEventFilter previousFilter;
        previousFilter = env.Runtime->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                event->Get<TEvNodeWardenStorageConfig>()->Config = config;
            }
            return previousFilter(runtime, event);
        });
        env.SetupTablet();

        NKikimrBlobStorage::TVSlotId slotId;
        TVSlotId(nodeId, 1, 101).Serialize(&slotId);
        const auto slot = FindVSlot(FetchBaseConfig(&env), slotId);
        UNIT_ASSERT_VALUES_EQUAL(slot.DonorsSize(), 1);
        UNIT_ASSERT(VDiskIDFromVDiskID(slot.GetDonors(0).GetVDiskId()) == donorId);
        UNIT_ASSERT(TVSlotId(slot.GetDonors(0).GetVSlotId()) == TVSlotId(nodeId, 1, 100));

        config = std::make_shared<NKikimrBlobStorage::TStorageConfig>(*config);
        config->MutableBlobStorageConfig()->MutableServiceSet()->MutableVDisks(1)->ClearDonors();
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        const auto released = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(FindVSlot(released, slotId).DonorsSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(released.VSlotSize(), 2);
        env.Runtime->SetEventFilter(previousFilter);
    }

    Y_UNIT_TEST(DistconfOwnsDataCenterStates) {
        using TDataCenter = NKikimrBlobStorage::TDataCenterState;
        TTestActorRuntimeBase::TEventFilter previousFilter;
        TDataCenterStatesEnv env;
        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        const auto baseConfig = FetchBaseConfig(&env);
        auto countRealmsInDc2 = [](const TBaseConfig& snapshot, TDataCenter::EState state) {
            ui32 count = 0;
            for (const auto& group : snapshot.GetGroup()) {
                for (const auto& realm : group.GetFailRealms()) {
                    if (realm.GetDataCenter() == "2" && realm.GetState() == state) {
                        ++count;
                    }
                }
            }
            return count;
        };
        const ui32 realmsInDc2 = countRealmsInDc2(baseConfig, TDataCenter::INCLUDED);
        UNIT_ASSERT_VALUES_EQUAL(realmsInDc2, 4); // one realm in each mirror-3-dc group
        for (const auto& host : baseConfig.GetNode()) {
            auto *node = config->AddAllNodes();
            node->SetNodeId(host.GetNodeId());
            node->SetHost(host.GetHostKey().GetFqdn());
            node->SetPort(host.GetHostKey().GetIcPort());
            node->MutableLocation()->CopyFrom(host.GetLocation());
        }
        auto *dc = config->MutableDataCenterStates()->AddDataCenter();
        dc->SetName("2");
        dc->SetState(TDataCenter::EXCLUDED);
        dc = config->MutableDataCenterStates()->AddDataCenter();
        dc->SetName("1");
        dc->SetState(TDataCenter::INCLUDED);

        previousFilter = env.Runtime->SetEventFilter([config, &previousFilter](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                auto *message = event->Get<TEvNodeWardenStorageConfig>();
                message->Config = config;
                message->SelfManagementEnabled = true;
            }
            return previousFilter(runtime, event);
        });
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        const TInstant deadline = env.Runtime->GetCurrentTime() + env.Timeout;
        for (;;) {
            const ui32 pending = countRealmsInDc2(FetchBaseConfig(&env), TDataCenter::LEAVING);
            if (pending == realmsInDc2) {
                break;
            }
            UNIT_ASSERT_C(env.Runtime->GetCurrentTime() < deadline,
                "After restart BSC marked " << pending << " of " << realmsInDc2 << " realms in DC 2 as pending");
            env.Runtime->SimulateSleep(TDuration::Seconds(1));
        }
        env.CheckStates(env.ReadGroups(), TDataCenter::LEAVING);

        auto request = env.Define({{"1", TDataCenter::INCLUDED}, {"2", TDataCenter::EXCLUDED}});
        auto *command = request.MutableCommand(0)->MutableDefineDataCenterStates();
        auto result = env.Invoke(request);
        UNIT_ASSERT_C(result.GetSuccess(), result.DebugString());
        UNIT_ASSERT(ParseDataCenterStates(result.GetAppliedDataCenterStates()).value() == ParseDataCenterStates(command->GetDataCenter()).value());
        auto repeated = env.Invoke(request);
        UNIT_ASSERT(repeated.GetSuccess());
        UNIT_ASSERT(ParseDataCenterStates(repeated.GetAppliedDataCenterStates()).value() == ParseDataCenterStates(command->GetDataCenter()).value());
        command->MutableDataCenter(1)->SetState(TDataCenter::INCLUDED);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        command->MutableDataCenter(1)->SetState(TDataCenter::EXCLUDED);
        auto afterRestart = env.Invoke(request);
        UNIT_ASSERT(afterRestart.GetSuccess());
        UNIT_ASSERT(ParseDataCenterStates(afterRestart.GetAppliedDataCenterStates()).value() == ParseDataCenterStates(command->GetDataCenter()).value());
        env.CheckStates(env.ReadGroups(), TDataCenter::LEAVING);
        env.Runtime->SetEventFilter(previousFilter);
    }

    Y_UNIT_TEST(GroupStateSatellitePromotesAndPersists) {
        using TFailRealm = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env([](TTestActorRuntime& runtime) {
            runtime.SetRegistrationObserverFunc([](TTestActorRuntimeBase& runtime,
                    const TActorId& parent, const TActorId& actor) {
                TTestActorRuntimeBase::DefaultRegistrationObserver(runtime, parent, actor);
                if (runtime.FindActorName(actor).EndsWith("::TGroupStateActor")) {
                    runtime.EnableScheduleForActor(actor);
                }
            });
        });
        ui32 groupId = 0;
        ui32 initialGeneration = 0;
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetStoragePoolName() == "managed") {
                groupId = id;
                initialGeneration = group.GetGroupGeneration() + 1;
                break;
            }
        }
        UNIT_ASSERT(groupId);
        // Register VDisk service aliases: this fixture has no actual VDisk actors.
        const NKikimrBlobStorage::TBaseConfig config = FetchBaseConfig(&env);
        for (const NKikimrBlobStorage::TBaseConfig_TVSlot& slot : config.GetVSlot()) {
            if (slot.GetGroupId() != groupId) {
                continue;
            }
            const NKikimrBlobStorage::TVSlotId& location = slot.GetVSlotId();
            ui32 nodeIndex = 0;
            while (nodeIndex < env.Runtime->GetNodeCount() && env.Runtime->GetNodeId(nodeIndex) != location.GetNodeId()) {
                ++nodeIndex;
            }
            UNIT_ASSERT(nodeIndex < env.Runtime->GetNodeCount());
            const TActorId disk = env.Runtime->AllocateEdgeActor(nodeIndex);
            env.Runtime->RegisterService(MakeBlobStorageVDiskID(location.GetNodeId(), location.GetPDiskId(),
                location.GetVSlotId()), disk, nodeIndex);
        }
        const std::array<TFailRealm::EState, 3> initial{TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING};
        ui32 probes = 0;
        ui32 repairs = 0;
        std::unique_ptr<IEventHandle> pendingRepair;
        TTestActorRuntimeBase::TEventFilter previousFilter;
        previousFilter = env.Runtime->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvBlobStorage::EvVStatus) {
                const TEvBlobStorage::TEvVStatus* request = event->Get<TEvBlobStorage::TEvVStatus>();
                const TVDiskID disk = VDiskIDFromVDiskID(request->Record.GetVDiskID());
                if (disk.GroupID.GetRawId() == groupId) {
                    ++probes;
                    std::unique_ptr<TEvBlobStorage::TEvVStatusResult> result =
                        std::make_unique<TEvBlobStorage::TEvVStatusResult>(NKikimrProto::OK, disk, true, true, false, 1);
                    result->Record.SetDurabilityReplicated(true);
                    env.Runtime->Send(new IEventHandle(event->Sender, event->Recipient,
                        result.release(), 0, event->Cookie), 0, true);
                    return true;
                }
            }
            if (event->GetTypeRewrite() == NGroupSyncer::TEvRunMirror3dcRepair::EventType) {
                const auto& request = event->Get<NGroupSyncer::TEvRunMirror3dcRepair>()->Record;
                if (request.GetGroupId() == groupId) {
                    UNIT_ASSERT(!request.GetCancel());
                    UNIT_ASSERT(!pendingRepair);
                    ++repairs;
                    pendingRepair.reset(event.Release());
                    return true;
                }
            }
            return previousFilter(runtime, event);
        });
        auto completeRepair = [&](EMirror3dcGroupState expectedState) {
            for (ui32 attempt = 0; attempt < 10 && !pendingRepair; ++attempt) {
                env.Runtime->SimulateSleep(TDuration::Seconds(6));
            }
            UNIT_ASSERT(pendingRepair);
            const NKikimrBlobStorage::TGroupInfo pending = env.ReadGroups().at(groupId);
            UNIT_ASSERT_VALUES_EQUAL(ui32(pending.GetMirror3dcState()), ui32(expectedState));
            const auto& request = pendingRepair->Get<NGroupSyncer::TEvRunMirror3dcRepair>()->Record;
            UNIT_ASSERT_VALUES_EQUAL(request.GetGeneration(), pending.GetGroupGeneration());
            env.Runtime->SimulateSleep(TDuration::Seconds(12));
            UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(groupId).SerializeAsString(), pending.SerializeAsString());
            std::unique_ptr<NGroupSyncer::TEvRunMirror3dcRepairResult> result =
                std::make_unique<NGroupSyncer::TEvRunMirror3dcRepairResult>();
            result->Record.SetGroupId(groupId);
            result->Record.SetGeneration(request.GetGeneration());
            result->Record.SetStatus(NKikimrProto::OK);
            env.Runtime->Send(new IEventHandle(pendingRepair->Sender, pendingRepair->Recipient,
                result.release(), 0, pendingRepair->Cookie), 0, true);
            pendingRepair.reset();
        };
        auto start = env.SetGroupStates(groupId, initial, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        UNIT_ASSERT(env.Invoke(start).GetSuccess());
        auto premature = env.SetGroupStates(groupId, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED},
            NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1);
        premature.SetIgnoreGroupFailModelChecks(false);
        UNIT_ASSERT(!env.Invoke(premature).GetSuccess());
        completeRepair(NKikimrBlobStorage::TGroupState::DC_FAILURE);
        NKikimrBlobStorage::TGroupInfo promoted;
        for (ui32 attempt = 0; attempt < 10; ++attempt) {
            env.Runtime->SimulateSleep(TDuration::Seconds(6));
            promoted = env.ReadGroups().at(groupId);
            if (promoted.GetMirror3dcState() == NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1) {
                break;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(promoted.GetMirror3dcState()), static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV1));
        UNIT_ASSERT_VALUES_EQUAL(promoted.GetGroupGeneration(), initialGeneration + 1);
        UNIT_ASSERT_VALUES_EQUAL(probes, 9 + 6); // I/I/L confirmed the config, then I/I/X confirmed promotion.
        UNIT_ASSERT(env.Invoke(env.SetPoolTargetInvariant(1, NKikimrBlobStorage::TGroupState::INVARIANT_2)).GetSuccess());
        completeRepair(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2_PENDING);
        for (ui32 attempt = 0; attempt < 10; ++attempt) {
            env.Runtime->SimulateSleep(TDuration::Seconds(6));
            promoted = env.ReadGroups().at(groupId);
            if (promoted.GetMirror3dcState() == NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2) {
                break;
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(promoted.GetMirror3dcState()), static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2));
        UNIT_ASSERT_VALUES_EQUAL(ui32(promoted.GetRings(0).GetState()), ui32(TFailRealm::INCLUDED));
        UNIT_ASSERT_VALUES_EQUAL(ui32(promoted.GetRings(1).GetState()), ui32(TFailRealm::INCLUDED));
        UNIT_ASSERT_VALUES_EQUAL(ui32(promoted.GetRings(2).GetState()), ui32(TFailRealm::EXCLUDED));
        UNIT_ASSERT_VALUES_EQUAL(promoted.GetGroupGeneration(), initialGeneration + 3);
        UNIT_ASSERT_VALUES_EQUAL(probes, 9 + 6 + 6 + 6);
        UNIT_ASSERT_VALUES_EQUAL(repairs, 2);
        // A delayed proposal for the previous generation must not overwrite the new state.
        NKikimrBlobStorage::TConfigRequest stale = env.SetGroupStates(groupId, initial, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        stale.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->SetExpectedGroupGeneration(initialGeneration);
        const NKikimrBlobStorage::TConfigResponse rejected = env.Invoke(stale);
        UNIT_ASSERT(!rejected.GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(ui32(rejected.GetStatus(0).GetFailReason()),
            ui32(NKikimrBlobStorage::TConfigResponse::TStatus::kGroupGenerationMismatch));
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(groupId).SerializeAsString(), promoted.SerializeAsString());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(groupId).SerializeAsString(), promoted.SerializeAsString());
        env.Runtime->SetEventFilter(previousFilter);
    }

    Y_UNIT_TEST(PoolTargetInvariantPersistsAndResets) {
        using NKikimrBlobStorage::TGroupState;
        using TFailRealm = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        ui32 id = 0;
        for (const auto& [groupId, group] : env.ReadGroups()) {
            if (group.GetStoragePoolName() == "managed") {
                id = groupId;
                break;
            }
        }
        UNIT_ASSERT(id);
        const auto initial = env.ReadGroups().at(id);
        UNIT_ASSERT(env.ReadPool().GetSettings().GetTargetInvariant() == TGroupState::NO_INVARIANT);
        UNIT_ASSERT(!env.Invoke(env.SetPoolTargetInvariant(1, static_cast<TGroupState::ETargetInvariant>(77))).GetSuccess());
        UNIT_ASSERT(!env.Invoke(env.SetPoolTargetInvariant(3, TGroupState::INVARIANT_2)).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetPoolTargetInvariant(1, TGroupState::INVARIANT_2)).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(id).SerializeAsString(), initial.SerializeAsString());
        UNIT_ASSERT(env.ReadPool().GetSettings().GetTargetInvariant() == TGroupState::INVARIANT_2);
        UNIT_ASSERT(!env.ReadPool(2).GetSettings().HasTargetInvariant());
        auto request = env.SetGroupStates(id, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED}, TGroupState::DC_FAILURE_INV2_PENDING);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        auto pending = env.ReadGroups().at(id);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(pending.GetMirror3dcState()), static_cast<ui32>(TGroupState::DC_FAILURE_INV2_PENDING));
        // An idempotent request explicitly preserves PENDING and the physical roles.
        UNIT_ASSERT(env.Invoke(env.SetGroupStates(id, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::EXCLUDED}, TGroupState::DC_FAILURE_INV2_PENDING)).GetSuccess());
        pending = env.ReadGroups().at(id);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(pending.GetMirror3dcState()), static_cast<ui32>(TGroupState::DC_FAILURE_INV2_PENDING));
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(id).SerializeAsString(), pending.SerializeAsString());
        UNIT_ASSERT(env.ReadPool().GetSettings().GetTargetInvariant() == TGroupState::INVARIANT_2);
        UNIT_ASSERT(env.Invoke(env.SetPoolTargetInvariant(1, std::nullopt)).GetSuccess());
        UNIT_ASSERT(!env.ReadPool().GetSettings().HasTargetInvariant());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(id).SerializeAsString(), pending.SerializeAsString());
    }

    Y_UNIT_TEST(ForceGroupFailRealmStatesOnlyUpdatesTarget) {
        using TFailRealm = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        const TMap<ui32, NKikimrBlobStorage::TGroupInfo> before = env.ReadGroups();
        ui32 groupId = 0;
        for (const auto& [id, group] : before) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                groupId = id;
                break;
            }
        }
        UNIT_ASSERT(groupId);
        const std::array<TFailRealm::EState, 3> states{TFailRealm::INCLUDED, TFailRealm::EXCLUDED, TFailRealm::RECOVERING};
        const NKikimrBlobStorage::TConfigRequest request = env.SetGroupStates(groupId, states, NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1);
        const NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        const TMap<ui32, NKikimrBlobStorage::TGroupInfo> after = env.ReadGroups();
        for (const auto& [id, group] : after) {
            if (id == groupId) {
                UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), before.at(id).GetGroupGeneration() + 1);
                for (ui32 realm = 0; realm < 3; ++realm) {
                    UNIT_ASSERT_VALUES_EQUAL(ui32(group.GetRings(realm).GetState()), ui32(states[realm]));
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
            }
        }
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(groupId).GetGroupGeneration(),
            after.at(groupId).GetGroupGeneration() + 1);
        const auto beforeInvalid = env.ReadGroups().at(groupId);
        // Force bypasses graph edges, but still requires a valid group configuration.
        UNIT_ASSERT(!env.Invoke(env.SetGroupStates(groupId,
            {TFailRealm::RECOVERING, TFailRealm::RECOVERING, TFailRealm::RECOVERING}, NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV1)).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(groupId).SerializeAsString(),
            beforeInvalid.SerializeAsString());
    }

    Y_UNIT_TEST(ForceGroupFailRealmStatesValidationAndRollback) {
        using TFailRealm = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        const TMap<ui32, NKikimrBlobStorage::TGroupInfo> before = env.ReadGroups();
        ui32 groupId = 0;
        ui32 blockGroupId = 0;
        for (const auto& [id, group] : before) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                groupId = id;
            } else {
                blockGroupId = id;
            }
        }
        UNIT_ASSERT(groupId && blockGroupId);
        NKikimrBlobStorage::TConfigRequest shortRequest = env.SetGroupStates(groupId,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        shortRequest.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->MutableFailRealmStates()->RemoveLast();
        NKikimrBlobStorage::TConfigRequest invalidRequest = env.SetGroupStates(groupId,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        invalidRequest.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->SetFailRealmStates(0,
            static_cast<NKikimrBlobStorage::TDataCenterState::EState>(77));
        NKikimrBlobStorage::TConfigRequest missingId = env.SetGroupStates(groupId,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        missingId.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->ClearGroupId();
        NKikimrBlobStorage::TConfigRequest duplicate = env.SetGroupStates(groupId,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        NKikimrBlobStorage::TDefineGroupState* definitions =
            duplicate.MutableCommand(0)->MutableDefineGroupState();
        const NKikimrBlobStorage::TDefineGroupState::TGroupDefinition definition = definitions->GetGroups(0);
        *definitions->AddGroups() = definition;
        for (const NKikimrBlobStorage::TConfigRequest& request : {
                shortRequest, invalidRequest, missingId, duplicate,
                env.SetGroupStates(0, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE),
                env.SetGroupStates(blockGroupId, {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE)}) {
            const NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
        }
        NKikimrBlobStorage::TConfigRequest request = env.SetGroupStates(groupId,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE);
        request.SetRollback(true);
        UNIT_ASSERT(env.Invoke(request).GetRollbackSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
        // Rollback must not leave forced realm states behind.
        UNIT_ASSERT(env.Invoke(env.Define({{"2", TDataCenterStatesEnv::TDataCenter::EXCLUDED}})).GetSuccess());
        env.CheckStates(env.ReadGroups(), TFailRealm::LEAVING);
    }

    Y_UNIT_TEST(DataCenterTargetFencesDelayedProposal) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        TDataCenterStatesEnv env;
        auto before = env.ReadGroups();
        TVector<THolder<IEventHandle>> delayed;
        TTestActorRuntimeBase::TEventFilter previous;
        previous = env.Runtime->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == NGroupSyncer::TEvGroupState::EvPropose) {
                delayed.emplace_back(event.Release());
                return true;
            }
            return previous(runtime, event);
        });
        UNIT_ASSERT(env.Invoke(env.Define({{"2", DC::EXCLUDED}})).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
        UNIT_ASSERT_VALUES_EQUAL(delayed.size(), 4);
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess());
        env.Runtime->SetEventFilter(previous);
        for (auto& event : delayed) {
            env.Runtime->Send(event.Release(), 0, true);
        }
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
    }

    Y_UNIT_TEST(DataCenterTargetQueuesSecondExclusionUntilFirstRepair) {
        using TDataCenter = TDataCenterStatesEnv::TDataCenter;
        using NKikimrBlobStorage::TGroupState;
        TDataCenterStatesEnv env;
        UNIT_ASSERT(env.Invoke(env.SetPoolTargetInvariant(1, TGroupState::INVARIANT_2)).GetSuccess());
        auto pool = env.ReadPool();
        pool.SetNumGroups(pool.GetNumGroups() + 1);
        NKikimrBlobStorage::TConfigRequest grow;
        grow.AddCommand()->MutableDefineStoragePool()->CopyFrom(pool);
        UNIT_ASSERT(env.Invoke(grow).GetSuccess());
        UNIT_ASSERT(env.ReadPool().GetSettings().GetTargetInvariant() == TGroupState::INVARIANT_2);
        const auto before = env.ReadGroups();
        ui32 targetGroup = 0;
        for (const auto& [id, group] : before) {
            if (group.GetStoragePoolName() == "managed") {
                targetGroup = id;
                break;
            }
        }
        UNIT_ASSERT(targetGroup);
        TVector<EMirror3dcGroupState> proposals;
        using TEvPropose = NGroupSyncer::TEvGroupState::TEvPropose;
        TTestActorRuntimeBase::TEventFilter previous;
        previous = env.Runtime->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvPropose::EventType && event->Get<TEvPropose>()->GroupId == targetGroup) {
                proposals.push_back(event->Get<TEvPropose>()->Next.State);
            }
            return previous(runtime, event);
        });
        auto request = env.Define({{"1", TDataCenter::EXCLUDED}, {"2", TDataCenter::EXCLUDED}});
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                UNIT_ASSERT_VALUES_EQUAL(ui32(group.GetMirror3dcState()), ui32(TGroupState::DC_FAILURE));
                UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), before.at(id).GetGroupGeneration() + 1);
            }
        }
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(1)).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                EMirror3dcGroupState expected = group.GetStoragePoolName() == "managed"
                    ? TGroupState::DC_SOLO_INV2_PENDING : TGroupState::DC_SOLO_INV1;
                UNIT_ASSERT_VALUES_EQUAL(ui32(group.GetMirror3dcState()), ui32(expected));
            }
        }
        env.Runtime->SetEventFilter(previous);
        const TVector<EMirror3dcGroupState> expected = {TGroupState::DC_FAILURE, TGroupState::DC_SOLO_INV1, TGroupState::DC_SOLO_INV2_PENDING};
        UNIT_ASSERT(proposals == expected);
    }

    Y_UNIT_TEST(DataCenterReturnSupersedesDelayedInvariantPromotion) {
        using NKikimrBlobStorage::TGroupState;
        using TDataCenter = TDataCenterStatesEnv::TDataCenter;
        using TEvPropose = NGroupSyncer::TEvGroupState::TEvPropose;
        TDataCenterStatesEnv env;
        UNIT_ASSERT(env.Invoke(env.Define({{"2", TDataCenter::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(1)).GetSuccess());
        const auto groups = env.ReadGroups();
        const auto* entry = FindIfPtr(groups, [](const auto& item) {
            return item.second.GetStoragePoolName() == "managed"
                && item.second.GetMirror3dcState() == TGroupState::DC_FAILURE_INV1;
        });
        UNIT_ASSERT(entry);
        const ui32 id = entry->first;
        const auto& initial = entry->second;
        TVector<THolder<IEventHandle>> delayed;
        TTestActorRuntimeBase::TEventFilter previous;
        previous = env.Runtime->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvPropose::EventType && event->Get<TEvPropose>()->GroupId == id) {
                delayed.emplace_back(event.Release());
                return true;
            }
            return previous(runtime, event);
        });
        UNIT_ASSERT(env.Invoke(env.SetPoolTargetInvariant(1, TGroupState::INVARIANT_2)).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(id).GetGroupGeneration(), initial.GetGroupGeneration());
        UNIT_ASSERT_VALUES_EQUAL(delayed.size(), 1);
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(id).GetGroupGeneration(), initial.GetGroupGeneration());
        env.Runtime->SetEventFilter(previous);
        UNIT_ASSERT_VALUES_EQUAL(delayed.size(), 2);
        UNIT_ASSERT(delayed[0]->Get<TEvPropose>()->Next.State == TGroupState::DC_FAILURE_INV2_PENDING);
        UNIT_ASSERT(delayed[1]->Get<TEvPropose>()->Next.State == TGroupState::DC_RECOVERY_INV1);
        // Both proposals refer to the same generation. Revalidate the target at commit.
        env.Runtime->Send(delayed[0].Release(), 0, true);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(id).SerializeAsString(), initial.SerializeAsString());
        env.Runtime->Send(delayed[1].Release(), 0, true);
        const auto returning = env.ReadGroups().at(id);
        UNIT_ASSERT(returning.GetMirror3dcState() == TGroupState::DC_RECOVERY_INV1);
        UNIT_ASSERT_VALUES_EQUAL(returning.GetGroupGeneration(), initial.GetGroupGeneration() + 1);
    }

    Y_UNIT_TEST(DataCenterTargetDrivesSoloTransition) {
        using TDataCenter = TDataCenterStatesEnv::TDataCenter;
        TDataCenterStatesEnv env;
        UNIT_ASSERT(env.Invoke(env.Define({{"2", TDataCenter::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(2)).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.Define({{"1", TDataCenter::EXCLUDED}, {"2", TDataCenter::EXCLUDED}})).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(group.GetMirror3dcState()), static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_SOLO_INV2));
            }
        }
        NKikimrBlobStorage::TConfigRequest returnRealm = env.Define({{"2", TDataCenter::EXCLUDED}});
        UNIT_ASSERT(env.Invoke(returnRealm).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(group.GetMirror3dcState()), static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_SOLO_RECOVERY_INV2_PENDING));
            }
        }
        NKikimrBlobStorage::TConfigRequest excludeReturnedRealm = env.Define(
            {{"1", TDataCenter::EXCLUDED}, {"2", TDataCenter::EXCLUDED}});
        UNIT_ASSERT(env.Invoke(excludeReturnedRealm).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(group.GetMirror3dcState()), static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_SOLO_INV2));
            }
        }
    }

    Y_UNIT_TEST(DataCenterTargetCannotExcludeLastRealm) {
        using TDataCenter = TDataCenterStatesEnv::TDataCenter;
        TDataCenterStatesEnv env;
        UNIT_ASSERT(env.Invoke(env.Define({{"2", TDataCenter::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(1)).GetSuccess());
        NKikimrBlobStorage::TConfigRequest solo = env.Define(
            {{"1", TDataCenter::EXCLUDED}, {"2", TDataCenter::EXCLUDED}});
        UNIT_ASSERT(env.Invoke(solo).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                ui32 excluded = 0;
                for (const auto& realm : group.GetRings()) {
                    excluded += IsExcluded(realm.GetState());
                }
                UNIT_ASSERT_VALUES_EQUAL(excluded, 2);
                UNIT_ASSERT_VALUES_EQUAL(static_cast<ui32>(group.GetMirror3dcState()),
                    static_cast<ui32>(NKikimrBlobStorage::TGroupState::DC_SOLO_INV1));
            }
        }
        const auto before = env.ReadGroups();
        NKikimrBlobStorage::TConfigRequest excludeAll;
        TSet<TString> dataCenters;
        for (const auto& [nodeId, dataCenter] : env.NodeDataCenters) {
            dataCenters.insert(dataCenter);
        }
        NKikimrBlobStorage::TDefineDataCenterStates* command = excludeAll.AddCommand()->MutableDefineDataCenterStates();
        for (const TString& dataCenter : dataCenters) {
            NKikimrBlobStorage::TDataCenterStates::TDataCenter* item = command->AddDataCenter();
            item->SetName(dataCenter);
            item->SetState(TDataCenter::EXCLUDED);
        }
        excludeAll.SetIgnoreGroupFailModelChecks(true);
        UNIT_ASSERT(env.Invoke(excludeAll).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
    }

    Y_UNIT_TEST(DataCenterStatesTransitions) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        using R = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        auto previous = env.ReadGroups();
        UNIT_ASSERT_VALUES_EQUAL(previous.size(), 5);
        const auto included = env.Invoke(env.Define({{"2", DC::INCLUDED}}));
        UNIT_ASSERT_C(included.GetSuccess(), included.DebugString());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), previous.at(id).SerializeAsString());
        }
        for (const auto& [request, expected] : {
                std::pair{env.Define({{"2", DC::EXCLUDED}}), R::LEAVING},
                std::pair{env.Define({{"2", DC::INCLUDED}}), R::INCLUDED}}) {
            auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            const auto updated = env.ReadGroups();
            env.CheckStates(updated, expected);
            for (const auto& [id, group] : updated) {
                const bool mirror = group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc;
                UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), previous.at(id).GetGroupGeneration() + mirror);
            }
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            for (const auto& [id, group] : env.ReadGroups()) {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), updated.at(id).SerializeAsString());
            }
            previous = updated;
        }
        const auto response = env.Invoke(env.CompleteRecovery());
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        env.CheckStates(env.ReadGroups(), R::INCLUDED);
    }

    Y_UNIT_TEST(DataCenterReincludeLastRealmDropsTwoCopyGuarantees) {
        using TDataCenter = TDataCenterStatesEnv::TDataCenter;
        using TFailRealm = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        TSet<TString> dataCenters;
        for (const auto& [nodeId, dataCenter] : env.NodeDataCenters) {
            dataCenters.insert(dataCenter);
        }
        UNIT_ASSERT_VALUES_EQUAL(dataCenters.size(), 3);
        for (const TString& dataCenter : dataCenters) {
            UNIT_ASSERT(env.Invoke(env.Define({{dataCenter, TDataCenter::EXCLUDED}})).GetSuccess());
            UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(1)).GetSuccess());
            UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(2)).GetSuccess());
            const TMap<ui32, NKikimrBlobStorage::TGroupInfo> before = env.ReadGroups();
            const NKikimrBlobStorage::TConfigResponse response =
                env.Invoke(env.Define({{dataCenter, TDataCenter::INCLUDED}}));
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            const TMap<ui32, NKikimrBlobStorage::TGroupInfo> after = env.ReadGroups();
            for (const auto& [groupId, group] : after) {
                if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                    UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(groupId).SerializeAsString());
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), before.at(groupId).GetGroupGeneration() + 1);
                for (const NKikimrBlobStorage::TGroupInfo::TFailRealm& realm : group.GetRings()) {
                    const ui32 nodeId = realm.GetFailDomains(0).GetVDiskLocations(0).GetNodeID();
                    const TFailRealm::EState expected = env.NodeDataCenters.at(nodeId) == dataCenter
                        ? TFailRealm::RECOVERING : TFailRealm::INCLUDED;
                    UNIT_ASSERT_VALUES_EQUAL(ui32(realm.GetState()), ui32(expected));
                }
            }
            RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
            for (const auto& [groupId, group] : env.ReadGroups()) {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), after.at(groupId).SerializeAsString());
            }
            UNIT_ASSERT(env.Invoke(env.CompleteRecovery()).GetSuccess());
            env.CheckStates(env.ReadGroups(), TFailRealm::INCLUDED);
        }
    }

    Y_UNIT_TEST(DataCenterStatesAndFailRealmStatesArePersisted) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        using R = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        UNIT_ASSERT(env.Invoke(env.Define({{"2", DC::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(1)).GetSuccess());
        const auto before = env.ReadGroups();
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
        auto pool = env.ReadPool();
        pool.SetNumGroups(pool.GetNumGroups() + 1);
        NKikimrBlobStorage::TConfigRequest allocate;
        *allocate.AddCommand()->MutableDefineStoragePool() = pool;
        const auto response = env.Invoke(allocate);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        auto groups = env.ReadGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), before.size() + 1);
        for (const auto& [id, group] : groups) {
            if (before.contains(id)) {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
            } else {
                env.CheckStates({{id, group}}, R::LEAVING);
            }
        }
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess());
        groups = env.ReadGroups();
        for (const auto& [id, group] : groups) {
            if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                continue;
            }
            for (const auto& realm : group.GetRings()) {
                const auto node = realm.GetFailDomains(0).GetVDiskLocations(0).GetNodeID();
                const auto expected = before.contains(id) && env.NodeDataCenters.at(node) == "2" ? R::RECOVERING : R::INCLUDED;
                UNIT_ASSERT_VALUES_EQUAL(ui32(realm.GetState()), ui32(expected));
            }
        }
    }

    Y_UNIT_TEST(DataCenterStatesValidationAndRollback) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        TDataCenterStatesEnv env;
        const auto before = env.ReadGroups();
        auto unknownState = env.Define({});
        // DataCenter { Name: "2" State: 77 }
        UNIT_ASSERT(unknownState.MutableCommand(0)->MutableDefineDataCenterStates()->ParseFromString(
            TString("\x0a\x05\x0a\x01" "2" "\x10\x4d", 7)));
        for (const auto& request : {
                env.Define({{"", DC::EXCLUDED}}),
                env.Define({{"2", DC::EXCLUDED}, {"2", DC::INCLUDED}}),
                unknownState}) {
            UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        }
        auto missingState = env.Define({{"2", DC::EXCLUDED}});
        missingState.MutableCommand(0)->MutableDefineDataCenterStates()->MutableDataCenter(0)->ClearState();
        UNIT_ASSERT(!env.Invoke(missingState).GetSuccess());
        for (auto request : {env.Define({{"2", DC::EXCLUDED}}), env.DefineRealms(before)}) {
            request.SetRollback(true);
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetRollbackSuccess(), response.DebugString());
        }
        auto request = env.Define({{"2", DC::EXCLUDED}});
        request.AddCommand()->MutableDeleteStoragePool()->SetBoxId(999);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
    }

    Y_UNIT_TEST(DataCenterStatesSequentialFailoverAndRecovery) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        using R = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        UNIT_ASSERT(env.Invoke(env.Define({{"2", DC::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(1)).GetSuccess());
        auto excludeSecond = env.Define({{"1", DC::EXCLUDED}, {"2", DC::EXCLUDED}});
        excludeSecond.SetIgnoreDegradedGroupsChecks(true);
        UNIT_ASSERT(env.Invoke(excludeSecond).GetSuccess());
        UNIT_ASSERT(env.Invoke(excludeSecond).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess()); // The actor returns one realm at a time.
        UNIT_ASSERT(env.Invoke(env.Define({{"1", DC::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.Define({{"2", DC::EXCLUDED}})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.CompleteRecovery()).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.SetCopyGuarantee(2)).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess());
        UNIT_ASSERT(env.Invoke(env.CompleteRecovery()).GetSuccess());
        env.CheckStates(env.ReadGroups(), R::INCLUDED);
    }

    Y_UNIT_TEST(DataCenterStatesForceAndManualRepair) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        using R = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        auto groups = env.ReadGroups();
        for (auto& [id, group] : groups) {
            if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                continue;
            }
            group.SetMirror3dcState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
            for (auto& realm : *group.MutableRings()) {
                const auto node = realm.GetFailDomains(0).GetVDiskLocations(0).GetNodeID();
                if (env.NodeDataCenters.at(node) == "2") {
                    realm.SetState(R::LEAVING);
                }
            }
        }
        UNIT_ASSERT(env.Invoke(env.DefineRealms(groups)).GetSuccess());
        auto exclude = env.Define({{"2", DC::EXCLUDED}});
        const auto beforeExclude = env.ReadGroups();
        // Excluding a Leaving realm is an idempotent transition, without force.
        UNIT_ASSERT(env.Invoke(exclude).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), beforeExclude.at(id).GetGroupGeneration());
        }

        auto repair = env.SetCopyGuarantee(0);
        for (auto& definition : *repair.MutableCommand(0)->MutableDefineGroupState()->MutableGroups()) {
            definition.SetGroupState(NKikimrBlobStorage::TGroupState::NORMAL);
            for (int realm = 0; realm < 3; ++realm) {
                definition.SetFailRealmStates(realm, NKikimrBlobStorage::TDataCenterState::INCLUDED);
            }
        }
        repair.SetIgnoreGroupFailModelChecks(true);
        UNIT_ASSERT(env.Invoke(repair).GetSuccess());
        env.CheckStates(env.ReadGroups(), R::LEAVING);
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess());
        env.CheckStates(env.ReadGroups(), R::INCLUDED);
    }

    Y_UNIT_TEST(DataCenterStatesUseEveryVDiskLocation) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        using R = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        const auto before = env.ReadGroups();
        ui32 selectedNode = 0;
        for (const auto& [id, group] : before) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                // Select a disk outside the first fail domain, to exercise aggregation across the entire realm.
                selectedNode = group.GetRings(0).GetFailDomains(2).GetVDiskLocations(0).GetNodeID();
                break;
            }
        }
        UNIT_ASSERT(selectedNode);
        NKikimrBlobStorage::TStorageConfig hostConfig;
        for (const auto& [host, port, id] : env.GetNodes()) {
            auto* node = hostConfig.AddAllNodes();
            node->SetHost(host);
            node->SetPort(port);
            node->SetNodeId(id);
            node->MutableLocation()->SetDataCenter(id == selectedNode ? "isolated" : env.NodeDataCenters.at(id));
        }
        env.UpdateHostLocations(std::make_shared<THostRecordMapImpl>(hostConfig));
        auto previous = before;
        for (const auto& [dcState, expected] : {std::pair{DC::EXCLUDED, R::LEAVING}, std::pair{DC::INCLUDED, R::INCLUDED}}) {
            const auto response = env.Invoke(env.Define({{"isolated", dcState}}));
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            const auto updated = env.ReadGroups();
            for (const auto& [id, group] : updated) {
                bool affected = false;
                for (const auto& realm : group.GetRings()) {
                    bool containsSelected = false;
                    for (const auto& domain : realm.GetFailDomains()) {
                        for (const auto& location : domain.GetVDiskLocations()) {
                            containsSelected |= location.GetNodeID() == selectedNode;
                        }
                    }
                    if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                        UNIT_ASSERT_VALUES_EQUAL(ui32(realm.GetState()), ui32(containsSelected ? expected : R::INCLUDED));
                        affected |= containsSelected;
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), previous.at(id).GetGroupGeneration() + affected);
            }
            previous = updated;
        }

        UNIT_ASSERT(env.Invoke(env.CompleteRecovery()).GetSuccess());
        const TString& originalDataCenter = env.NodeDataCenters.at(selectedNode);
        const auto checkStates = [&](R::EState selected, R::EState other) {
            for (const auto& [id, group] : env.ReadGroups()) {
                if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                    continue;
                }
                for (const auto& realm : group.GetRings()) {
                    bool containsSelected = false;
                    bool containsOriginalDataCenter = false;
                    for (const auto& domain : realm.GetFailDomains()) {
                        for (const auto& location : domain.GetVDiskLocations()) {
                            containsSelected |= location.GetNodeID() == selectedNode;
                            containsOriginalDataCenter |= env.NodeDataCenters.at(location.GetNodeID()) == originalDataCenter;
                        }
                    }
                    const R::EState expected = containsSelected ? selected : containsOriginalDataCenter ? other : R::INCLUDED;
                    UNIT_ASSERT_VALUES_EQUAL(ui32(realm.GetState()), ui32(expected));
                }
            }
        };
        for (const TString& retained : {originalDataCenter, TString("isolated")}) {
            auto response = env.Invoke(env.Define({{originalDataCenter, DC::EXCLUDED}, {"isolated", DC::EXCLUDED}}));
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            checkStates(R::LEAVING, R::LEAVING);
            const auto request = env.Define({{retained, DC::EXCLUDED}});
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            // Returning only one DC leaves a shared realm pending.
            checkStates(R::LEAVING, retained == originalDataCenter ? R::LEAVING : R::INCLUDED);
            const auto beforeRepeat = env.ReadGroups();
            UNIT_ASSERT(env.Invoke(request).GetSuccess());
            for (const auto& [id, group] : env.ReadGroups()) {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), beforeRepeat.at(id).SerializeAsString());
            }
        }
        // Opposite DC transitions in the same realm are resolved by the worst final state.
        auto response = env.Invoke(env.Define({{originalDataCenter, DC::EXCLUDED}}));
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkStates(R::LEAVING, R::LEAVING);
        response = env.Invoke(env.Define({{"isolated", DC::EXCLUDED}}));
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkStates(R::LEAVING, R::INCLUDED);
        response = env.Invoke(env.Define({}));
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkStates(R::INCLUDED, R::INCLUDED);
    }

    Y_UNIT_TEST(DataCenterStatesAllowUndefinedDataCenters) {
        using DC = TDataCenterStatesEnv::TDataCenter;
        using R = TDataCenterStatesEnv::TFailRealm;
        TDataCenterStatesEnv env;
        for (const ui32 kind : {0u, 1u, 2u}) {
            NKikimrBlobStorage::TStorageConfig hostConfig;
            for (const auto& [host, port, id] : env.GetNodes()) {
                auto* node = hostConfig.AddAllNodes();
                node->SetHost(host);
                node->SetPort(port);
                node->SetNodeId(id);
                node->MutableLocation()->SetDataCenter(env.NodeDataCenters.at(id));
                if (env.NodeDataCenters.at(id) == "2") {
                    if (kind == 0) {
                        node->MutableLocation()->ClearDataCenter();
                    } else {
                        node->MutableLocation()->SetDataCenter(kind == 1 ? "" : "unlisted");
                    }
                }
            }
            env.UpdateHostLocations(std::make_shared<THostRecordMapImpl>(hostConfig));
            auto response = env.Invoke(env.Define({{"1", DC::EXCLUDED}}));
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            env.CheckStates(env.ReadGroups(), R::LEAVING, "1");
            response = env.Invoke(env.Define({}));
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            env.CheckStates(env.ReadGroups(), R::INCLUDED, "1");
            response = env.Invoke(env.CompleteRecovery());
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            env.CheckStates(env.ReadGroups(), R::INCLUDED);
        }
    }

    Y_UNIT_TEST(FirstPolicyReconcilesPreviouslyOverriddenGroup) {
        using TFailRealm = TDataCenterStatesEnv::TFailRealm;
        using TDataCenter = TDataCenterStatesEnv::TDataCenter;
        TDataCenterStatesEnv env;
        ui32 groupId = 0;
        for (const auto& [id, group] : env.ReadGroups()) {
            if (group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc) {
                groupId = id;
                break;
            }
        }
        UNIT_ASSERT(groupId);
        UNIT_ASSERT(env.Invoke(env.SetGroupStates(groupId,
            {TFailRealm::INCLUDED, TFailRealm::INCLUDED, TFailRealm::LEAVING}, NKikimrBlobStorage::TGroupState::DC_FAILURE)).GetSuccess());
        const NKikimrBlobStorage::TGroupInfo before = env.ReadGroups().at(groupId);
        UNIT_ASSERT(env.Invoke(env.Define({{"unrelated-dc", TDataCenter::EXCLUDED}})).GetSuccess());
        const auto reconciled = env.ReadGroups().at(groupId);
        UNIT_ASSERT_VALUES_EQUAL(ui32(reconciled.GetMirror3dcState()), ui32(NKikimrBlobStorage::TGroupState::NORMAL));
        UNIT_ASSERT_VALUES_EQUAL(reconciled.GetGroupGeneration(), before.GetGroupGeneration() + 1);
        UNIT_ASSERT(env.Invoke(env.Define({})).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadGroups().at(groupId).SerializeAsString(), reconciled.SerializeAsString());
    }

    Y_UNIT_TEST(FailRealmStatesOnlyUpdatesRequestedGroups) {
        TDataCenterStatesEnv env;
        const auto before = env.ReadGroups();
        auto request = env.DefineRealms(before);
        auto* definitions = request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups();
        while (definitions->size() > 1) {
            definitions->RemoveLast();
        }
        const auto groupId = definitions->Get(0).GetGroupId();
        definitions->Mutable(0)->SetFailRealmStates(0, NKikimrBlobStorage::TDataCenterState::LEAVING);
        definitions->Mutable(0)->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        const auto after = env.ReadGroups();
        for (const auto& [id, group] : after) {
            if (id == groupId) {
                UNIT_ASSERT_VALUES_EQUAL(ui32(group.GetRings(0).GetState()), ui32(TDataCenterStatesEnv::TFailRealm::LEAVING));
                UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), before.at(id).GetGroupGeneration() + 1);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
            }
        }
    }

    Y_UNIT_TEST(FailRealmStatesValidationAndAtomicity) {
        TDataCenterStatesEnv env;
        const auto before = env.ReadGroups();
        auto valid = env.DefineRealms(before);
        auto checkRejected = [&](NKikimrBlobStorage::TConfigRequest request) {
            for (bool force : {false, true}) {
                request.SetIgnoreGroupFailModelChecks(force);
                const auto response = env.Invoke(request);
                UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
            }
        };
        auto request = valid;
        request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->ClearGroupId();
        checkRejected(request);
        request = valid;
        request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->SetGroupId(0xffffffff);
        checkRejected(request);
        request = valid;
        auto* definitions = request.MutableCommand(0)->MutableDefineGroupState();
        definitions->AddGroups()->CopyFrom(definitions->GetGroups(0));
        checkRejected(request);
        for (int count : {0, 2, 4}) {
            request = valid;
            auto* definition = request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0);
            definition->ClearFailRealmStates();
            for (int i = 0; i < count; ++i) {
                definition->AddFailRealmStates(NKikimrBlobStorage::TDataCenterState::INCLUDED);
            }
            checkRejected(request);
        }
        request = valid;
        request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->ClearGroupState();
        checkRejected(request);
        request.SetIgnoreGroupFailModelChecks(true);
        checkRejected(request);
        request = valid;
        request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->SetFailRealmStates(0,
            static_cast<NKikimrBlobStorage::TDataCenterState::EState>(77));
        checkRejected(request);
        request = valid;
        for (const auto& [id, group] : before) {
            if (group.GetErasureSpecies() != TBlobStorageGroupType::ErasureMirror3dc) {
                request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0)->SetGroupId(id);
            }
        }
        checkRejected(request);
        // Valid definitions preceding a malformed definition must not be partially committed.
        request = valid;
        auto* first = request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups(0);
        first->SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE);
        first->SetFailRealmStates(0, NKikimrBlobStorage::TDataCenterState::LEAVING);
        request.MutableCommand(0)->MutableDefineGroupState()->AddGroups()->SetGroupId(0xffffffff);
        checkRejected(request);
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), before.at(id).SerializeAsString());
        }
    }

    Y_UNIT_TEST(FailRealmStatesIdempotencyAndForce) {
        TDataCenterStatesEnv env;
        const auto before = env.ReadGroups();
        auto request = env.DefineRealms(before);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        for (const auto& [id, group] : env.ReadGroups()) {
            const bool mirror = group.GetErasureSpecies() == TBlobStorageGroupType::ErasureMirror3dc;
            UNIT_ASSERT_VALUES_EQUAL(group.GetGroupGeneration(), before.at(id).GetGroupGeneration() + mirror);
        }
        for (auto& definition : *request.MutableCommand(0)->MutableDefineGroupState()->MutableGroups()) {
            definition.SetFailRealmStates(0, NKikimrBlobStorage::TDataCenterState::EXCLUDED);
            definition.SetGroupState(NKikimrBlobStorage::TGroupState::DC_FAILURE_INV2);
        }
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        request.SetIgnoreGroupFailModelChecks(true);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        const auto forced = env.ReadGroups();
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        for (const auto& [id, group] : env.ReadGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), forced.at(id).SerializeAsString());
        }
    }

    Y_UNIT_TEST(StoragePoolAdditionalPDiskFiltersNewLayoutsAndRepair) {
        TEnvironmentSetup env(24, 4);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        const TBaseConfig inventory = FetchBaseConfig(&env);
        std::map<ui32, TString> nodeDataCenters;
        for (const auto& node : inventory.GetNode()) {
            nodeDataCenters.emplace(node.GetNodeId(), node.GetLocation().GetDataCenter());
        }
        const TVector<TEnvironmentSetup::TNodeRecord> allNodes = env.GetNodes();
        TVector<TEnvironmentSetup::TNodeRecord> initialNodes;
        for (const TEnvironmentSetup::TNodeRecord& node : allNodes) {
            if (nodeDataCenters.at(std::get<2>(node)) != "4") {
                initialNodes.push_back(node);
            }
        }
        auto invoke = [&](const NKikimrBlobStorage::TConfigRequest& request) {
            const auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        };
        const TVector<TEnvironmentSetup::TPDiskDefinition> drives{{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}};
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "box", drives, initialNodes, request);
        env.DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, false, request, "mirror-3-dc");
        auto* targets = request.MutableCommand(request.CommandSize() - 1)->MutableDefineStoragePool()->AddAdditionalPDiskFilters();
        for (const char* name : {"1", "2", "3"}) {
            targets->AddFilters()->AddProperty()->MutableLocation()->SetDataCenter(name);
        }
        invoke(request);
        const TBaseConfig before = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 1);
        const auto& original = before.GetGroup(0);
        const auto source = std::find_if(original.GetVSlotId().begin(), original.GetVSlotId().end(), [&](const auto& slot) {
            return nodeDataCenters.at(slot.GetNodeId()) == "1";
        });
        UNIT_ASSERT(source != original.GetVSlotId().end());

        request.Clear();
        auto* change = request.AddCommand()->MutableUpdateStoragePoolPDiskFilters();
        auto* locations = change->AddAdditionalPDiskFilters();
        locations->SetPurpose(NKikimrBlobStorage::TPDiskFilterList::TargetLocations);
        change->SetBoxId(1);
        change->SetStoragePoolId(1);
        change->SetItemConfigGeneration(env.ReadPool().GetItemConfigGeneration());
        for (const char* name : {"2", "3", "4"}) {
            locations->AddFilters()->AddProperty()->MutableLocation()->SetDataCenter(name);
        }
        invoke(request);
        NKikimrBlobStorage::TConfigRequest grow;
        auto* pool = grow.AddCommand()->MutableDefineStoragePool();
        *pool = env.ReadPool();
        // A resize can replay an obsolete policy from its creation template.
        pool->MutableAdditionalPDiskFilters(0)->ClearFilters();
        pool->SetNumGroups(2);
        UNIT_ASSERT(!env.Invoke(grow).GetSuccess());
        const TBaseConfig failed = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(failed.GroupSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(failed.GetGroup(0).SerializeAsString(), original.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool().GetNumGroups(), 1);

        request.Clear();
        env.DefineBox(1, "box", drives, allNodes, request, 1);
        invoke(request);
        invoke(grow);
        const TBaseConfig after = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(after.GroupSize(), 2);
        for (const auto& group : after.GetGroup()) {
            if (group.GetGroupId() == original.GetGroupId()) {
                UNIT_ASSERT_VALUES_EQUAL(group.SerializeAsString(), original.SerializeAsString());
                continue;
            }
            std::set<TString> actual;
            for (const auto& slot : group.GetVSlotId()) {
                actual.insert(nodeDataCenters.at(slot.GetNodeId()));
            }
            const std::set<TString> expected{"2", "3", "4"};
            UNIT_ASSERT(actual == expected);

            const TVSlot slot = FindVSlot(after, group.GetVSlotId(0));
            request = MakeReassignRequest(slot, group.GetGroupGeneration());
            request.SetIgnoreGroupFailModelChecks(true); // This fixture does not run VDisks.
            invoke(request);
            const TVSlot moved = FindActiveVSlot(FetchBaseConfig(&env), slot);
            UNIT_ASSERT(!SameVSlotId(slot.GetVSlotId(), moved.GetVSlotId()));
            UNIT_ASSERT(expected.contains(nodeDataCenters.at(moved.GetVSlotId().GetNodeId())));
        }

        const TVSlot oldSlot = FindVSlot(before, *source);
        request = MakeReassignRequest(oldSlot, original.GetGroupGeneration());
        request.SetIgnoreGroupFailModelChecks(true); // This fixture does not run VDisks.
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        UNIT_ASSERT(SameVSlotId(oldSlot.GetVSlotId(), FindActiveVSlot(FetchBaseConfig(&env), oldSlot).GetVSlotId()));

        NKikimrBlobStorage::TConfigRequest reset;
        auto* resetTargets = reset.AddCommand()->MutableUpdateStoragePoolPDiskFilters();
        resetTargets->SetBoxId(1);
        resetTargets->SetStoragePoolId(1);
        resetTargets->SetItemConfigGeneration(env.ReadPool().GetItemConfigGeneration());
        resetTargets->AddResetPurposes(NKikimrBlobStorage::TPDiskFilterList::TargetLocations);
        invoke(reset);
        invoke(request);
        const TVSlot replacement = FindActiveVSlot(FetchBaseConfig(&env), oldSlot);
        UNIT_ASSERT(!SameVSlotId(oldSlot.GetVSlotId(), replacement.GetVSlotId()));
        UNIT_ASSERT_VALUES_EQUAL(nodeDataCenters.at(replacement.GetVSlotId().GetNodeId()), "1");
    }

    Y_UNIT_TEST(StoragePoolAdditionalPDiskFiltersMatchEveryList) {
        using TPool = TBlobStorageController::TStoragePoolInfo;
        NKikimrBlobStorage::TDefineStoragePool pool;
        pool.AddPDiskFilter()->AddProperty()->SetType(NKikimrBlobStorage::ROT);
        pool.AddPDiskFilter()->AddProperty()->SetType(NKikimrBlobStorage::SSD);
        auto* locations = pool.AddAdditionalPDiskFilters();
        for (const char* dc : {"dc1", "dc2"}) {
            locations->AddFilters()->AddProperty()->MutableLocation()->SetDataCenter(dc);
        }
        auto* properties = pool.AddAdditionalPDiskFilters();
        properties->SetPurpose(static_cast<NKikimrBlobStorage::TPDiskFilterList::EPurpose>(42));
        properties->AddFilters()->AddProperty()->SetKind(7);
        properties->AddFilters()->AddProperty()->SetSharedWithOs(false);
        const TPool::TPlacementFilters filters = TPool::GetPlacementFilters(pool);
        const TPool::TPlacementFilters decoded = TPool::TPlacementFilters::Deserialize(filters.Serialize());
        for (const TPool::TPlacementFilters* matcher : {&filters, &decoded}) {
            UNIT_ASSERT(matcher->Matches(NKikimrBlobStorage::ROT, 7, {}, {}, TNodeLocation("dc1")));
            UNIT_ASSERT(matcher->Matches(NKikimrBlobStorage::SSD, 8, false, {}, TNodeLocation("dc2")));
            UNIT_ASSERT(!matcher->Matches(NKikimrBlobStorage::NVME, 7, {}, {}, TNodeLocation("dc1")));
            UNIT_ASSERT(!matcher->Matches(NKikimrBlobStorage::ROT, 7, {}, {}, TNodeLocation("dc3")));
            UNIT_ASSERT(!matcher->Matches(NKikimrBlobStorage::ROT, 8, {}, {}, TNodeLocation("dc1")));
        }
        properties->ClearFilters();
        UNIT_ASSERT(!TPool::GetPlacementFilters(pool).Matches(NKikimrBlobStorage::ROT, 7, {}, {}, TNodeLocation("dc1")));
        pool.ClearAdditionalPDiskFilters();
        UNIT_ASSERT(TPool::GetPlacementFilters(pool).Matches(NKikimrBlobStorage::ROT, 7, {}, {}, TNodeLocation()));
        pool.ClearPDiskFilter();
        UNIT_ASSERT(!TPool::GetPlacementFilters(pool).Matches(NKikimrBlobStorage::ROT, 7, {}, {}, TNodeLocation()));
    }

    Y_UNIT_TEST(StoragePoolAdditionalPDiskFiltersPurposeUpdateAndRestart) {
        TDataCenterStatesEnv env;
        using TList = NKikimrBlobStorage::TPDiskFilterList;
        // A newer writer can supply a purpose this controller has no name for yet.
        constexpr TList::EPurpose futurePurpose = static_cast<TList::EPurpose>(42);
        NKikimrBlobStorage::TConfigRequest create;
        env.DefineStoragePool(1, 4, "managed-filters", 0, NKikimrBlobStorage::ROT, {}, create, "none");
        auto* definition = create.MutableCommand(0)->MutableDefineStoragePool();
        auto* future = definition->AddAdditionalPDiskFilters();
        future->SetPurpose(futurePurpose);
        future->AddFilters()->AddProperty()->SetType(NKikimrBlobStorage::ROT);
        definition->AddAdditionalPDiskFilters()->SetPurpose(futurePurpose);
        UNIT_ASSERT(!env.Invoke(create).GetSuccess());
        definition->MutableAdditionalPDiskFilters()->RemoveLast();
        UNIT_ASSERT(env.Invoke(create).GetSuccess());
        const auto original = env.ReadPool(4);
        NKikimrBlobStorage::TConfigRequest request;
        auto* update = request.AddCommand()->MutableUpdateStoragePoolPDiskFilters();
        update->SetBoxId(1);
        update->SetStoragePoolId(4);
        update->SetItemConfigGeneration(original.GetItemConfigGeneration());
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), original.SerializeAsString());
        auto* targets = update->AddAdditionalPDiskFilters();
        targets->SetPurpose(TList::TargetLocations);
        targets->AddFilters()->AddProperty()->SetKind(7);
        targets->AddFilters()->AddProperty()->SetKind(8);
        const auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        const auto stored = env.ReadPool(4);
        UNIT_ASSERT_VALUES_EQUAL(stored.AdditionalPDiskFiltersSize(), 2);
        UNIT_ASSERT(stored.GetAdditionalPDiskFilters(0).GetPurpose() == TList::TargetLocations);
        UNIT_ASSERT_VALUES_EQUAL(stored.GetAdditionalPDiskFilters(0).FiltersSize(), 2);
        const auto& originalFuture = original.GetAdditionalPDiskFilters(0);
        UNIT_ASSERT_VALUES_EQUAL(stored.GetAdditionalPDiskFilters(1).SerializeAsString(), originalFuture.SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(stored.GetItemConfigGeneration(), original.GetItemConfigGeneration() + 1);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        update->SetItemConfigGeneration(stored.GetItemConfigGeneration());
        targets->MutableFilters()->SwapElements(0, 1);
        *update->AddAdditionalPDiskFilters() = originalFuture;
        update->MutableAdditionalPDiskFilters()->SwapElements(0, 1);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), stored.SerializeAsString());

        update->ClearAdditionalPDiskFilters();
        update->AddAdditionalPDiskFilters()->SetPurpose(TList::TargetLocations);
        update->AddAdditionalPDiskFilters()->AddFilters()->AddProperty()->SetKind(9);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        update->MutableAdditionalPDiskFilters()->RemoveLast();
        update->AddResetPurposes(TList::TargetLocations);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        update->ClearResetPurposes();
        auto* other = update->AddAdditionalPDiskFilters();
        other->SetPurpose(futurePurpose);
        auto* invalid = other->AddFilters();
        invalid->AddProperty()->SetKind(8);
        invalid->AddProperty()->SetKind(9);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), stored.SerializeAsString());

        update->MutableAdditionalPDiskFilters()->RemoveLast();
        request.SetRollback(true);
        UNIT_ASSERT(env.Invoke(request).GetRollbackSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), stored.SerializeAsString());
        request.SetRollback(false);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        auto empty = stored;
        empty.MutableAdditionalPDiskFilters(0)->ClearFilters();
        empty.SetItemConfigGeneration(stored.GetItemConfigGeneration() + 1);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), empty.SerializeAsString());

        update->SetItemConfigGeneration(empty.GetItemConfigGeneration());
        update->ClearAdditionalPDiskFilters();
        update->AddResetPurposes(TList::TargetLocations);
        update->AddResetPurposes(TList::TargetLocations);
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        update->MutableResetPurposes()->RemoveLast();
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        auto expected = original;
        expected.SetItemConfigGeneration(empty.GetItemConfigGeneration() + 1);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), expected.SerializeAsString());
        update->SetItemConfigGeneration(expected.GetItemConfigGeneration());
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), expected.SerializeAsString());

        update->ClearResetPurposes();
        update->AddResetPurposes(futurePurpose);
        *update->AddAdditionalPDiskFilters() = stored.GetAdditionalPDiskFilters(0);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        expected.MutableAdditionalPDiskFilters(0)->CopyFrom(stored.GetAdditionalPDiskFilters(0));
        expected.SetItemConfigGeneration(expected.GetItemConfigGeneration() + 1);
        UNIT_ASSERT_VALUES_EQUAL(env.ReadPool(4).SerializeAsString(), expected.SerializeAsString());
    }

    Y_UNIT_TEST(StoragePoolAdditionalPDiskFiltersReserve) {
        TEnvironmentSetup env(2, 2);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, env.GetNodes(), request);
        request.MutableCommand(0)->MutableDefineHostConfig()->MutableDrive(0)->MutablePDiskConfig()->SetExpectedSlotCount(1);
        const auto box = env.Invoke(request);
        UNIT_ASSERT_C(box.GetSuccess(), box.DebugString());
        request.Clear();
        request.AddCommand()->MutableUpdateSettings()->AddGroupReserveMin(1);
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        request.Clear();
        env.DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, false, request, "none");
        auto* pool = request.MutableCommand(0)->MutableDefineStoragePool();
        auto* locations = pool->AddAdditionalPDiskFilters();
        locations->AddFilters()->AddProperty()->MutableLocation()->SetDataCenter("1");
        UNIT_ASSERT(!env.Invoke(request).GetSuccess());
        UNIT_ASSERT_VALUES_EQUAL(FetchBaseConfig(&env).GroupSize(), 0);
        locations->AddFilters()->AddProperty()->MutableLocation()->SetDataCenter("2");
        const auto created = env.Invoke(request);
        UNIT_ASSERT_C(created.GetSuccess(), created.DebugString());
    }

    Y_UNIT_TEST(PDiskLocationFilterMatchesSuppliedFields) {
        using TFilter = TBlobStorageController::TStoragePoolInfo::TPDiskFilter;
        const ui64 category = TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 7).GetRaw();
        NActorsInterconnect::TNodeLocation actual;
        actual.SetDataCenter("dc");
        actual.SetRack("rack");
        actual.SetUnit("unit");
        actual.SetModule("");
        actual.SetBridgePileName("pile");
        NKikimrBlobStorage::TPDiskFilter proto;
        proto.AddProperty()->SetType(NKikimrBlobStorage::ROT);
        proto.AddProperty()->SetKind(7);
        proto.AddProperty()->SetSharedWithOs(false);
        auto* required = proto.AddProperty()->MutableLocation();
        auto matches = [&](const NActorsInterconnect::TNodeLocation& location) {
            return TFilter::Parse(1, 1, proto).MatchPDisk(category, false, {}, TNodeLocation(location));
        };
        // An empty location imposes no matching constraint.
        UNIT_ASSERT(!TFilter::Parse(1, 1, proto).Location);
        UNIT_ASSERT(matches({}));
        for (const char* name : {"DataCenter", "Module", "Rack", "Unit", "BridgePileName"}) {
            const auto* field = actual.GetDescriptor()->FindFieldByName(name);
            required->Clear();
            required->GetReflection()->SetString(required, field, actual.GetReflection()->GetString(actual, field));
            UNIT_ASSERT(matches(actual));
            auto missing = actual;
            missing.GetReflection()->ClearField(&missing, field);
            UNIT_ASSERT(!matches(missing)); // Missing is distinct from an explicit empty value.
            required->GetReflection()->SetString(required, field, "different");
            UNIT_ASSERT(!matches(actual));
        }
        required->Clear();
        required->SetDataCenter("dc");
        required->SetRack("rack");
        UNIT_ASSERT(matches(actual));
        actual.SetRack("other");
        UNIT_ASSERT(!matches(actual));
        actual.SetRack("rack");
        auto filter = TFilter::Parse(1, 1, proto);
        UNIT_ASSERT(!filter.MatchPDisk(category, true, {}, TNodeLocation(actual)));
        UNIT_ASSERT(!filter.MatchPDisk(TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 8).GetRaw(),
            false, {}, TNodeLocation(actual)));
        TStringStream stream;
        Save(&stream, filter);
        TFilter restored;
        Load(&stream, restored);
        UNIT_ASSERT(restored.MatchPDisk(category, false, {}, TNodeLocation(actual)));
        actual.SetDataCenter("other");
        UNIT_ASSERT(!restored.MatchPDisk(category, false, {}, TNodeLocation(actual)));

        proto.AddProperty()->MutableLocation();
        UNIT_ASSERT_EXCEPTION_CONTAINS(TFilter::Parse(1, 1, proto), yexception, "Location already set");
        proto.MutableProperty()->RemoveLast();
        required = proto.MutableProperty(3)->MutableLocation();
        required->SetDataCenterNum(1);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TFilter::Parse(1, 1, proto), yexception, "legacy numeric");
        required->Clear();
        required->mutable_unknown_fields()->AddVarint(999, 1);
        UNIT_ASSERT(!matches(actual));
    }

    Y_UNIT_TEST(PDiskFilterUnknownPropertiesSurviveControllerRestart) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupReserve(true);
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}},
            env.GetNodes(), request);
        env.DefineStoragePool(1, 1, "future filter", 1, NKikimrBlobStorage::ROT, {}, request, "none");
        auto* initialFilter = request.MutableCommand(request.CommandSize() - 1)->MutableDefineStoragePool()->MutablePDiskFilter(0);
        initialFilter->GetReflection()->MutableUnknownFields(initialFilter)->AddLengthDelimited(100, "future metadata");
        const auto initialBytes = initialFilter->SerializeAsString();
        auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        const auto initialConfig = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(initialConfig.GroupSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(initialConfig.VSlotSize(), 1);

        auto readPool = [&] {
            NKikimrBlobStorage::TConfigRequest read;
            auto* cmd = read.AddCommand()->MutableReadStoragePool();
            cmd->SetBoxId(1);
            cmd->AddStoragePoolId(1);
            const auto result = env.Invoke(read);
            UNIT_ASSERT_C(result.GetSuccess(), result.DebugString());
            return result.GetStatus(0).GetStoragePool(0);
        };

        // Model a future writer adding a constraint after the group has already been placed.
        auto futurePool = readPool();
        auto* filter = futurePool.MutablePDiskFilter(0);
        auto* property = filter->AddProperty();
        property->GetReflection()->MutableUnknownFields(property)->AddLengthDelimited(100, "future constraint");
        const auto expected = TBlobStorageController::TStoragePoolInfo::TPDiskFilter::Parse(1, 1, *filter);
        request.Clear();
        *request.AddCommand()->MutableDefineStoragePool() = futurePool;
        response = env.Invoke(request);
        UNIT_ASSERT(!response.GetSuccess()); // This binary must reject newly introduced opaque constraints.

        RunLocalMkql(env, TStringBuilder()
            << "((return (AsList (EraseRow 'BoxStoragePoolPDiskFilterV2 " << PDiskFilterV2Key(1, 1, initialBytes) << ")"
            << " (UpdateRow 'BoxStoragePoolPDiskFilterV2 " << PDiskFilterV2Key(1, 1, filter->SerializeAsString())
            << " '()))))");

        // A restart alone must not advance the group generation. An ordinary edit may: renaming the pool marks its
        // groups as changed, so the expected value is captured again after each successful edit.
        ui32 expectedGeneration = initialConfig.GetGroup(0).GetGroupGeneration();
        for (bool edit : {true, false}) {
            RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
            auto pool = readPool();
            UNIT_ASSERT_VALUES_EQUAL(pool.PDiskFilterSize(), 1);
            const auto restored = TBlobStorageController::TStoragePoolInfo::TPDiskFilter::Parse(1, 1, pool.GetPDiskFilter(0));
            UNIT_ASSERT(restored.GetKey() == expected.GetKey());
            UNIT_ASSERT(restored.IsUnsupported);
            const auto config = FetchBaseConfig(&env);
            UNIT_ASSERT_VALUES_EQUAL(config.GroupSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(config.GetGroup(0).GetGroupId(), initialConfig.GetGroup(0).GetGroupId());
            UNIT_ASSERT_VALUES_EQUAL(config.GetGroup(0).GetGroupGeneration(), expectedGeneration);
            UNIT_ASSERT_VALUES_EQUAL(config.VSlotSize(), 1);
            UNIT_ASSERT(SameVSlotId(config.GetVSlot(0).GetVSlotId(), initialConfig.GetVSlot(0).GetVSlotId()));
            request.Clear();
            request.SetIgnoreGroupReserve(true);
            if (edit) {
                pool.SetName("edited without losing future fields");
            } else {
                pool.SetNumGroups(2); // The old reader cannot safely evaluate the future constraint.
            }
            *request.AddCommand()->MutableDefineStoragePool() = pool;
            response = env.Invoke(request);
            UNIT_ASSERT_VALUES_EQUAL_C(response.GetSuccess(), edit, response.DebugString());
            if (edit) {
                expectedGeneration = FetchBaseConfig(&env).GetGroup(0).GetGroupGeneration();
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(readPool().GetNumGroups(), 1);
    }

    Y_UNIT_TEST(DDiskPoolPDiskFiltersFollowStoragePoolRules) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, env.GetNodes(), request);
        auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        ui64 generation = 0;
        auto define = [&](const std::vector<NKikimrBlobStorage::TPDiskFilter>& filters) {
            NKikimrBlobStorage::TConfigRequest defineRequest;
            auto* cmd = defineRequest.AddCommand()->MutableDefineDDiskPool();
            cmd->SetBoxId(1);
            cmd->SetName("ddisk");
            cmd->SetItemConfigGeneration(generation);
            auto* geometry = cmd->MutableGeometry();
            geometry->SetRealmLevelBegin(10);
            geometry->SetRealmLevelEnd(20);
            geometry->SetDomainLevelBegin(10);
            geometry->SetDomainLevelEnd(40);
            geometry->SetNumFailRealms(1);
            geometry->SetNumFailDomainsPerFailRealm(1);
            geometry->SetNumVDisksPerFailDomain(1);
            for (const auto& filter : filters) {
                *cmd->AddPDiskFilter() = filter;
            }
            const auto defineResponse = env.Invoke(defineRequest);
            if (defineResponse.GetSuccess()) {
                ++generation;
            }
            return defineResponse;
        };
        // A stored opaque branch whose wire order a round trip changes: an edit must keep the original key rather
        // than write the re-encoded one.
        const TString storedKey("\x0a\x05\xa0\x06\x07\x20\x01", 7); // Property { (field 100) = 7, Kind = 1 }
        NKikimrBlobStorage::TPDiskFilter opaque;
        UNIT_ASSERT(opaque.ParseFromString(storedKey));
        const TString reencodedKey = opaque.SerializeAsString();
        UNIT_ASSERT_VALUES_UNEQUAL(QuoteBytes(reencodedKey), QuoteBytes(storedKey));
        auto checkStoredRows = [&](bool original, bool reencoded) {
            UNIT_ASSERT_VALUES_EQUAL(PDiskFilterV2RowExists(env, 1, 1, storedKey), original);
            UNIT_ASSERT_VALUES_EQUAL(PDiskFilterV2RowExists(env, 1, 1, reencodedKey), reencoded);
        };

        NKikimrBlobStorage::TPDiskFilter plain;
        plain.AddProperty()->SetType(NKikimrBlobStorage::ROT);
        response = define({plain});
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkStoredRows(false, false);

        // A newly supplied constraint this binary does not understand is rejected, as for ordinary pools.
        NKikimrBlobStorage::TPDiskFilter future = plain;
        auto* property = future.AddProperty();
        property->GetReflection()->MutableUnknownFields(property)->AddVarint(100, 7);
        response = define({plain, future});
        UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_STRING_CONTAINS(response.DebugString(), "unsupported PDisk filter");

        RunLocalMkql(env, TStringBuilder() << "((return (AsList (UpdateRow 'BoxStoragePoolPDiskFilterV2 "
            << PDiskFilterV2Key(1, 1, storedKey) << " '()))))");
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        checkStoredRows(true, false);
        response = define({plain, opaque});
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkStoredRows(true, false);

        // Dropping the branch from the definition erases the row by its original key.
        response = define({plain});
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkStoredRows(false, false);
    }

    Y_UNIT_TEST(PDiskLocationFilterPlacementAndRestart) {
        TEnvironmentSetup env(20, 2);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();

        // Returns the location property of the filter, adding one when the filter has none.
        auto location = [](NKikimrBlobStorage::TPDiskFilter* filter) {
            for (auto& property : *filter->MutableProperty()) {
                if (property.HasLocation()) {
                    return property.MutableLocation();
                }
            }
            return filter->AddProperty()->MutableLocation();
        };

        NKikimrBlobStorage::TConfigRequest request;
        auto lastPool = [&] {
            return request.MutableCommand(request.CommandSize() - 1)->MutableDefineStoragePool();
        };
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}},
            env.GetNodes(), request);
        env.DefineStoragePool(1, 1, "dc1", 2, NKikimrBlobStorage::ROT, false, request);
        location(lastPool()->MutablePDiskFilter(0))->SetDataCenter("1");
        env.DefineStoragePool(1, 2, "either dc", 0, NKikimrBlobStorage::ROT, false, request);
        auto* either = lastPool();
        location(either->MutablePDiskFilter(0))->SetDataCenter("1");
        *either->AddPDiskFilter() = either->GetPDiskFilter(0);
        location(either->MutablePDiskFilter(1))->SetDataCenter("2");
        env.DefineStoragePool(1, 3, "unrestricted", 0, NKikimrBlobStorage::ROT, false, request);
        auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        auto readPool = [&](ui64 id) {
            NKikimrBlobStorage::TConfigRequest read;
            auto* cmd = read.AddCommand()->MutableReadStoragePool();
            cmd->SetBoxId(1);
            cmd->AddStoragePoolId(id);
            auto result = env.Invoke(read);
            UNIT_ASSERT_C(result.GetSuccess(), result.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(0).StoragePoolSize(), 1);
            return result.GetStatus(0).GetStoragePool(0);
        };
        auto definePool = [&](const NKikimrBlobStorage::TDefineStoragePool& pool) {
            NKikimrBlobStorage::TConfigRequest define;
            *define.AddCommand()->MutableDefineStoragePool() = pool;
            return env.Invoke(define);
        };
        // Checks that the pool has the expected number of groups, all of them placed in the given DC.
        auto checkPlacement = [&](ui64 storagePoolId, const TString& dc, ui32 numGroups) {
            const auto config = FetchBaseConfig(&env);
            THashMap<ui32, TString> datacenters;
            for (const auto& node : config.GetNode()) {
                datacenters[node.GetNodeId()] = node.GetLocation().GetDataCenter();
            }
            ui32 groups = 0;
            for (const auto& group : config.GetGroup()) {
                if (group.GetStoragePoolId() != storagePoolId) {
                    continue;
                }
                ++groups;
                UNIT_ASSERT_VALUES_EQUAL(group.VSlotIdSize(), 8);
                for (const auto& slot : group.GetVSlotId()) {
                    UNIT_ASSERT_VALUES_EQUAL(datacenters.at(slot.GetNodeId()), dc);
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(groups, numGroups);
            return config;
        };
        checkPlacement(1, "1", 2);
        const auto before = readPool(2).SerializeAsString();
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(readPool(2).SerializeAsString(), before);
        UNIT_ASSERT_VALUES_EQUAL(readPool(2).PDiskFilterSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(readPool(3).GetPDiskFilter(0).PropertySize(), 2);
        auto config = checkPlacement(1, "1", 2);
        const auto source = FindVSlot(config, config.GetGroup(0).GetVSlotId(0));
        request = MakeReassignRequest(source, config.GetGroup(0).GetGroupGeneration());
        request.SetIgnoreGroupFailModelChecks(true); // This fixture does not run VDisks.
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkPlacement(1, "1", 2);

        // Explicit reassignment cannot escape the filter either.
        config = FetchBaseConfig(&env);
        const auto current = FindActiveVSlot(config, source);
        request = MakeReassignRequest(current, config.GetGroup(0).GetGroupGeneration());
        request.SetIgnoreGroupFailModelChecks(true);
        request.SetIgnoreGroupLayoutChecks(true); // Isolate the location filter from cross-DC layout checks.
        auto* target = request.MutableCommand(0)->MutableReassignGroupDisk()->MutableTargetPDiskId();
        for (const auto& node : config.GetNode()) {
            if (node.GetLocation().GetDataCenter() == "2") {
                target->SetNodeId(node.GetNodeId());
                const auto disk = std::ranges::find_if(config.GetPDisk(), [&](const auto& pdisk) {
                    return pdisk.GetNodeId() == node.GetNodeId();
                });
                UNIT_ASSERT(disk != config.GetPDisk().end());
                target->SetPDiskId(disk->GetPDiskId());
                break;
            }
        }
        UNIT_ASSERT(target->GetNodeId());
        response = env.Invoke(request);
        UNIT_ASSERT(!response.GetSuccess());
        checkPlacement(1, "1", 2);

        // Different locations with identical disk properties survive update and deletion independently.
        auto pool = readPool(2);
        pool.MutablePDiskFilter()->RemoveLast();
        response = definePool(pool);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(readPool(2).PDiskFilterSize(), 1);

        // An unknown DC cannot allocate a group even though other DCs have free space.
        pool = readPool(2);
        location(pool.MutablePDiskFilter(0))->SetDataCenter("missing");
        pool.SetNumGroups(1);
        UNIT_ASSERT(!definePool(pool).GetSuccess());
        auto stored = readPool(2);
        UNIT_ASSERT_VALUES_EQUAL(location(stored.MutablePDiskFilter(0))->GetDataCenter(), "1");

        // The second filter can satisfy the pool when the first matches no disk.
        *pool.AddPDiskFilter() = stored.GetPDiskFilter(0);
        location(pool.MutablePDiskFilter(1))->SetDataCenter("2");
        response = definePool(pool);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        checkPlacement(1, "1", 2);
        checkPlacement(2, "2", 1);

        // Exercise persistence through configuration commits with and without location constraints.
        const auto plainPool = readPool(3);
        pool = plainPool;
        location(pool.MutablePDiskFilter(0))->SetDataCenter("1");
        *pool.AddPDiskFilter() = plainPool.GetPDiskFilter(0);
        response = definePool(pool);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(readPool(3).PDiskFilterSize(), 2);

        pool = readPool(3);
        pool.ClearPDiskFilter();
        *pool.AddPDiskFilter() = plainPool.GetPDiskFilter(0);
        response = definePool(pool);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(readPool(3).PDiskFilterSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(readPool(3).GetPDiskFilter(0).PropertySize(), 2);

        pool = readPool(3);
        location(pool.MutablePDiskFilter(0))->SetDataCenter("2");
        response = definePool(pool);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        request.Clear();
        auto* remove = request.AddCommand()->MutableDeleteStoragePool();
        remove->SetBoxId(1);
        remove->SetStoragePoolId(3);
        remove->SetItemConfigGeneration(readPool(3).GetItemConfigGeneration());
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        pool = plainPool;
        pool.SetItemConfigGeneration(0);
        response = definePool(pool);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
        UNIT_ASSERT_VALUES_EQUAL(readPool(3).PDiskFilterSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(readPool(3).GetPDiskFilter(0).PropertySize(), 2);
    }

    Y_UNIT_TEST_TWIN(BlockParityAllocationAndReload, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 subgroupSize = block82 ? 12 : 8;
        for (ui32 nodes : {subgroupSize - 1, subgroupSize, subgroupSize + 1}) {
            TEnvironmentSetup env(nodes, 1);
            TFinalizer finalizer(env);
            bool active = false;
            env.Prepare("normal", [](auto&) {}, active);
            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, env.GetNodes(), request);
            UNIT_ASSERT(env.Invoke(request).GetSuccess());
            request.Clear();
            env.DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, {}, request, erasure);
            const auto response = env.Invoke(request);
            const auto before = FetchBaseConfig(&env);
            if (nodes < subgroupSize) {
                UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(before.VSlotSize(), 0);
                continue;
            }
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(before.GetGroup(0).GetErasureSpecies(), erasure);
            UNIT_ASSERT_VALUES_EQUAL(before.GetGroup(0).VSlotIdSize(), subgroupSize);
            TSet<ui32> domains;
            for (const auto& slot : before.GetVSlot()) {
                domains.insert(slot.GetFailDomainIdx());
            }
            UNIT_ASSERT_VALUES_EQUAL(domains.size(), subgroupSize);
            RebootTablet(*env.Runtime, env.TabletId, env.Runtime->AllocateEdgeActor());
            const auto after = FetchBaseConfig(&env);
            UNIT_ASSERT_VALUES_EQUAL(after.GroupSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(after.GetGroup(0).GetErasureSpecies(), erasure);
            UNIT_ASSERT_VALUES_EQUAL(after.GetGroup(0).GetGroupGeneration(), before.GetGroup(0).GetGroupGeneration());
            UNIT_ASSERT_VALUES_EQUAL(after.GetGroup(0).VSlotIdSize(), subgroupSize);
            request.Clear();
            env.DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, {}, request,
                block82 ? "block-4-2" : "block-8-2", 1);
            const auto changed = env.Invoke(request);
            UNIT_ASSERT(!changed.GetSuccess());
            UNIT_ASSERT_STRING_CONTAINS(changed.GetErrorDescription(), "has different erasure species");
            UNIT_ASSERT_VALUES_EQUAL(FetchBaseConfig(&env).GetGroup(0).GetErasureSpecies(), erasure);
        }
    }

    Y_UNIT_TEST(Basic) {
        TEnvironmentSetup env(10, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                NKikimrBlobStorage::TConfigRequest request;
                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess()); });
    }

    Y_UNIT_TEST(PDiskCreate) {
        TEnvironmentSetup env(10, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                NKikimrBlobStorage::TConfigRequest request;
                env.DefineBox(1, "test box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, env.GetNodes(), request);

                size_t baseConfigIndex = request.CommandSize();
                request.AddCommand()->MutableQueryBaseConfig();

                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());
                UNIT_ASSERT(env.ParsePDisks(response.GetStatus(baseConfigIndex).GetBaseConfig()) == env.ExpectedPDisks); });
    }

    Y_UNIT_TEST(ManyPDisksRestarts) {
        int nodes = 100;
        TEnvironmentSetup env(nodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                NKikimrBlobStorage::TConfigRequest request;
                TVector<TEnvironmentSetup::TPDiskDefinition> disks;

                int numRotDisks = 8;
                int numSsdDisks = 8;
                for (int i = 0; i < numRotDisks + numSsdDisks; ++i) {
                    TString path = TStringBuilder() << "/dev/disk" << i;
                    disks.emplace_back(path, i < numRotDisks ? NKikimrBlobStorage::ROT : NKikimrBlobStorage::SSD, false, false, 0);
                }
                env.DefineBox(1, "test box", disks, env.GetNodes(), request);

                env.DefineStoragePool(1, 1, "first storage pool", nodes * numRotDisks, NKikimrBlobStorage::ROT, {}, request);
                env.DefineStoragePool(1, 2, "first storage pool", nodes * numSsdDisks, NKikimrBlobStorage::SSD, {}, request);

                size_t baseConfigIndex = request.CommandSize();
                request.AddCommand()->MutableQueryBaseConfig();

                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());
                UNIT_ASSERT(env.ParsePDisks(response.GetStatus(baseConfigIndex).GetBaseConfig()) == env.ExpectedPDisks);
                env.RegisterNode();
        });
    }

    Y_UNIT_TEST(ExtendByCreatingSeparateBox) {
        const ui32 numNodes = 50;
        const ui32 numNodes1 = 20;
        const ui32 numNodes2 = numNodes - numNodes1;
        const ui32 numGroups1 = numNodes1 * 3;
        const ui32 numGroups2 = numNodes2 * 4;
        TEnvironmentSetup env(numNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                TVector<TEnvironmentSetup::TNodeRecord> nodes1, nodes2;
                for (const auto& node : env.GetNodes()) {
                    (nodes1.size() < numNodes1 ? nodes1 : nodes2).push_back(node);
                }

                TSet<ui32> nodeIds1, nodeIds2;
                for (const auto& item : nodes1) {
                    nodeIds1.insert(std::get<2>(item));
                }
                for (const auto& item : nodes2) {
                    nodeIds2.insert(std::get<2>(item));
                }

                NKikimrBlobStorage::TConfigRequest request;
                env.DefineBox(1, "first box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes1, request);
                env.DefineStoragePool(1, 1, "first storage pool", numGroups1, NKikimrBlobStorage::ROT, {}, request);

                size_t baseConfigIndex = request.CommandSize();
                request.AddCommand()->MutableQueryBaseConfig();

                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                TMap<ui32, ui32> groups1;
                {
                    const auto& baseConfig = response.GetStatus(baseConfigIndex).GetBaseConfig();
                    UNIT_ASSERT(env.ParsePDisks(baseConfig) == env.ExpectedPDisks);
                    for (const auto& vslot : baseConfig.GetVSlot()) {
                        UNIT_ASSERT(vslot.HasVSlotId());
                        UNIT_ASSERT(nodeIds1.count(vslot.GetVSlotId().GetNodeId()));
                        ++groups1[vslot.GetGroupId()];
                    }
                    UNIT_ASSERT_EQUAL(groups1.size(), numGroups1);
                    for (const auto& kv : groups1) {
                        UNIT_ASSERT_EQUAL(kv.second, 8);
                    }
                }

                request.Clear();
                env.DefineBox(2, "second box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes2, request);
                env.DefineStoragePool(2, 1, "second storage pool", numGroups2, NKikimrBlobStorage::ROT, {}, request);

                baseConfigIndex = request.CommandSize();
                request.AddCommand()->MutableQueryBaseConfig();

                response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                TMap<ui32, ui32> groups2;
                {
                    const auto& baseConfig = response.GetStatus(baseConfigIndex).GetBaseConfig();
                    UNIT_ASSERT(env.ParsePDisks(baseConfig) == env.ExpectedPDisks);
                    for (const auto& vslot : baseConfig.GetVSlot()) {
                        UNIT_ASSERT(vslot.HasVSlotId());
                        if (groups1.count(vslot.GetGroupId())) {
                            UNIT_ASSERT(nodeIds1.count(vslot.GetVSlotId().GetNodeId()));
                        } else {
                            UNIT_ASSERT(nodeIds2.count(vslot.GetVSlotId().GetNodeId()));
                            ++groups2[vslot.GetGroupId()];
                        }
                    }
                    UNIT_ASSERT_EQUAL(groups2.size(), numGroups2);
                    for (const auto& kv : groups2) {
                        UNIT_ASSERT_EQUAL(kv.second, 8);
                    }
                } });
    }

    Y_UNIT_TEST(ExtendBoxAndStoragePool) {
        const ui32 totalNumNodes = 60;
        const ui32 originNumNodes = 50;
        const ui32 originNumGroups = originNumNodes * 3;
        const ui32 resultNumGroups = totalNumNodes * 3;
        TEnvironmentSetup env(totalNumNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                TVector<TEnvironmentSetup::TNodeRecord> nodes = env.GetNodes(), part1, part2;

                for (auto &node : nodes) {
                    (part1.size() < originNumNodes ? part1 : part2).push_back(node);
                }

                // creating box of originNumNodes nodes
                NKikimrBlobStorage::TConfigRequest request;
                env.DefineBox(1, "first box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, part1, request);

                // creating storage pool of originNumGroups groups
                env.DefineStoragePool(1, 1, "first storage pool", originNumGroups, NKikimrBlobStorage::ROT, {}, request);

                // executing request
                size_t baseConfigIndex = request.CommandSize();
                request.AddCommand()->MutableQueryBaseConfig();
                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                // extending count of nodes in box: from originNumNodes to totalNumNodes
                request.Clear();
                env.DefineBox(1, "first box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes, request, 1);

                // saving node ids
                TSet<ui32> nodeIds;
                for (const auto& item : nodes) {
                    nodeIds.insert(std::get<2>(item));
                }

                // extending count of groups in box: from originNumGroups to resultNumGroups
                env.DefineStoragePool(1, 1, "first storage pool", resultNumGroups, NKikimrBlobStorage::ROT, {},
                        request, "block-4-2", 1);

                // executing extention request
                baseConfigIndex = request.CommandSize();
                request.AddCommand()->MutableQueryBaseConfig();
                response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                // checking consequence
                TMap<ui32, ui32> groups;
                {
                    const auto& baseConfig = response.GetStatus(baseConfigIndex).GetBaseConfig();
                    UNIT_ASSERT(env.ParsePDisks(baseConfig) == env.ExpectedPDisks);
                    for (const auto& vslot : baseConfig.GetVSlot()) {
                        UNIT_ASSERT(vslot.HasVSlotId());
                        UNIT_ASSERT(nodeIds.count(vslot.GetVSlotId().GetNodeId()));
                        ++groups[vslot.GetGroupId()];
                    }
                    UNIT_ASSERT_EQUAL(groups.size(), resultNumGroups);
                    for (const auto& kv : groups) {
                        UNIT_ASSERT_EQUAL(kv.second, 8);
                    }
                } });
    }

    Y_UNIT_TEST_TWIN(DeleteStoragePool, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 numNodes = 50;
        const ui32 numGroups = 50;
        TEnvironmentSetup env(numNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            NKikimrBlobStorage::TConfigResponse response;

            env.DefineBox(1, "box", {
                    {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                    {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                    {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                }, env.GetNodes(), request);
            response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());
            request.Clear();

            env.DefineStoragePool(1, 1, "storage pool 1", numGroups, NKikimrBlobStorage::ROT, {}, request, erasure);
            response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());
            request.Clear();

            env.DefineStoragePool(1, 2, "storage pool 2", numGroups, NKikimrBlobStorage::SSD, {}, request, erasure);
            auto *m = request.AddCommand()->MutableDeleteStoragePool();
            m->SetBoxId(1);
            m->SetStoragePoolId(2);
            m->SetItemConfigGeneration(1);
            response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());
            request.Clear();

            m = request.AddCommand()->MutableDeleteStoragePool();
            m->SetBoxId(1);
            m->SetStoragePoolId(1);
            m->SetItemConfigGeneration(1);
            request.AddCommand()->MutableQueryBaseConfig();
            request.AddCommand()->MutableReadStoragePool()->SetBoxId(1);
            response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());
            const auto& baseConfig = response.GetStatus(1).GetBaseConfig();
            UNIT_ASSERT(baseConfig.GetGroup().empty());
            UNIT_ASSERT(baseConfig.GetVSlot().empty());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(2).StoragePoolSize(), 0);
        });
    }

    Y_UNIT_TEST_TWIN(ReadStoragePoolWithImplicitBoxId, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 numNodes = 50;
        const ui32 numGroups = 20;
        TEnvironmentSetup env(numNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            TVector<TEnvironmentSetup::TNodeRecord> nodes1, nodes2;
            for (const auto& node : env.GetNodes()) {
                (nodes1.size() < numNodes / 2 ? nodes1 : nodes2).push_back(node);
            }

            const TVector<TEnvironmentSetup::TPDiskDefinition> disks = {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
            };

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", disks, nodes1, request);
            env.DefineStoragePool(1, 1, "storage pool", numGroups, NKikimrBlobStorage::ROT, {}, request, erasure);
            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());

            auto readPool = [&](TMaybe<ui64> boxId) {
                NKikimrBlobStorage::TConfigRequest req;
                auto *read = req.AddCommand()->MutableReadStoragePool();
                if (boxId) {
                    read->SetBoxId(*boxId);
                }
                read->AddName("storage pool");
                return env.Invoke(req);
            };

            const auto explicitResp = readPool(1);
            UNIT_ASSERT(explicitResp.GetSuccess());
            const auto explicitStatus = explicitResp.GetStatus(0);
            UNIT_ASSERT_VALUES_EQUAL(explicitStatus.StoragePoolSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(explicitStatus.GetStoragePool(0).GetErasureSpecies(), erasure);

            const auto implicitResp = readPool(Nothing());
            UNIT_ASSERT(implicitResp.GetSuccess());
            const auto implicitStatus = implicitResp.GetStatus(0);
            UNIT_ASSERT_VALUES_EQUAL(implicitStatus.StoragePoolSize(), 1);

            UNIT_ASSERT_VALUES_EQUAL(implicitStatus.GetStoragePool(0).GetName(),
                explicitStatus.GetStoragePool(0).GetName());
            UNIT_ASSERT_VALUES_EQUAL(implicitStatus.GetStoragePool(0).GetItemConfigGeneration(),
                explicitStatus.GetStoragePool(0).GetItemConfigGeneration());

            const auto zeroResp = readPool(0);
            UNIT_ASSERT(zeroResp.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(zeroResp.GetStatus(0).StoragePoolSize(), 0);

            request.Clear();
            env.DefineBox(2, "box 2", disks, nodes2, request);
            response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());

            const auto explicitTwoResp = readPool(1);
            UNIT_ASSERT(explicitTwoResp.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(explicitTwoResp.GetStatus(0).StoragePoolSize(), 1);

            const auto ambiguousResp = readPool(Nothing());
            UNIT_ASSERT(!ambiguousResp.GetSuccess());

            const auto allBoxesResp = readPool(Max<ui64>());
            UNIT_ASSERT(allBoxesResp.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(allBoxesResp.GetStatus(0).StoragePoolSize(), 1);
        });
    }

    Y_UNIT_TEST(ReassignGroupDisk) {
        const ui32 numNodes = 12;
        const ui32 numGroups = 8;
        TEnvironmentSetup env(numNodes, 1);

        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            NKikimrBlobStorage::TConfigResponse response;

            auto invoke = [&] {
                response = env.Invoke(std::exchange(request, {}));
                auto fmt = [&] {
                    google::protobuf::TextFormat::Printer p;
                    p.SetSingleLineMode(true);
                    TString s;
                    p.PrintToString(response, &s);
                    return s;
                };
                Cerr << Sprintf("Response# %s", fmt().data());
            };

            env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "storage pool", numGroups, NKikimrBlobStorage::ROT, {}, request);

            invoke();

            auto *cmd = request.AddCommand()->MutableUpdateDriveStatus();
            cmd->MutableHostKey()->SetNodeId(1);
            cmd->SetPath("/dev/disk");
            cmd->SetStatus(NKikimrBlobStorage::INACTIVE);

            invoke();

            auto *cmd2 = request.AddCommand()->MutableReassignGroupDisk();
            cmd2->SetGroupId(2147483649);
            cmd2->SetGroupGeneration(1);
            cmd2->SetFailDomainIdx(3);
        });
    }

    Y_UNIT_TEST_TWIN(ReassignGroupDiskRejectsInvalidManualTarget, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 subgroupSize = block82 ? 12 : 8;
        const ui32 numNodes = subgroupSize + 4;
        const ui32 numGroups = 1;
        TEnvironmentSetup env(numNodes, 1);

        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk2", NKikimrBlobStorage::ROT, false, false, 0},
            }, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "storage pool", numGroups, NKikimrBlobStorage::ROT, {}, request, erasure);
            auto invoke = [&](NKikimrBlobStorage::TConfigRequest req) {
                auto response = env.Invoke(req);
                google::protobuf::TextFormat::Printer printer;
                printer.SetSingleLineMode(true);
                TString text;
                printer.PrintToString(response, &text);
                Cerr << "Response# " << text << Endl;
                return response;
            };

            NKikimrBlobStorage::TConfigResponse response = invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

            auto queryBaseConfig = [&] {
                NKikimrBlobStorage::TConfigRequest query;
                query.AddCommand()->MutableQueryBaseConfig();
                NKikimrBlobStorage::TConfigResponse resp = invoke(query);
                UNIT_ASSERT_C(resp.GetSuccess(), resp.GetErrorDescription());
                UNIT_ASSERT(resp.GetStatus(0).GetSuccess());
                return resp.GetStatus(0).GetBaseConfig();
            };

            struct TVSlotPlacement {
                ui32 NodeId = 0;
                ui32 PDiskId = 0;
                ui32 FailRealmIdx = 0;
                ui32 FailDomainIdx = 0;
                ui32 VDiskIdx = 0;
            };

            auto getGroupSlots = [](const NKikimrBlobStorage::TBaseConfig& baseConfig, ui32 groupId) {
                TMap<TVSlotId, const NKikimrBlobStorage::TBaseConfig::TVSlot*> slotsById;
                for (const auto& vslot : baseConfig.GetVSlot()) {
                    slotsById.emplace(TVSlotId(vslot.GetVSlotId()), &vslot);
                }

                const NKikimrBlobStorage::TBaseConfig::TGroup *group = nullptr;
                for (const auto& item : baseConfig.GetGroup()) {
                    if (item.GetGroupId() == groupId) {
                        group = &item;
                        break;
                    }
                }
                UNIT_ASSERT(group);

                TVector<TVSlotPlacement> res;
                for (const auto& vslotIdProto : group->GetVSlotId()) {
                    const auto it = slotsById.find(TVSlotId(vslotIdProto));
                    UNIT_ASSERT(it != slotsById.end());
                    const auto& vslot = *it->second;
                    TVSlotPlacement placement;
                    placement.NodeId = vslot.GetVSlotId().GetNodeId();
                    placement.PDiskId = vslot.GetVSlotId().GetPDiskId();
                    placement.FailRealmIdx = vslot.GetFailRealmIdx();
                    placement.FailDomainIdx = vslot.GetFailDomainIdx();
                    placement.VDiskIdx = vslot.GetVDiskIdx();
                    res.push_back(placement);
                }
                return res;
            };

            auto findSlot = [](const TVector<TVSlotPlacement>& slots, ui32 failRealmIdx, ui32 failDomainIdx, ui32 vdiskIdx) {
                for (const auto& slot : slots) {
                    if (slot.FailRealmIdx == failRealmIdx
                            && slot.FailDomainIdx == failDomainIdx
                            && slot.VDiskIdx == vdiskIdx) {
                        return slot;
                    }
                }
                UNIT_ASSERT_C(false, "requested slot not found");
                return TVSlotPlacement{};
            };

            const auto baseConfig = queryBaseConfig();
            UNIT_ASSERT(!baseConfig.GetGroup().empty());
            const auto& group = baseConfig.GetGroup(0);
            const ui32 groupId = group.GetGroupId();
            ui32 groupGeneration = group.GetGroupGeneration();
            const auto slots = getGroupSlots(baseConfig, groupId);
            UNIT_ASSERT_VALUES_EQUAL(slots.size(), subgroupSize);

            auto describeResponse = [](const NKikimrBlobStorage::TConfigResponse& response) {
                return TStringBuilder()
                    << "success# " << response.GetSuccess()
                    << " error# " << response.GetErrorDescription()
                    << " debug# " << response.DebugString();
            };

            auto findAlternatePDiskOnNode = [&](ui32 nodeId, ui32 excludePDiskId) -> std::optional<NKikimrBlobStorage::TPDiskId> {
                for (const auto& pdisk : baseConfig.GetPDisk()) {
                    if (pdisk.GetNodeId() == nodeId && pdisk.GetPDiskId() != excludePDiskId) {
                        NKikimrBlobStorage::TPDiskId target;
                        target.SetNodeId(pdisk.GetNodeId());
                        target.SetPDiskId(pdisk.GetPDiskId());
                        return target;
                    }
                }
                return std::nullopt;
            };

            auto findInvalidTargetForSlot = [&](const TVSlotPlacement& sourceSlot,
                    const TVector<TVSlotPlacement>& currentSlots) {
                const auto& conflictingNodeSlot = currentSlots[1].NodeId == sourceSlot.NodeId ? currentSlots[2] : currentSlots[1];
                auto invalidTarget = findAlternatePDiskOnNode(conflictingNodeSlot.NodeId, conflictingNodeSlot.PDiskId);
                UNIT_ASSERT(invalidTarget);
                return *invalidTarget;
            };

            auto reassignWithTarget = [&](const TVSlotPlacement& sourceSlot, const NKikimrBlobStorage::TPDiskId& target,
                    std::function<void(NKikimrBlobStorage::TConfigRequest&)> configureRequest = {}) {
                NKikimrBlobStorage::TConfigRequest req;
                if (configureRequest) {
                    configureRequest(req);
                }
                auto *cmd = req.AddCommand()->MutableReassignGroupDisk();
                cmd->SetGroupId(groupId);
                cmd->SetGroupGeneration(groupGeneration);
                cmd->SetFailRealmIdx(sourceSlot.FailRealmIdx);
                cmd->SetFailDomainIdx(sourceSlot.FailDomainIdx);
                cmd->SetVDiskIdx(sourceSlot.VDiskIdx);
                cmd->MutableTargetPDiskId()->CopyFrom(target);
                return invoke(req);
            };

            const auto failedSlot = slots.front();
            const auto source = slots[slots.size() - 2];
            const auto invalidTarget = findInvalidTargetForSlot(source, slots);
            TString failedPath;
            for (const auto& pdisk : baseConfig.GetPDisk()) {
                if (pdisk.GetNodeId() == failedSlot.NodeId && pdisk.GetPDiskId() == failedSlot.PDiskId) {
                    failedPath = pdisk.GetPath();
                    break;
                }
            }
            UNIT_ASSERT(failedPath);

            request.Clear();
            auto *statusCmd = request.AddCommand()->MutableUpdateDriveStatus();
            statusCmd->MutableHostKey()->SetNodeId(failedSlot.NodeId);
            statusCmd->SetPath(failedPath);
            statusCmd->SetStatus(NKikimrBlobStorage::INACTIVE);
            response = invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

            response = reassignWithTarget(source, invalidTarget);
            UNIT_ASSERT_C(!response.GetSuccess(), describeResponse(response));
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT_C(!response.GetStatus(0).GetSuccess(), describeResponse(response));
            UNIT_ASSERT_C(response.GetStatus(0).GetErrorDescription().Contains("Group fit error"),
                describeResponse(response));

            const auto afterFailedReassign = queryBaseConfig();
            const auto unchanged = findSlot(getGroupSlots(afterFailedReassign, groupId),
                source.FailRealmIdx, source.FailDomainIdx, source.VDiskIdx);
            UNIT_ASSERT_VALUES_EQUAL(unchanged.NodeId, source.NodeId);
            UNIT_ASSERT_VALUES_EQUAL(unchanged.PDiskId, source.PDiskId);
            response = reassignWithTarget(source, invalidTarget, [](NKikimrBlobStorage::TConfigRequest& req) {
                req.SetIgnoreGroupSanityChecks(true);
                req.SetIgnoreGroupFailModelChecks(true);
            });
            UNIT_ASSERT_C(!response.GetSuccess(), describeResponse(response));
            UNIT_ASSERT_C(response.GetStatus(0).GetFailReason() == NKikimrBlobStorage::TConfigResponse::TStatus::kGroupLayoutIncorrect,
                          describeResponse(response));

            response = reassignWithTarget(source, invalidTarget, [](NKikimrBlobStorage::TConfigRequest& req) {
                req.SetIgnoreGroupLayoutChecks(true);
            });
            UNIT_ASSERT_C(!response.GetSuccess(), describeResponse(response));
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT_C(response.GetStatus(0).GetErrorDescription().Contains("Group may lose data"),
                describeResponse(response));

            response = reassignWithTarget(source, invalidTarget, [](NKikimrBlobStorage::TConfigRequest& req) {
                req.SetIgnoreGroupLayoutChecks(true);
                req.SetIgnoreGroupFailModelChecks(true);
            });
            UNIT_ASSERT_C(response.GetSuccess(), describeResponse(response));
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT_C(response.GetStatus(0).GetSuccess(), describeResponse(response));
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).ReassignedItemSize(), 1);

            const auto afterIgnoredLayout = queryBaseConfig();
            const auto moved = findSlot(getGroupSlots(afterIgnoredLayout, groupId),
                source.FailRealmIdx, source.FailDomainIdx, source.VDiskIdx);
            UNIT_ASSERT_VALUES_EQUAL(moved.NodeId, invalidTarget.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(moved.PDiskId, invalidTarget.GetPDiskId());

            groupGeneration = afterIgnoredLayout.GetGroup(0).GetGroupGeneration();
            auto repairTarget = findAlternatePDiskOnNode(source.NodeId, source.PDiskId);
            UNIT_ASSERT(repairTarget);
            const auto unaffected = slots.back();
            response = reassignWithTarget(unaffected, *repairTarget, [](NKikimrBlobStorage::TConfigRequest& req) {
                req.SetIgnoreGroupFailModelChecks(true);
            });
            UNIT_ASSERT_C(!response.GetSuccess(), describeResponse(response));
            UNIT_ASSERT_C(response.GetStatus(0).GetFailReason() == NKikimrBlobStorage::TConfigResponse::TStatus::kGroupLayoutIncorrect,
                          describeResponse(response));

            auto getUnaffectedPDiskStatus = [&](const NKikimrBlobStorage::TBaseConfig& config) {
                const auto it = std::ranges::find_if(config.GetPDisk(), [&](const auto& pdisk) {
                    return pdisk.GetNodeId() == unaffected.NodeId && pdisk.GetPDiskId() == unaffected.PDiskId;
                });
                UNIT_ASSERT(it != config.GetPDisk().end());
                return it->GetDriveStatus();
            };
            request.Clear();
            request.SetIgnoreGroupFailModelChecks(true);
            auto *brokenCmd = request.AddCommand()->MutableUpdateDriveStatus();
            brokenCmd->MutableHostKey()->SetNodeId(unaffected.NodeId);
            brokenCmd->SetPDiskId(unaffected.PDiskId);
            brokenCmd->SetStatus(NKikimrBlobStorage::BROKEN);
            response = invoke(request);
            UNIT_ASSERT_C(!response.GetSuccess(), describeResponse(response));
            UNIT_ASSERT_C(response.GetStatus(0).GetFailReason() == NKikimrBlobStorage::TConfigResponse::TStatus::kGroupLayoutIncorrect,
                          describeResponse(response));

            const auto afterRejectedBroken = queryBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(getUnaffectedPDiskStatus(afterRejectedBroken),
                                     getUnaffectedPDiskStatus(afterIgnoredLayout));
            UNIT_ASSERT_VALUES_EQUAL(afterRejectedBroken.GetGroup(0).GetGroupGeneration(), groupGeneration);
            const auto notMoved = findSlot(getGroupSlots(afterRejectedBroken, groupId),
                                           unaffected.FailRealmIdx, unaffected.FailDomainIdx, unaffected.VDiskIdx);
            UNIT_ASSERT_VALUES_EQUAL(notMoved.NodeId, unaffected.NodeId);
            UNIT_ASSERT_VALUES_EQUAL(notMoved.PDiskId, unaffected.PDiskId);

            request.SetIgnoreGroupLayoutChecks(true);
            response = invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), describeResponse(response));
            const auto afterBroken = queryBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(getUnaffectedPDiskStatus(afterBroken), NKikimrBlobStorage::BROKEN);
            const auto afterBrokenSlots = getGroupSlots(afterBroken, groupId);
            const auto evacuated = findSlot(afterBrokenSlots,
                                            unaffected.FailRealmIdx, unaffected.FailDomainIdx, unaffected.VDiskIdx);
            UNIT_ASSERT(evacuated.NodeId != unaffected.NodeId || evacuated.PDiskId != unaffected.PDiskId);
            const auto stillMisplaced = findSlot(afterBrokenSlots, source.FailRealmIdx, source.FailDomainIdx, source.VDiskIdx);
            UNIT_ASSERT_VALUES_EQUAL(stillMisplaced.NodeId, moved.NodeId);
            UNIT_ASSERT_VALUES_EQUAL(stillMisplaced.PDiskId, moved.PDiskId);
            UNIT_ASSERT_VALUES_EQUAL(std::ranges::count(afterBrokenSlots, moved.NodeId, &TVSlotPlacement::NodeId), 2);

            TSet<ui32> occupiedNodes;
            for (const auto& slot : slots) {
                occupiedNodes.insert(slot.NodeId);
            }
            for (const auto& slot : afterBrokenSlots) {
                occupiedNodes.insert(slot.NodeId);
            }
            repairTarget.reset();
            for (const auto& pdisk : afterBroken.GetPDisk()) {
                if (!occupiedNodes.contains(pdisk.GetNodeId()) && pdisk.GetDriveStatus() == NKikimrBlobStorage::ACTIVE) {
                    auto& target = repairTarget.emplace();
                    target.SetNodeId(pdisk.GetNodeId());
                    target.SetPDiskId(pdisk.GetPDiskId());
                    break;
                }
            }
            UNIT_ASSERT(repairTarget);
            groupGeneration = afterBroken.GetGroup(0).GetGroupGeneration();
            response = reassignWithTarget(moved, *repairTarget, [](NKikimrBlobStorage::TConfigRequest& req) {
                req.SetIgnoreGroupFailModelChecks(true);
            });
            UNIT_ASSERT_C(response.GetSuccess(), describeResponse(response));
            const auto repaired = findSlot(getGroupSlots(queryBaseConfig(), groupId),
                                          source.FailRealmIdx, source.FailDomainIdx, source.VDiskIdx);
            UNIT_ASSERT_VALUES_EQUAL(repaired.NodeId, repairTarget->GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(repaired.PDiskId, repairTarget->GetPDiskId());
        });
    }

    Y_UNIT_TEST_TWIN(AutomaticReassignmentCanIgnoreLayout, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 subgroupSize = block82 ? 12 : 8;
        TEnvironmentSetup env(subgroupSize, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); },
                           [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk2", NKikimrBlobStorage::ROT, false, false, 0},
            }, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "storage pool", 1, NKikimrBlobStorage::ROT, {}, request, erasure);
            auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

            request.Clear();
            request.AddCommand()->MutableUpdateSettings()->AddEnableGroupLayoutSanitizer(true);
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

            for (ui32 step = 0; step < 3; ++step) {
                const bool partialRepair = step == 2;
                if (partialRepair) {
                    request.Clear();
                    request.AddCommand()->MutableUpdateSettings()->AddEnableGroupLayoutSanitizer(false);
                    response = env.Invoke(request);
                    UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
                }
                const auto before = FetchBaseConfig(&env);
                const auto& group = before.GetGroup(0);
                const auto source = FindVSlot(before, group.GetVSlotId(step * 2));
                const auto& neighbor = group.GetVSlotId(step * 2 + 1);
                auto candidate = std::ranges::find_if(before.GetPDisk(), [&](const auto& pdisk) {
                    if (partialRepair) {
                        return std::ranges::none_of(group.GetVSlotId(), [&](const auto& slot) {
                            return slot.GetNodeId() == pdisk.GetNodeId();
                        });
                    }
                    return pdisk.GetNodeId() == neighbor.GetNodeId() && pdisk.GetPDiskId() != neighbor.GetPDiskId();
                });
                UNIT_ASSERT(candidate != before.GetPDisk().end());

                request.Clear();
                for (const auto& pdisk : before.GetPDisk()) {
                    auto *cmd = request.AddCommand()->MutableUpdateDriveStatus();
                    cmd->MutableHostKey()->SetNodeId(pdisk.GetNodeId());
                    cmd->SetPDiskId(pdisk.GetPDiskId());
                    cmd->SetStatus(&pdisk == &*candidate ? NKikimrBlobStorage::ACTIVE : NKikimrBlobStorage::INACTIVE);
                }
                response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

                request = MakeReassignRequest(source, group.GetGroupGeneration());
                request.SetIgnoreGroupFailModelChecks(true);
                response = env.Invoke(request);
                UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
                const auto rejected = FetchBaseConfig(&env);
                UNIT_ASSERT_VALUES_EQUAL(rejected.GetGroup(0).GetGroupGeneration(), group.GetGroupGeneration());
                UNIT_ASSERT(SameVSlotId(FindActiveVSlot(rejected, source).GetVSlotId(), source.GetVSlotId()));

                response = env.Invoke(request, true);
                if (!partialRepair) {
                    UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
                    request.SetIgnoreGroupLayoutChecks(true);
                    response = env.Invoke(request);
                }
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
                const auto after = FetchBaseConfig(&env);
                const auto moved = FindActiveVSlot(after, source);
                UNIT_ASSERT_VALUES_EQUAL(moved.GetVSlotId().GetNodeId(), candidate->GetNodeId());
                UNIT_ASSERT_VALUES_EQUAL(moved.GetVSlotId().GetPDiskId(), candidate->GetPDiskId());
            }
        });
    }

    Y_UNIT_TEST_TWIN(LayoutRepairDoesNotOverrideRequiredNode, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 subgroupSize = block82 ? 12 : 8;
        TEnvironmentSetup env(subgroupSize + 4, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); },
                           [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk2", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk3", NKikimrBlobStorage::ROT, false, false, 0},
            }, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "storage pool", 1, NKikimrBlobStorage::ROT, {}, request, erasure);
            auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

            const auto before = FetchBaseConfig(&env);
            const auto& group = before.GetGroup(0);
            const auto source = FindVSlot(before, group.GetVSlotId(0));
            const auto& neighbor = group.GetVSlotId(1);
            const auto target = std::ranges::find_if(before.GetPDisk(), [&](const auto& pdisk) {
                return pdisk.GetNodeId() == neighbor.GetNodeId() && pdisk.GetPDiskId() != neighbor.GetPDiskId();
            });
            UNIT_ASSERT(target != before.GetPDisk().end());

            request = MakeReassignRequest(source, group.GetGroupGeneration());
            request.SetIgnoreGroupFailModelChecks(true);
            request.SetIgnoreGroupLayoutChecks(true);
            auto *targetId = request.MutableCommand(0)->MutableReassignGroupDisk()->MutableTargetPDiskId();
            targetId->SetNodeId(target->GetNodeId());
            targetId->SetPDiskId(target->GetPDiskId());
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            const auto misplaced = FetchBaseConfig(&env);
            const auto moved = FindActiveVSlot(misplaced, source);
            UNIT_ASSERT_VALUES_EQUAL(moved.GetVSlotId().GetNodeId(), neighbor.GetNodeId());

            request.Clear();
            auto *settings = request.AddCommand()->MutableUpdateSettings();
            settings->AddEnableGroupLayoutSanitizer(true);
            settings->AddUseSelfHealLocalPolicy(true);
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

            request = MakeReassignRequest(source, misplaced.GetGroup(0).GetGroupGeneration());
            request.SetIgnoreGroupFailModelChecks(true);
            response = env.Invoke(request);
            UNIT_ASSERT_C(!response.GetSuccess(), response.DebugString());
            const auto rejected = FetchBaseConfig(&env);
            UNIT_ASSERT_VALUES_EQUAL(rejected.GetGroup(0).GetGroupGeneration(), misplaced.GetGroup(0).GetGroupGeneration());
            UNIT_ASSERT(SameVSlotId(FindActiveVSlot(rejected, source).GetVSlotId(), moved.GetVSlotId()));

            request.SetIgnoreGroupLayoutChecks(true);
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            const auto after = FetchBaseConfig(&env);
            const auto relocated = FindActiveVSlot(after, source);
            UNIT_ASSERT_VALUES_EQUAL(relocated.GetVSlotId().GetNodeId(), moved.GetVSlotId().GetNodeId());
            UNIT_ASSERT_UNEQUAL(relocated.GetVSlotId().GetPDiskId(), moved.GetVSlotId().GetPDiskId());
            UNIT_ASSERT_UNEQUAL(relocated.GetVSlotId().GetPDiskId(), neighbor.GetPDiskId());
        });
    }

    Y_UNIT_TEST_TWIN(PopulatePDiskMovesSelectedVDiskAndCreatesDonor, block82) {
        const TString erasure = block82 ? "block-8-2" : "block-4-2";
        const ui32 subgroupSize = block82 ? 12 : 8;
        TEnvironmentSetup env(subgroupSize + 4, 1);

        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk2", NKikimrBlobStorage::ROT, false, false, 0},
            }, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "storage pool", 1, NKikimrBlobStorage::ROT, {}, request, erasure);
            auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            EnableDonorMode(&env);

            const TBaseConfig before = FetchBaseConfig(&env);
            UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(before.GetGroup(0).VSlotIdSize(), subgroupSize);
            const TVSlot source = FindVSlot(before, before.GetGroup(0).GetVSlotId(subgroupSize - 1));
            const auto destination = FindSparePDisk(before, source.GetGroupId());
            UNIT_ASSERT_C(!IsVSlotOnPDisk(source, destination),
                "test requires source VDisk not to reside on destination PDisk");

            request = MakePopulateRequest(source, destination);
            request.SetIgnoreGroupFailModelChecks(true); // the test environment does not run VDisks
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT_C(response.GetStatus(0).GetSuccess(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).ReassignedItemSize(), 1);

            const TBaseConfig after = FetchBaseConfig(&env);
            const TVSlot acceptor = FindActiveVSlot(after, source);
            UNIT_ASSERT_VALUES_EQUAL(acceptor.GetVSlotId().GetNodeId(), destination.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(acceptor.GetVSlotId().GetPDiskId(), destination.GetPDiskId());
            UNIT_ASSERT_VALUES_EQUAL(acceptor.DonorsSize(), 1);
            UNIT_ASSERT(SameVSlotId(acceptor.GetDonors(0).GetVSlotId(), source.GetVSlotId()));
        });
    }

    void CheckFixedQuotaDonorAccountingAfterResize(bool dropDonor) {
        TEnvironmentSetup env(2, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); },
            [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);
                env.Runtime->EnableScheduleForActor(ResolveTablet(*env.Runtime, env.TabletId));

                NKikimrBlobStorage::TConfigRequest request;
                env.DefineBox(1, "box", {
                    {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                }, env.GetNodes(), request);
                auto* config = request.MutableCommand(0)->MutableDefineHostConfig()
                    ->MutableDrive(0)->MutablePDiskConfig();
                config->SetExpectedSlotSize(100ull << 30);
                config->SetMaxSlots(4);
                auto response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
                // Fixed-quota disks become available for placement once NodeWarden reports slot geometry.
                const auto disksBeforeMetrics = FetchBaseConfig(&env);
                for (const auto& disk : disksBeforeMetrics.GetPDisk()) {
                    const ui32 nodeIndex = disk.GetNodeId() - env.Runtime->GetNodeId(0);
                    const auto sender = env.Runtime->AllocateEdgeActor(nodeIndex);
                    const auto pipe = env.Runtime->ConnectToPipe(env.TabletId, sender, nodeIndex,
                        GetPipeConfigWithRetries());
                    env.Runtime->SendToPipe(pipe, sender, new TEvBlobStorage::TEvControllerRegisterNode(
                        disk.GetNodeId(), TVector<ui32>{}, TVector<ui32>{}, TVector<NPDisk::TDriveData>{}), nodeIndex);
                    env.Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(sender);
                    auto metrics = MakeHolder<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
                    auto* pdisk = metrics->Record.AddPDisksMetrics();
                    pdisk->SetPDiskId(disk.GetPDiskId());
                    pdisk->SetExpectedSlotSize(100ull << 30);
                    pdisk->SetEnforcedDynamicSlotSize(100ull << 30);
                    pdisk->SetExpectedSlotCount(4);
                    pdisk->SetSlotSizeInUnits(1);
                    pdisk->SetTotalSize(400ull << 30);
                    pdisk->SetUserChunkPoolSize(400ull << 30);
                    env.Runtime->SendToPipe(pipe, sender, metrics.Release(), nodeIndex);
                }
                const auto disksWithMetrics = FetchBaseConfig(&env);
                for (const auto& disk : disksWithMetrics.GetPDisk()) {
                    UNIT_ASSERT_VALUES_EQUAL(disk.GetPDiskMetrics().GetExpectedSlotCount(), 4);
                }
                request.Clear();
                env.DefineStoragePool(1, 1, "pool", 1, NKikimrBlobStorage::ROT, {}, request, "none");
                request.MutableCommand(request.CommandSize() - 1)->MutableDefineStoragePool()
                    ->SetDefaultGroupSizeInUnits(1);
                response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
                EnableDonorMode(&env);

                const auto before = FetchBaseConfig(&env);
                const TVSlot source = FindVSlot(before, before.GetGroup(0).GetVSlotId(0));
                request = MakePopulateRequest(source, FindSparePDisk(before, source.GetGroupId()));
                request.SetIgnoreGroupFailModelChecks(true); // This environment does not run VDisks.
                response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
                const auto acceptor = FindActiveVSlot(FetchBaseConfig(&env), source);
                UNIT_ASSERT_VALUES_EQUAL(acceptor.DonorsSize(), 1);
                const auto donor = acceptor.GetDonors(0);
                UNIT_ASSERT(SameVSlotId(donor.GetVSlotId(), source.GetVSlotId()));

                auto getSourceSlots = [&]() -> ui32 {
                    env.Runtime->SimulateSleep(TDuration::Seconds(6));
                    const auto sender = env.Runtime->AllocateEdgeActor();
                    env.Runtime->SendToPipe(env.TabletId, sender,
                        new NSysView::TEvSysView::TEvGetPDisksRequest(), 0, GetPipeConfigWithRetries());
                    const auto result = env.Runtime->GrabEdgeEventRethrow<NSysView::TEvSysView::TEvGetPDisksResponse>(sender);
                    for (const auto& disk : result->Get()->Record.GetEntries()) {
                        if (disk.GetKey().GetNodeId() == source.GetVSlotId().GetNodeId()
                                && disk.GetKey().GetPDiskId() == source.GetVSlotId().GetPDiskId()) {
                            return disk.GetInfo().GetNumActiveSlots();
                        }
                    }
                    UNIT_FAIL("Source PDisk missing from system view");
                    return 0;
                };
                UNIT_ASSERT_VALUES_EQUAL(getSourceSlots(), 1);

                request.Clear();
                auto* resize = request.AddCommand()->MutableChangeGroupSizeInUnits();
                resize->SetBoxId(1);
                resize->SetStoragePoolId(1);
                resize->SetItemConfigGeneration(1);
                resize->AddGroupId(source.GetGroupId());
                resize->SetSizeInUnits(2);
                response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

                if (dropDonor) {
                    request.Clear();
                    auto* drop = request.AddCommand()->MutableDropDonorDisk();
                    drop->MutableVSlotId()->CopyFrom(donor.GetVSlotId());
                    drop->MutableVDiskId()->CopyFrom(donor.GetVDiskId());
                    response = env.Invoke(request);
                    UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
                }
                UNIT_ASSERT_VALUES_EQUAL_C(getSourceSlots(), dropDonor ? 0u : 2u,
                    (dropDonor ? "Deleting the resized donor must leave zero occupied slots"
                               : "The live donor must acquire the new group weight"));
            });
    }

    Y_UNIT_TEST(FixedQuotaDonorWeightTracksGroupResize) {
        CheckFixedQuotaDonorAccountingAfterResize(false);
    }

    Y_UNIT_TEST(FixedQuotaDonorDeletionAfterResizeDoesNotUnderflow) {
        CheckFixedQuotaDonorAccountingAfterResize(true);
    }

    Y_UNIT_TEST(PopulatePDiskSuppressesDonorMode) {
        TEnvironmentSetup env(12, 1);

        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                {"/dev/disk2", NKikimrBlobStorage::ROT, false, false, 0},
            }, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "storage pool", 1, NKikimrBlobStorage::ROT, {}, request);
            auto response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            EnableDonorMode(&env);

            const TBaseConfig before = FetchBaseConfig(&env);
            UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 1);
            const TVSlot source = FindVSlot(before, before.GetGroup(0).GetVSlotId(0));
            const auto destination = FindSparePDisk(before, source.GetGroupId());
            UNIT_ASSERT_C(!IsVSlotOnPDisk(source, destination),
                "test requires source VDisk not to reside on destination PDisk");

            request = MakePopulateRequest(source, destination, true);
            request.SetIgnoreGroupFailModelChecks(true); // the test environment does not run VDisks
            response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT_C(response.GetStatus(0).GetSuccess(), response.DebugString());

            const TBaseConfig after = FetchBaseConfig(&env);
            const TVSlot acceptor = FindActiveVSlot(after, source);
            UNIT_ASSERT_VALUES_EQUAL(acceptor.GetVSlotId().GetNodeId(), destination.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(acceptor.GetVSlotId().GetPDiskId(), destination.GetPDiskId());
            UNIT_ASSERT_VALUES_EQUAL(acceptor.DonorsSize(), 0);
        });
    }

    Y_UNIT_TEST(MergeBoxes) {
        const ui32 numNodes = 50;
        const ui32 numNodes1 = 20;
        const ui32 numNodes2 = numNodes - numNodes1;
        const ui32 numGroups1 = numNodes1 * 3;
        const ui32 numGroups2 = numNodes2 * 4;
        TEnvironmentSetup env(numNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                TVector<TEnvironmentSetup::TNodeRecord> nodes1, nodes2;
                for (const auto& node : env.GetNodes()) {
                    (nodes1.size() < numNodes1 ? nodes1 : nodes2).push_back(node);
                }

                TSet<ui32> nodeIds1, nodeIds2;
                for (const auto& item : nodes1) {
                    nodeIds1.insert(std::get<2>(item));
                }
                for (const auto& item : nodes2) {
                    nodeIds2.insert(std::get<2>(item));
                }

                NKikimrBlobStorage::TConfigRequest request;
                env.DefineBox(1, "first box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes1, request);
                env.DefineStoragePool(1, 1, "first storage pool", numGroups1, NKikimrBlobStorage::ROT, {}, request);

                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                request.Clear();
                env.DefineBox(2, "second box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes2, request);
                env.DefineStoragePool(2, 1, "second storage pool", numGroups2, NKikimrBlobStorage::ROT, {}, request);

                response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

                ////////////////////////////////////////////////////////////////////////////////////////////////////////
                // merge boxes

                request.Clear();
                auto& cmd = *request.AddCommand()->MutableMergeBoxes();
                cmd.SetOriginBoxId(2);
                cmd.SetOriginBoxGeneration(1);
                cmd.SetTargetBoxId(1);
                cmd.SetTargetBoxGeneration(1);
                auto& item = *cmd.AddStoragePoolIdMap();
                item.SetOriginStoragePoolId(1);
                item.SetTargetStoragePoolId(2);

                response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                ////////////////////////////////////////////////////////////////////////////////////////////////////////
                // validate result

                request.Clear();
                {
                    auto& cmd = *request.AddCommand()->MutableReadBox();
                    cmd.AddBoxId(1);
                }

                request.AddCommand()->MutableQueryBaseConfig();

                response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                UNIT_ASSERT(response.GetStatus(0).GetSuccess());

                // check box nodes
                TSet<std::tuple<TString, i32>> nodes;
                for (const auto& node : env.GetNodes()) {
                    nodes.emplace(std::get<0>(node), std::get<1>(node));
                }
                UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).BoxSize(), 1);
                for (const auto& host : response.GetStatus(0).GetBox(0).GetHost()) {
                    const auto& key = host.GetKey();
                    const ui32 erased = nodes.erase(std::make_tuple(key.GetFqdn(), key.GetIcPort()));
                    UNIT_ASSERT_VALUES_EQUAL(erased, 1);
                }
                UNIT_ASSERT(nodes.empty());

                // validate base config
                ui32 num1 = 0, num2 = 0;
                {
                    const auto& baseConfig = response.GetStatus(1).GetBaseConfig();
                    for (const auto& pdisk : baseConfig.GetPDisk()) {
                        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetBoxId(), 1);
                    }
                    for (const auto& group : baseConfig.GetGroup()) {
                        UNIT_ASSERT_VALUES_EQUAL(group.GetBoxId(), 1);
                        const ui64 storagePoolId = group.GetStoragePoolId();
                        UNIT_ASSERT(storagePoolId == 1 || storagePoolId == 2);
                        ++(storagePoolId == 1 ? num1 : num2);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(num1, numGroups1);
                    UNIT_ASSERT_VALUES_EQUAL(num2, numGroups2);
                }

        });
    }

    Y_UNIT_TEST(MergeIntersectingBoxes) {
        const ui32 numNodes = 50;
        const ui32 numNodes1 = 20;
        const ui32 numGroups1 = numNodes * 3;
        const ui32 numGroups2 = numNodes1 * 4;
        TEnvironmentSetup env(numNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
                TFinalizer finalizer(env);
                env.Prepare(dispatchName, setup, outActiveZone);

                TVector<TEnvironmentSetup::TNodeRecord> nodes1, nodes2;
                for (const auto& node : env.GetNodes()) {
                    nodes1.push_back(node);
                    if (nodes2.size() < numNodes1) {
                        nodes2.push_back(node);
                    }
                }

                TSet<ui32> nodeIds1, nodeIds2;
                for (const auto& item : nodes1) {
                    nodeIds1.insert(std::get<2>(item));
                }
                for (const auto& item : nodes2) {
                    nodeIds2.insert(std::get<2>(item));
                }

                NKikimrBlobStorage::TConfigRequest request;
                env.DefineBox(1, "first box", {
                        {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes1, request);
                env.DefineStoragePool(1, 1, "first storage pool", numGroups1, NKikimrBlobStorage::ROT, {}, request);

                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                request.Clear();
                env.DefineBox(2, "second box", {
                        {"/dev/disk4", NKikimrBlobStorage::ROT, false, false, 0},
                        {"/dev/disk5", NKikimrBlobStorage::ROT, true,  false, 0},
                        {"/dev/disk6", NKikimrBlobStorage::SSD, false, false, 0},
                    }, nodes2, request);
                env.DefineStoragePool(2, 1, "second storage pool", numGroups2, NKikimrBlobStorage::ROT, {}, request);

                response = env.Invoke(request);
                UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

                ////////////////////////////////////////////////////////////////////////////////////////////////////////
                // merge boxes

                request.Clear();
                auto& cmd = *request.AddCommand()->MutableMergeBoxes();
                cmd.SetOriginBoxId(2);
                cmd.SetOriginBoxGeneration(1);
                cmd.SetTargetBoxId(1);
                cmd.SetTargetBoxGeneration(1);
                auto& item = *cmd.AddStoragePoolIdMap();
                item.SetOriginStoragePoolId(1);
                item.SetTargetStoragePoolId(2);

                response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                ////////////////////////////////////////////////////////////////////////////////////////////////////////
                // validate result

                request.Clear();
                request.AddCommand()->MutableReadBox();
                request.AddCommand()->MutableReadHostConfig();
                request.AddCommand()->MutableQueryBaseConfig();
                response = env.Invoke(request);
                UNIT_ASSERT(response.GetSuccess());

                THashMap<std::tuple<TString, i32>, ui32> nodeMap;
                for (const auto& node : env.GetNodes()) {
                    nodeMap.emplace(std::make_tuple(std::get<0>(node), std::get<1>(node)), std::get<2>(node));
                }

                // check box nodes
                using TDrives = std::set<TString>;
                THashMap<ui64, TDrives> hostConfigs;
                for (const auto& hostConfig : response.GetStatus(1).GetHostConfig()) {
                    std::set<TString>& paths = hostConfigs[hostConfig.GetHostConfigId()];
                    for (const auto& drive : hostConfig.GetDrive()) {
                        const auto [it, inserted] = paths.insert(drive.GetPath());
                        UNIT_ASSERT(inserted);
                    }
                }
                const auto& boxes = response.GetStatus(0).GetBox();
                UNIT_ASSERT_VALUES_EQUAL(boxes.size(), 1);
                const auto& box = boxes.at(0);
                UNIT_ASSERT_VALUES_EQUAL(box.HostSize(), numNodes);
                for (const auto& item : box.GetHost()) {
                    UNIT_ASSERT(hostConfigs.contains(item.GetHostConfigId()));
                    const auto& hostConfig = hostConfigs[item.GetHostConfigId()];
                    const auto& key = item.GetKey();
                    const auto keyTuple = std::make_tuple(key.GetFqdn(), key.GetIcPort());
                    UNIT_ASSERT(nodeMap.contains(keyTuple));
                    const ui32 nodeId = nodeMap[keyTuple];
                    if (nodeIds2.contains(nodeId)) { // 6 drives
                        UNIT_ASSERT_EQUAL(hostConfig, (TDrives{"/dev/disk1", "/dev/disk2", "/dev/disk3", "/dev/disk4", "/dev/disk5", "/dev/disk6"}));
                    } else { // 3 drives
                        UNIT_ASSERT_EQUAL(hostConfig, (TDrives{"/dev/disk1", "/dev/disk2", "/dev/disk3"}));
                    }
                }

                // validate base config
                ui32 num1 = 0, num2 = 0;
                {
                    const auto& baseConfig = response.GetStatus(2).GetBaseConfig();
                    for (const auto& pdisk : baseConfig.GetPDisk()) {
                        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetBoxId(), 1);
                    }
                    for (const auto& group : baseConfig.GetGroup()) {
                        UNIT_ASSERT_VALUES_EQUAL(group.GetBoxId(), 1);
                        const ui64 storagePoolId = group.GetStoragePoolId();
                        UNIT_ASSERT(storagePoolId == 1 || storagePoolId == 2);
                        ++(storagePoolId == 1 ? num1 : num2);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(num1, numGroups1);
                    UNIT_ASSERT_VALUES_EQUAL(num2, numGroups2);
                }

        });
    }

    Y_UNIT_TEST(MoveGroups) {
        const ui32 numNodes = 50;
        const ui32 numGroups1 = 100;
        const ui32 numGroups2 = 50;
        TEnvironmentSetup env(numNodes, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "first box", {
                    {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                    {"/dev/disk2", NKikimrBlobStorage::ROT, true,  false, 0},
                    {"/dev/disk3", NKikimrBlobStorage::SSD, false, false, 0},
                }, env.GetNodes(), request);
            env.DefineStoragePool(1, 1, "first storage pool", numGroups1, NKikimrBlobStorage::ROT, {}, request);
            env.DefineStoragePool(1, 2, "second storage pool", numGroups2, NKikimrBlobStorage::SSD, {}, request);

            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            UNIT_ASSERT(response.GetSuccess());

            auto check = [](const auto& proto) {
                google::protobuf::TextFormat::Printer p;
                p.SetSingleLineMode(true);
                TString buffer;
                p.PrintToString(proto, &buffer);
                UNIT_ASSERT_C(proto.GetSuccess(), buffer);
            };

            auto getGroupMapping = [&] {
                request.Clear();
                request.AddCommand()->MutableQueryBaseConfig();
                response = env.Invoke(request);
                check(response);
                const auto& base = response.GetStatus(0);
                check(base);
                const auto& config = base.GetBaseConfig();
                TMap<std::pair<ui64, ui64>, TSet<ui32>> groups;
                for (const auto& group : config.GetGroup()) {
                    groups[std::make_pair(group.GetBoxId(), group.GetStoragePoolId())].insert(group.GetGroupId());
                }
                return groups;
            };

            auto reference = getGroupMapping();

            auto& a = reference[std::make_pair(1, 1)];
            auto& b = reference[std::make_pair(1, 2)];

            UNIT_ASSERT_VALUES_EQUAL(a.size(), numGroups1);
            UNIT_ASSERT_VALUES_EQUAL(b.size(), numGroups2);

            request.Clear();
            auto *pb = request.AddCommand()->MutableMoveGroups();
            pb->SetBoxId(1);
            pb->SetOriginStoragePoolId(2);
            pb->SetOriginStoragePoolGeneration(1);
            pb->SetTargetStoragePoolId(1);
            pb->SetTargetStoragePoolGeneration(1);
            pb->AddExplicitGroupId(*b.begin());
            response = env.Invoke(request);
            check(response);
            a.insert(*b.begin());
            b.erase(b.begin());
            UNIT_ASSERT_VALUES_EQUAL(reference, getGroupMapping());

            request.Clear();
            pb = request.AddCommand()->MutableMoveGroups();
            pb->SetBoxId(1);
            pb->SetOriginStoragePoolId(2);
            pb->SetOriginStoragePoolGeneration(2);
            pb->SetTargetStoragePoolId(1);
            pb->SetTargetStoragePoolGeneration(2);
            pb->AddExplicitGroupId(*b.begin());
            response = env.Invoke(request);
            check(response);
            a.insert(*b.begin());
            b.erase(b.begin());
            UNIT_ASSERT_VALUES_EQUAL(reference, getGroupMapping());

            request.Clear();
            pb = request.AddCommand()->MutableMoveGroups();
            pb->SetBoxId(1);
            pb->SetOriginStoragePoolId(2);
            pb->SetOriginStoragePoolGeneration(3);
            pb->SetTargetStoragePoolId(1);
            pb->SetTargetStoragePoolGeneration(3);
            response = env.Invoke(request);
            check(response);
            a.merge(std::move(b));
            reference.erase(std::make_pair(1, 2));
            UNIT_ASSERT_VALUES_EQUAL(reference, getGroupMapping());
        });
    }

    Y_UNIT_TEST(SelectAllGroups) {
        const int numGroups = 80;
        TEnvironmentSetup env(10, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();

        NKikimrBlobStorage::TConfigRequest request;
        env.DefineBox(1, "test box", {
                                         {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk2", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk3", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk4", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk5", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk6", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk7", NKikimrBlobStorage::ROT, false, false, 0},
                                         {"/dev/disk8", NKikimrBlobStorage::ROT, false, false, 0},
                                     },
                      env.GetNodes(), request);

        env.DefineStoragePool(1, 1, "test pool", numGroups, NKikimrBlobStorage::ROT, false, request);

        NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
        UNIT_ASSERT(response.GetSuccess());

        {
            NKikimrBlobStorage::TEvControllerSelectGroups request;
            request.SetReturnAllMatchingGroups(true);

            auto* p = request.AddGroupParameters();
            p->SetErasureSpecies(TBlobStorageGroupType::Erasure4Plus2Block);
            p->SetDesiredPDiskCategory(0);
            p->SetDesiredVDiskCategory(0);

            NKikimrBlobStorage::TEvControllerSelectGroupsResult res = env.SelectGroups(request);
            UNIT_ASSERT_VALUES_EQUAL(res.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res.MatchingGroupsSize(), 1);
            THashSet<ui32> groupIds;
            for (const auto& item : res.GetMatchingGroups(0).GetGroups()) {
                UNIT_ASSERT(groupIds.insert(item.GetGroupID()).second);
            }
            UNIT_ASSERT_VALUES_EQUAL(groupIds.size(), numGroups);
        }
    }

    Y_UNIT_TEST(SystemViewGroupsEmptyOpenRange) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();

        NKikimrBlobStorage::TConfigRequest config;
        env.DefineBox(1, "test box", {
            {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
        }, env.GetNodes(), config);
        env.DefineStoragePool(1, 1, "test pool", 1, NKikimrBlobStorage::ROT, false, config, "none");
        UNIT_ASSERT(env.Invoke(config).GetSuccess());
        env.Runtime->SimulateSleep(TDuration::Seconds(10));

        using TEvSysView = NSysView::TEvSysView;
        const TActorId edge = env.Runtime->AllocateEdgeActor();
        env.Runtime->SendToPipe(env.TabletId, edge, new TEvSysView::TEvGetGroupsRequest,
            env.NodeId, GetPipeConfigWithRetries());
        auto groups = env.Runtime->GrabEdgeEventRethrow<TEvSysView::TEvGetGroupsResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(groups->Get()->Record.EntriesSize(), 1);
        const ui32 groupId = groups->Get()->Record.GetEntries(0).GetKey().GetGroupId();

        auto request = MakeHolder<TEvSysView::TEvGetGroupsRequest>();
        request->Record.MutableFrom()->SetGroupId(groupId);
        request->Record.SetInclusiveFrom(false);
        request->Record.MutableTo()->SetGroupId(groupId);
        request->Record.SetInclusiveTo(false);
        env.Runtime->SendToPipe(env.TabletId, edge, request.Release(), env.NodeId, GetPipeConfigWithRetries());
        auto response = env.Runtime->GrabEdgeEventRethrow<TEvSysView::TEvGetGroupsResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.EntriesSize(), 0);
    }

    Y_UNIT_TEST(SystemViewGroupsReversedRange) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();

        NKikimrBlobStorage::TConfigRequest config;
        env.DefineBox(1, "test box", {
            {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
        }, env.GetNodes(), config);
        env.DefineStoragePool(1, 1, "test pool", 2, NKikimrBlobStorage::ROT, false, config, "none");
        UNIT_ASSERT(env.Invoke(config).GetSuccess());
        env.Runtime->SimulateSleep(TDuration::Seconds(10));

        using TEvSysView = NSysView::TEvSysView;
        const TActorId edge = env.Runtime->AllocateEdgeActor();
        env.Runtime->SendToPipe(env.TabletId, edge, new TEvSysView::TEvGetGroupsRequest,
            env.NodeId, GetPipeConfigWithRetries());
        auto groups = env.Runtime->GrabEdgeEventRethrow<TEvSysView::TEvGetGroupsResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(groups->Get()->Record.EntriesSize(), 2);
        const ui32 fromGroupId = groups->Get()->Record.GetEntries(1).GetKey().GetGroupId();
        const ui32 toGroupId = groups->Get()->Record.GetEntries(0).GetKey().GetGroupId();
        UNIT_ASSERT(toGroupId < fromGroupId);

        auto request = MakeHolder<TEvSysView::TEvGetGroupsRequest>();
        request->Record.MutableFrom()->SetGroupId(fromGroupId);
        request->Record.SetInclusiveFrom(true);
        request->Record.MutableTo()->SetGroupId(toGroupId);
        request->Record.SetInclusiveTo(false);
        env.Runtime->SendToPipe(env.TabletId, edge, request.Release(), env.NodeId, GetPipeConfigWithRetries());
        auto response = env.Runtime->GrabEdgeEventRethrow<TEvSysView::TEvGetGroupsResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.EntriesSize(), 0);
    }

    Y_UNIT_TEST(BackupPoolCommandsRespectPileLifecycle) {
        TEnvironmentSetup env(2, 1);
        TFinalizer finalizer(env);
        env.SetupRuntime(env.NodeCount, env.DataCenterCount);
        env.Runtime->GetAppData().DomainsInfo->AddHive(MakeDefaultHiveID());
        env.SetupStorage();

        auto config = std::make_shared<NKikimrBlobStorage::TStorageConfig>();
        auto bridge = std::make_shared<TBridgeInfo>();
        const auto nodes = env.GetNodes();
        bridge->Piles.resize(2);
        for (size_t i = 0; i < bridge->Piles.size(); ++i) {
            auto& pile = bridge->Piles[i];
            pile.BridgePileId = TBridgePileId::FromPileIndex(i);
            pile.Name = i ? "backup" : "regular";
            pile.State = NKikimrBridge::TClusterState::SYNCHRONIZED;
            config->MutableClusterState()->AddPerPileState(pile.State);
            const auto& [host, port, nodeId] = nodes.at(i);
            auto* node = config->AddAllNodes();
            node->SetHost(host);
            node->SetPort(port);
            node->SetNodeId(nodeId);
            node->MutableLocation()->SetRack(host);
            node->MutableLocation()->SetBridgePileName(pile.Name);
            pile.StaticNodeIds.push_back(nodeId);
            bridge->StaticNodeIdToPile.emplace(nodeId, &pile);
        }
        bridge->PrimaryPile = bridge->SelfNodePile = &bridge->Piles[0];
        bridge->Piles[1].Type = NKikimrBridge::BACKUP;
        bridge->Piles[1].BackupDefinitionGeneration = 1;
        bridge->Piles[1].Backup.MutableS3()->MutableSettings()->SetBucket("backup");
        bridge->Piles[1].Backup.AddChannelProfiles()->SetStoragePoolName("channels");

        TTestActorRuntimeBase::TEventFilter previous;
        previous = env.Runtime->SetEventFilter([&](TTestActorRuntimeBase& runtime, TAutoPtr<IEventHandle>& event) {
            if (event->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                auto* update = event->Get<TEvNodeWardenStorageConfig>();
                update->Config = config;
                update->BridgeInfo = bridge;
                update->SelfManagementEnabled = true;
            }
            return previous(runtime, event);
        });
        env.SetupTablet();

        NKikimrBlobStorage::TConfigRequest request;
        request.SetIgnoreGroupReserve(true);
        env.DefineBox(1, "box", {{"/dev/disk", NKikimrBlobStorage::ROT, false, false, 0}}, nodes, request);
        auto defineBackupPool = [&](ui64 id, const TString& name, ui32 groups,
                NKikimrBlobStorage::EPDiskType type = NKikimrBlobStorage::ROT) {
            env.DefineStoragePool(1, id, name, groups, type, {}, request, "none");
            request.MutableCommand()->rbegin()->MutableDefineStoragePool()->SetBackupPileName("backup");
        };
        defineBackupPool(1, "channels", 1);
        request.MutableCommand()->rbegin()->MutableDefineStoragePool()->MutablePDiskFilter(0)
            ->AddProperty()->MutableLocation()->SetBridgePileName("backup");
        defineBackupPool(2, "unused", 0);
        auto response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        env.Runtime->SetEventFilter(previous);

        for (const char* pileName : {"regular", ""}) {
            request.Clear();
            defineBackupPool(3, "misplaced", 0);
            request.MutableCommand()->rbegin()->MutableDefineStoragePool()->MutablePDiskFilter(0)
                ->AddProperty()->MutableLocation()->SetBridgePileName(pileName);
            const auto result = env.Invoke(request);
            UNIT_ASSERT_C(!result.GetSuccess(), result.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetErrorDescription(), "PDisk location selects a different pile");
        }

        request.Clear();
        auto* remove = request.AddCommand()->MutableDeleteStoragePool();
        remove->SetBoxId(1);
        remove->SetStoragePoolId(1);
        remove->SetItemConfigGeneration(1);
        response = env.Invoke(request);
        UNIT_ASSERT(!response.GetSuccess());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "still in use");
        remove->SetStoragePoolId(2);
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        const auto before = FetchBaseConfig(&env);
        UNIT_ASSERT_VALUES_EQUAL(before.GroupSize(), 1);
        const auto slot = FindVSlot(before, before.GetGroup(0).GetVSlotId(0));
        auto checkRefused = [&](NKikimrBlobStorage::TConfigRequest change) {
            change.SetIgnoreGroupFailModelChecks(true);
            const auto result = env.Invoke(change);
            UNIT_ASSERT_C(!result.GetSuccess(), result.DebugString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetErrorDescription(), "unable to restore its data");
        };
        NKikimrBlobStorage::TConfigRequest wipe;
        auto* cmd = wipe.AddCommand()->MutableWipeVDisk();
        cmd->MutableVSlotId()->CopyFrom(slot.GetVSlotId());
        VDiskIDFromVDiskID(TVDiskID(slot.GetGroupId(), slot.GetGroupGeneration(), slot.GetFailRealmIdx(),
            slot.GetFailDomainIdx(), slot.GetVDiskIdx()), cmd->MutableVDiskId());
        checkRefused(std::move(wipe));
        checkRefused(MakeReassignRequest(slot, slot.GetGroupGeneration()));

        request.Clear();
        request.SetRollback(true);
        auto proposed = *config;
        proposed.MutableClusterState()->SetPerPileState(1, NKikimrBridge::TClusterState::INACTIVE);
        request.MutableStorageConfig()->PackFrom(proposed);
        auto* resize = request.AddCommand()->MutableChangeGroupSizeInUnits();
        resize->SetBoxId(1);
        resize->SetStoragePoolId(1);
        resize->SetItemConfigGeneration(1);
        resize->AddGroupId(before.GetGroup(0).GetGroupId());
        resize->SetSizeInUnits(2);
        response = env.Invoke(request);
        UNIT_ASSERT(!response.GetRollbackSuccess());
        UNIT_ASSERT_STRING_CONTAINS(response.GetErrorDescription(), "cannot fit individual groups");

        request.Clear();
        env.DefineStoragePool(1, 2, "unused", 0, NKikimrBlobStorage::ROT, {}, request, "none");
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(FetchBaseConfig(&env).GetGroup(0).GetGroupSizeInUnits(), before.GetGroup(0).GetGroupSizeInUnits());

        request.Clear();
        request.SetIgnoreGroupReserve(true);
        defineBackupPool(3, "unreferenced", 1);
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());
        UNIT_ASSERT_VALUES_EQUAL(FetchBaseConfig(&env).GroupSize(), 1);
        request.Clear();
        remove = request.AddCommand()->MutableDeleteStoragePool();
        remove->SetBoxId(1);
        remove->SetStoragePoolId(3);
        remove->SetItemConfigGeneration(1);
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

#if !defined(_win_) && !defined(KIKIMR_DISABLE_S3_OPS)
        request.Clear();
        auto* update = request.AddCommand()->MutableUpdateBlobDepotS3();
        update->SetBackupPileName("backup");
        update->MutableUpdate()->MutableCredentials()->SetAccessKey("access");
        update->MutableUpdate()->MutableCredentials()->SetSecretKey("secret");
        UNIT_ASSERT(env.Invoke(request).GetSuccess());
        // A pool staged while inactive must not prevent provisioning if no channel uses it and no disk matches it.
        request.Clear();
        request.MutableStorageConfig()->PackFrom(proposed);
        defineBackupPool(4, "staged", 1, NKikimrBlobStorage::SSD);
        response = env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.DebugString());

        auto validate = MakeHolder<TEvBlobStorage::TEvControllerDistconfRequest>();
        validate->Record.SetOperation(NKikimrBlobStorage::TEvControllerDistconfRequest::ValidateAddBridgePile);
        bridge->Piles[1].BridgePileId.CopyToProto(&validate->Record,
            &NKikimrBlobStorage::TEvControllerDistconfRequest::SetBridgePileId);
        proposed.MutableClusterState()->SetPerPileState(1, NKikimrBridge::TClusterState::DISCONNECTED);
        validate->Record.MutableStorageConfig()->PackFrom(proposed);
        const auto edge = env.Runtime->AllocateEdgeActor();
        env.Runtime->SendToPipe(env.TabletId, edge, validate.Release(), env.NodeId, GetPipeConfigWithRetries());
        const auto validated = env.Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerDistconfResponse>(edge);
        const auto& result = validated->Get()->Record;
        UNIT_ASSERT_C(result.GetStatus() == NKikimrBlobStorage::TEvControllerDistconfResponse::OK, result.DebugString());
#endif
    }

    Y_UNIT_TEST(BackupMemberReportsSizeInUnitsWithoutAConnectedPhysicalMember) {
        const auto id = TGroupId::FromValue(TGroupID(EGroupConfigurationType::Virtual, 1, 1).GetRaw());
        TBlobStorageController::TGroupInfo member(id, 1, 0, TBlobStorageGroupType::ErasureNone,
            0, NKikimrBlobStorage::TVDiskKind::Default, 0, 0, TString(), TString(), 0, 0, false, false,
            2, TBridgePileId::FromPileIndex(1), TBoxStoragePoolId(1, 1), 0, 0, 0, false);
        member.BridgeProxyGroupId = TGroupId::FromValue(0x8200000f);
        member.VirtualGroupState = NKikimrBlobStorage::EVirtualGroupState::WORKING;

        NKikimrBlobStorage::TGroupMetrics::TGroupParameters params;
        UNIT_ASSERT(!member.FillInGroupParameters(&params, nullptr));
        UNIT_ASSERT_VALUES_EQUAL(params.GetGroupSizeInUnits(), 2);

        auto* depot = member.GroupMetrics.emplace().MutableGroupParameters();
        depot->SetSpaceColor(NKikimrBlobStorage::TPDiskSpaceColor::GREEN);
        depot->SetAvailableSize(0);
        depot->SetAllocatedSize(12);
        depot->MutableAssuredResources()->SetSpace(100);
        params.Clear();
        UNIT_ASSERT(member.FillInGroupParameters(&params, nullptr));
        UNIT_ASSERT_VALUES_EQUAL(params.GetGroupSizeInUnits(), 2);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAllocatedSize(), 12);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAssuredResources().GetSpace(), 100);

        // A connected physical member already contributed these values.
        params.SetGroupSizeInUnits(3);
        params.SetSpaceColor(NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
        params.SetAvailableSize(50);
        params.SetAllocatedSize(30);
        params.MutableAssuredResources()->SetSpace(80);
        params.MutableCurrentResources()->SetIOPS(2);
        UNIT_ASSERT(member.FillInGroupParameters(&params, nullptr));
        UNIT_ASSERT_VALUES_EQUAL(params.GetGroupSizeInUnits(), 3);
        UNIT_ASSERT_VALUES_EQUAL(params.GetSpaceColor(), NKikimrBlobStorage::TPDiskSpaceColor::YELLOW);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAvailableSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAllocatedSize(), 30);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAssuredResources().GetSpace(), 80);
        UNIT_ASSERT_VALUES_EQUAL(params.GetCurrentResources().GetIOPS(), 2);
    }

    Y_UNIT_TEST(EmptyPhysicalGroupIsNotListableAndDoesNotCrashResourceCalculation) {
        TBlobStorageController::TGroupInfo group(TGroupId::FromValue(0x8200000f), 2, 0,
            TBlobStorageGroupType::Erasure4Plus2Block, 0, NKikimrBlobStorage::TVDiskKind::Default,
            0, 0, TString(), TString(), 0, 0, false, true, 0, TBridgePileId(), TBoxStoragePoolId(1, 1),
            0, 0, 0, false);

        UNIT_ASSERT(!group.Listable());

        NKikimrBlobStorage::TGroupMetrics::TGroupParameters params;
        UNIT_ASSERT(!group.FillInGroupParameters(&params, nullptr));
        UNIT_ASSERT_VALUES_EQUAL(params.GetGroupSizeInUnits(), 0);
    }

    Y_UNIT_TEST(AddDriveSerial) {
        TEnvironmentSetup env(10, 1);
        auto test = [&] (const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            for (int i = 0; i < 3; ++i) {
                NKikimrBlobStorage::TConfigRequest request;
                auto pb = request.AddCommand()->MutableAddDriveSerial();
                pb->SetSerial("SN_123");
                pb->SetBoxId(1);
                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(!response.GetSuccess());
                UNIT_ASSERT(response.StatusSize() == 1);
                UNIT_ASSERT(!response.GetStatus(0).GetSuccess());
                UNIT_ASSERT(response.GetStatus(0).GetErrorDescription());
            }
        };
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, test);
    }

    Y_UNIT_TEST(AddDriveSerialMassive) {
        TEnvironmentSetup env(10, 1);
        auto test = [&] (const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            const size_t disksCount = 10;
            for (size_t i = 0; i < disksCount; ++i) {
                NKikimrBlobStorage::TConfigRequest request;
                auto pb = request.AddCommand()->MutableAddDriveSerial();
                pb->SetSerial(TStringBuilder() << "SN_" << i);
                pb->SetBoxId(1);
                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(!response.GetSuccess());
                UNIT_ASSERT(response.StatusSize() == 1);
                UNIT_ASSERT(!response.GetStatus(0).GetSuccess());
                UNIT_ASSERT(response.GetStatus(0).GetErrorDescription());
            }
            for (size_t i = 0; i < disksCount; ++i) {
                NKikimrBlobStorage::TConfigRequest request;
                auto pb = request.AddCommand()->MutableRemoveDriveSerial();
                pb->SetSerial(TStringBuilder() << "SN_" << i);
                NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
                UNIT_ASSERT(!response.GetSuccess());
                UNIT_ASSERT(response.StatusSize() == 1);
                UNIT_ASSERT(!response.GetStatus(0).GetSuccess());
                UNIT_ASSERT(response.GetStatus(0).GetErrorDescription());
            }
        };
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, test);
    }

    Y_UNIT_TEST(OverlayMap) {
        for (ui32 iter = 0; iter < 100; ++iter) {
            struct TItem {
                ui32 Value;

                TItem() = default;
                TItem(TItem&&) = default;
                TItem(const TItem&) = default;

                TItem(ui32 value)
                    : Value(value)
                {}

                bool operator ==(const TItem& other) const {
                    return Value == other.Value;
                }

                void OnClone(const THolder<TItem>&) {}
                void OnCommit(...) {}
                void OnRollback(...) {}
            };

            TMap<ui32, THolder<TItem>> base, reference;

            for (ui32 i = 0; i < 1000; ++i) {
                ui32 index = RandomNumber<ui32>(1000);
                base[index] = MakeHolder<TItem>(i);
                reference[index] = MakeHolder<TItem>(i);
                Ctest << "initial " << index << " -> " << i << Endl;
            }

            TOverlayMap<ui32, TItem> overlay(base);

            for (ui32 i = 0; i < 100; ++i) {
                bool deleteSomething = reference && RandomNumber<ui32>(100) < 20;
                if (deleteSomething) {
                    const ui32 index = RandomNumber(reference.size());
                    auto it = reference.begin();
                    std::advance(it, index);
                    Ctest << "deleting " << it->first << Endl;
                    overlay.DeleteExistingEntry(it->first);
                    reference.erase(it);
                } else {
                    const ui32 index = RandomNumber<ui32>(1000);
                    const ui32 value = RandomNumber<ui32>();
                    if (reference.count(index)) {
                        Ctest << "updating " << index << " -> " << value << Endl;
                        TItem *valp = overlay.FindForUpdate(index);
                        Y_ABORT_UNLESS(valp);
                        valp->Value = value;
                    } else {
                        Ctest << "inserting " << index << " -> " << value << Endl;
                        overlay.ConstructInplaceNewEntry(index, value);
                    }
                    reference[index] = MakeHolder<TItem>(value);
                }
            }

            TMap<ui32, TItem> generated;
            overlay.ForEach([&](ui32 key, const TItem& value) {
                const bool inserted = generated.emplace(key, value).second;
                UNIT_ASSERT(inserted);
            });

            auto downgradeMap = [](const TMap<ui32, THolder<TItem>>& m) {
                TMap<ui32, TItem> res;
                for (auto&& [key, value] : m) {
                    UNIT_ASSERT(value);
                    res.emplace(key, *value);
                }
                return res;
            };

            UNIT_ASSERT_EQUAL(generated, downgradeMap(reference));

            overlay.Commit();

            UNIT_ASSERT_EQUAL(downgradeMap(base), downgradeMap(reference));
        }
    }

    struct TBeta;

    struct TAlpha : TIndirectReferable<TAlpha> {
        const unsigned Key;
        unsigned Value = 0;
        TMap<unsigned, TIndirectReferable<TBeta>::TPtr> BetaRefs;

        TAlpha(unsigned key) : Key(key) {}
        TAlpha(const TAlpha&) = default;

        void OnCommit();
    };

    struct TBeta : TIndirectReferable<TBeta> {
        const unsigned Key;
        unsigned Value = 0;
        TMap<unsigned, TIndirectReferable<TAlpha>::TPtr> AlphaRefs;

        TBeta(unsigned key) : Key(key) {}
        TBeta(const TBeta&) = default;

        void OnCommit();
    };

    void TAlpha::OnCommit() {
        for (const auto& [key, value] : BetaRefs) {
            value.Mutable().AlphaRefs[Key] = this;
        }
    }

    void TBeta::OnCommit() {
        for (const auto& [key, value] : AlphaRefs) {
            value.Mutable().BetaRefs[Key] = this;
        }
    }

    Y_UNIT_TEST(OverlayMapCrossReferences) {
        struct TState {
            TOverlayMap<unsigned, TAlpha> Alphas;
            TOverlayMap<unsigned, TBeta> Betas;

            TState(TMap<unsigned, THolder<TAlpha>>& alphas, TMap<unsigned, THolder<TBeta>>& betas)
                : Alphas(alphas)
                , Betas(betas)
            {}
        };

        for (int iter = 0; iter < 100; ++iter) {
            Ctest << "Next iteration\n";
            const unsigned num = 1000;
            TMap<unsigned, THolder<TAlpha>> alphas;
            TMap<unsigned, THolder<TBeta>> betas;
            for (unsigned key = 0; key < num; ++key) {
                alphas.emplace(key, MakeHolder<TAlpha>(key));
                betas.emplace(key, MakeHolder<TBeta>(key));
                Ctest << Sprintf("Alpha[%u]# %p\n", key, alphas[key].Get());
                Ctest << Sprintf("Beta[%u]# %p\n", key, alphas[key].Get());
            }
            for (int i = 0; i < 1000; ++i) {
                const unsigned a = RandomNumber(num);
                const unsigned b = RandomNumber(num);
                alphas[a]->BetaRefs[b] = betas[b].Get();
                betas[b]->AlphaRefs[a] = alphas[a].Get();
            }

            TState state(alphas, betas);

            THashSet<unsigned> alphaKeys, betaKeys;
            for (int i = 0; i < 100; ++i) {
                alphaKeys.insert(RandomNumber(num));
                betaKeys.insert(RandomNumber(num));
            }

            for (unsigned key : alphaKeys) {
                Ctest << Sprintf("Alphas.FindForUpdate Key# %u\n", key);
                ++state.Alphas.FindForUpdate(key)->Value;
            }
            for (unsigned key : betaKeys) {
                Ctest << Sprintf("Betas.FindForUpdate Key# %u\n", key);
                ++state.Betas.FindForUpdate(key)->Value;
            }

            for (unsigned key = 0; key < num; ++key) {
                UNIT_ASSERT_VALUES_EQUAL(key, state.Alphas.Find(key)->Key);
                UNIT_ASSERT_VALUES_EQUAL(key, state.Betas.Find(key)->Key);

                const TAlpha *alpha = state.Alphas.Find(key);
                UNIT_ASSERT_VALUES_EQUAL(alpha->Value, alphaKeys.count(key));
                for (const auto& [key, value] : alpha->BetaRefs) {
                    UNIT_ASSERT_VALUES_EQUAL(Sprintf("%p", (const TBeta*)value), Sprintf("%p", state.Betas.Find(key)));
                }

                const TBeta *beta = state.Betas.Find(key);
                UNIT_ASSERT_VALUES_EQUAL(beta->Value, betaKeys.count(key));
                for (const auto& [key, value] : beta->AlphaRefs) {
                    UNIT_ASSERT_VALUES_EQUAL(Sprintf("%p", (const TAlpha*)value), Sprintf("%p", state.Alphas.Find(key)));
                }
            }

            state.Alphas.Commit();
            state.Betas.Commit();

            for (unsigned key = 0; key < num; ++key) {
                const TAlpha& alpha = *alphas.at(key);
                UNIT_ASSERT_VALUES_EQUAL(alpha.Value, alphaKeys.count(key));
                for (const auto& [key, value] : alpha.BetaRefs) {
                    UNIT_ASSERT_VALUES_EQUAL((const TBeta*)value, betas.at(key).Get());
                }

                const TBeta& beta = *betas.at(key);
                UNIT_ASSERT_VALUES_EQUAL(beta.Value, betaKeys.count(key));
                for (const auto& [key, value] : beta.AlphaRefs) {
                    UNIT_ASSERT_VALUES_EQUAL((const TAlpha*)value, alphas.at(key).Get());
                }
            }
        }
    }

    Y_UNIT_TEST(OverlayMapRollbackAfterCloneThenDelete) {
        TMap<unsigned, THolder<TAlpha>> alphas;
        alphas.emplace(1, MakeHolder<TAlpha>(1));

        {
            TOverlayMap<unsigned, TAlpha> overlay(alphas);
            UNIT_ASSERT(overlay.FindForUpdate(1));
            overlay.DeleteExistingEntry(1);
            overlay.Rollback();
        }

        TOverlayMap<unsigned, TAlpha> overlay(alphas);
        const TAlpha *alpha = overlay.FindForUpdate(1);
        UNIT_ASSERT(alpha);
        UNIT_ASSERT_VALUES_EQUAL(alpha->Key, 1);
    }

    Y_UNIT_TEST(CommandRollbackWhenAlone) {
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            auto* cmd = request.AddCommand()->MutableDefineHostConfig();
            cmd->SetHostConfigId(1);
            cmd->SetName("TestCommandRollbackWhenAlone");
            request.SetRollback(true);

            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            Cerr << (TStringBuilder() << response.DebugString() << Endl);

            UNIT_ASSERT(!response.GetSuccess());
            UNIT_ASSERT(response.GetRollbackSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response.GetErrorDescription(), "transaction rollback");

            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT(response.GetStatus(0).GetSuccess());
        });
    }

    Y_UNIT_TEST(CommandRollbackWhenCombined) {
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request1;
            request1.AddCommand()->MutableReadHostConfig();
            auto* cmd = request1.AddCommand()->MutableDefineHostConfig();
            cmd->SetHostConfigId(1);
            cmd->SetName("TestCommandRollbackWhenCombined");
            request1.AddCommand()->MutableReadHostConfig();
            request1.SetRollback(true);

            NKikimrBlobStorage::TConfigResponse response1 = env.Invoke(request1);
            Cerr << (TStringBuilder() << response1.DebugString() << Endl);

            UNIT_ASSERT(!response1.GetSuccess());
            UNIT_ASSERT(response1.GetRollbackSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response1.GetErrorDescription(), "transaction rollback");
            UNIT_ASSERT_VALUES_EQUAL(response1.StatusSize(), 3);

            UNIT_ASSERT(response1.GetStatus(0).GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response1.GetStatus(0).HostConfigSize(), 0);

            UNIT_ASSERT(response1.GetStatus(1).GetSuccess());

            UNIT_ASSERT(response1.GetStatus(2).GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response1.GetStatus(2).HostConfigSize(), 1);

            NKikimrBlobStorage::TConfigRequest request2;
            request2.AddCommand()->MutableReadHostConfig();
            NKikimrBlobStorage::TConfigResponse response2 = env.Invoke(request2);
            Cerr << (TStringBuilder() << response2.DebugString() << Endl);
            UNIT_ASSERT(response2.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response2.StatusSize(), 1);
            UNIT_ASSERT(response2.GetStatus(0).GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response2.GetStatus(0).HostConfigSize(), 0);
        });
    }

    Y_UNIT_TEST(SoleCommandRollback) {
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            using TColor = NKikimrBlobStorage::TPDiskSpaceColor;
            auto updateSettings = [&env](TColor::E colorBorder, bool rollback = false) {
                NKikimrBlobStorage::TConfigRequest request;
                auto* us = request.AddCommand()->MutableUpdateSettings();
                us->AddPDiskSpaceColorBorder(colorBorder);
                request.SetRollback(rollback);
                return env.Invoke(request);
            };

            NKikimrBlobStorage::TConfigResponse response1 = updateSettings(TColor::CYAN);
            Cerr << (TStringBuilder() << response1.DebugString() << Endl);
            UNIT_ASSERT_C(response1.GetSuccess(), response1.GetErrorDescription());

            NKikimrBlobStorage::TConfigResponse response2 = updateSettings(TColor::YELLOW, true);
            Cerr << (TStringBuilder() << response2.DebugString() << Endl);
            UNIT_ASSERT(!response2.GetSuccess());
            UNIT_ASSERT(response2.GetRollbackSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response2.GetErrorDescription(), "transaction rollback");
            UNIT_ASSERT_VALUES_EQUAL(response2.StatusSize(), 1);
            UNIT_ASSERT(response2.GetStatus(0).GetSuccess());

            NKikimrBlobStorage::TConfigRequest request3;
            request3.AddCommand()->MutableQueryBaseConfig();
            NKikimrBlobStorage::TConfigResponse response3 = env.Invoke(request3);
            Cerr << (TStringBuilder() << response3.DebugString() << Endl);
            UNIT_ASSERT(response3.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response3.StatusSize(), 1);
            auto baseConfig = response3.GetStatus(0).GetBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(baseConfig.GetSettings().GetPDiskSpaceColorBorder(0), TColor::CYAN);
        });
    }

    Y_UNIT_TEST(SoleCommandErrorWhenCombined) {
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            request.AddCommand()->MutableDefineHostConfig();
            request.AddCommand()->MutableEnableSelfHeal();
            request.AddCommand()->MutableQueryBaseConfig();
            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            Cerr << (TStringBuilder() << response.DebugString() << Endl);
            UNIT_ASSERT(!response.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response.GetErrorDescription(), "command must be sole");
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 2);

            UNIT_ASSERT(response.GetStatus(0).GetSuccess());

            UNIT_ASSERT(!response.GetStatus(1).GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(1).GetErrorDescription(), "command must be sole");
        });
    }

    Y_UNIT_TEST(DefineHostConfigValidatesExpectedSlotSettings) {
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            auto invoke = [&](ui64 hostConfigId, auto configurePDiskConfig) {
                NKikimrBlobStorage::TConfigRequest request;
                auto* cmd = request.AddCommand()->MutableDefineHostConfig();
                cmd->SetHostConfigId(hostConfigId);
                cmd->SetName(TStringBuilder() << "DefineHostConfigValidatesExpectedSlotSettings" << hostConfigId);
                auto* drive = cmd->AddDrive();
                drive->SetPath(TStringBuilder() << "/dev/disk" << hostConfigId);
                drive->SetType(NKikimrBlobStorage::ROT);
                configurePDiskConfig(*drive->MutablePDiskConfig());
                return env.Invoke(request);
            };

            auto expectInvalid = [](const NKikimrBlobStorage::TConfigResponse& response, TStringBuf error) {
                Cerr << (TStringBuilder() << response.DebugString() << Endl);
                UNIT_ASSERT(!response.GetSuccess());
                UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
                UNIT_ASSERT(!response.GetStatus(0).GetSuccess());
                UNIT_ASSERT_C(response.GetStatus(0).GetErrorDescription().Contains(error),
                    response.DebugString());
            };

            expectInvalid(invoke(1, [](NKikimrBlobStorage::TPDiskConfig& config) {
                config.SetExpectedSlotCount(4);
                config.SetExpectedSlotSize(100ull << 30);
            }), "ExpectedSlotSize is mutually exclusive with ExpectedSlotCount and SlotSizeInUnits");

            expectInvalid(invoke(2, [](NKikimrBlobStorage::TPDiskConfig& config) {
                config.SetSlotSizeInUnits(4);
                config.SetExpectedSlotSize(100ull << 30);
            }), "ExpectedSlotSize is mutually exclusive with ExpectedSlotCount and SlotSizeInUnits");

            expectInvalid(invoke(3, [](NKikimrBlobStorage::TPDiskConfig& config) {
                config.SetExpectedSlotSize(100ull << 30);
            }), "ExpectedSlotSize requires MaxSlots");

            expectInvalid(invoke(6, [](NKikimrBlobStorage::TPDiskConfig& config) {
                config.SetMaxSlots(16);
            }), "MaxSlots requires ExpectedSlotSize");

            NKikimrBlobStorage::TConfigResponse response = invoke(4, [](NKikimrBlobStorage::TPDiskConfig& config) {
                config.SetExpectedSlotSize(100ull << 30);
                config.SetMaxSlots(16);
            });
            Cerr << (TStringBuilder() << response.DebugString() << Endl);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT(response.GetStatus(0).GetSuccess());

            response = invoke(5, [](NKikimrBlobStorage::TPDiskConfig& config) {
                config.SetExpectedSlotCount(4);
                config.SetSlotSizeInUnits(2);
            });
            Cerr << (TStringBuilder() << response.DebugString() << Endl);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);
            UNIT_ASSERT(response.GetStatus(0).GetSuccess());
        });
    }

    Y_UNIT_TEST(ExpectedSlotSizeWithoutExpectedSlotCountMetricsKeepsZeroExpectedSlotCount) {
        NKikimrBlobStorage::TPDiskConfig config;
        config.SetExpectedSlotSize(1ull << 30);
        config.SetMaxSlots(16);

        TString serializedConfig;
        UNIT_ASSERT(config.SerializeToString(&serializedConfig));

        using TPDiskInfo = TBlobStorageController::TPDiskInfo;
        using TPDiskTable = TPDiskInfo::Table;

        TPDiskInfo pdisk(
            TBlobStorageController::THostId(TString("host"), 1),
            TString("/dev/disk"),
            0,
            1,
            TMaybe<TPDiskTable::SharedWithOs::Type>(),
            TMaybe<TPDiskTable::ReadCentric::Type>(),
            std::nullopt,
            1,
            serializedConfig,
            0,
            16,
            NKikimrBlobStorage::EDriveStatus::ACTIVE,
            TInstant::Zero(),
            NKikimrBlobStorage::EDecommitStatus::DECOMMIT_NONE,
            TPDiskMood::Normal,
            TString(),
            TString(),
            TString(),
            0,
            true,
            NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST);

        ui32 expectedSlotCount = Max<ui32>();
        ui32 slotSizeInUnits = Max<ui32>();
        UNIT_ASSERT(!pdisk.Metrics.HasTotalSize());
        pdisk.ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);
        UNIT_ASSERT_VALUES_EQUAL(expectedSlotCount, 0);
        UNIT_ASSERT_VALUES_EQUAL(slotSizeInUnits, 0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetEffectiveExpectedSlotCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetEffectiveExpectedSlotSize(), 1ull << 30);

        pdisk.Metrics.SetTotalSize(2400ull << 30);
        pdisk.ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);
        UNIT_ASSERT_VALUES_EQUAL(expectedSlotCount, 0);
        UNIT_ASSERT_VALUES_EQUAL(slotSizeInUnits, 0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetEffectiveExpectedSlotCount(), 0);

        pdisk.Metrics.SetExpectedSlotCount(64);
        pdisk.ExtractInferredPDiskSettings(expectedSlotCount, slotSizeInUnits);
        UNIT_ASSERT_VALUES_EQUAL(expectedSlotCount, 64);
        UNIT_ASSERT_VALUES_EQUAL(slotSizeInUnits, 0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetEffectiveExpectedSlotCount(), 64);
    }

    Y_UNIT_TEST(StorageStatsEmptyController) {
        TEnvironmentSetup env(1, 1);
        bool activeZone;
        env.Prepare("", [](TTestActorRuntime&) {}, activeZone);
        env.DisableLogging();
        env.Runtime->SimulateSleep(TDuration::Seconds(10));

        using TEvSysView = NSysView::TEvSysView;
        const auto edge = env.Runtime->AllocateEdgeActor();
        env.Runtime->SendToPipe(env.TabletId, edge, new TEvSysView::TEvGetStorageStatsRequest,
            env.NodeId, GetPipeConfigWithRetries());
        const auto response = env.Runtime->GrabEdgeEventRethrow<TEvSysView::TEvGetStorageStatsResponse>(edge);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.EntriesSize(), 4);
        for (const auto& entry : response->Get()->Record.GetEntries()) {
            UNIT_ASSERT_VALUES_EQUAL(entry.GetCurrentGroupsCreated(), 0);
            UNIT_ASSERT_VALUES_EQUAL(entry.GetAvailableGroupsToCreate(), 0);
        }
    }

    Y_UNIT_TEST(StorageStatsTolerateUnknownDeviceTypes) {
        using TPool = TBlobStorageController::TStoragePoolInfo;
        TEnvironmentSetup env(1, 1);
        env.SetupRuntime(1, 1);
        auto& runtime = *env.Runtime;
        TControllerSystemViewsState state;
        // Two pools whose only filters name device types this binary does not know. Both would print as "Type:"
        // while serializing differently, so they must be kept out of the statistics as inactive branches.
        for (const ui64 type : {100u, 101u}) {
            NKikimrBlobStorage::TPDiskFilter future;
            future.AddProperty()->SetType(static_cast<NKikimrBlobStorage::EPDiskType>(type));
            const TString bytes = future.SerializeAsString();
            TPool pool{};
            pool.ErasureSpecies = TBlobStorageGroupType::ErasureNone;
            pool.PDiskFilters.insert(TPool::TPDiskFilter::Parse(1, type, future, &bytes));
            UNIT_ASSERT(pool.PDiskFilters.begin()->IsUnsupported);
            CopyInfo(&state.StoragePools[{1, type}], pool, {}, nullptr);
        }
        NKikimrBlobStorage::TStorageConfig config;
        const auto hosts = std::make_shared<THostRecordMapImpl>(config);
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Register(CreateStorageStatsCoroCalculator(state, hosts, 0, 500000).release(),
            0, 0, TMailboxType::Simple, 0, edge);
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvCalculateStorageStatsResponse>(edge));
    }

    Y_UNIT_TEST(StorageStatsCombineEquivalentFilters) {
        using TPool = TBlobStorageController::TStoragePoolInfo;
        TEnvironmentSetup env(1, 1);
        env.SetupRuntime(1, 1);
        auto& runtime = *env.Runtime;
        const ui32 nodeId = runtime.GetNodeId(0);
        TControllerSystemViewsState state;
        auto& disk = state.PDisks[{nodeId, 1}];
        disk.SetBoxId(1);
        disk.SetCategory(TPDiskCategory(NPDisk::DEVICE_TYPE_SSD, 0).GetRaw());
        disk.SetExpectedSlotCount(10);
        disk.SetNumActiveSlots(4);

        NKikimrBlobStorage::TPDiskFilter known, opaque;
        known.AddProperty()->SetType(NKikimrBlobStorage::SSD);
        known.AddProperty()->SetKind(0);
        auto* property = opaque.AddProperty();
        property->GetReflection()->MutableUnknownFields(property)->AddVarint(100, 7);
        for (ui64 id = 1; id <= 3; ++id) {
            TPool pool{};
            pool.ErasureSpecies = TBlobStorageGroupType::ErasureNone;
            if (id != 3) {
                pool.PDiskFilters.insert(TPool::TPDiskFilter::Parse(1, id, known));
            }
            if (id != 1) {
                pool.PDiskFilters.insert(TPool::TPDiskFilter::Parse(1, id, opaque));
            }
            if (id == 2) {
                auto reversed = known;
                reversed.MutableProperty()->SwapElements(0, 1);
                const TString bytes = reversed.SerializeAsString();
                pool.PDiskFilters.insert(TPool::TPDiskFilter::Parse(1, id, reversed, &bytes));
                UNIT_ASSERT_VALUES_EQUAL(pool.GetMatchingFilters().size(), 1);
            }
            CopyInfo(&state.StoragePools[{1, id}], pool, {}, nullptr);
            // A dedicated pool must keep its ownership constraint after unsupported branches and duplicates are removed.
            pool.BackupPileName = "backup";
            NKikimrSysView::TStoragePoolInfo dedicated;
            CopyInfo(&dedicated, pool, {}, nullptr);
            TPool::TPDiskFilters matching;
            TStringInput data(dedicated.GetPDiskFilterData());
            Load(&data, matching);
            UNIT_ASSERT_VALUES_EQUAL(matching.size(), id == 3 ? 0 : 1);
            if (id != 3) {
                NActorsInterconnect::TNodeLocation location;
                location.SetBridgePileName("backup");
                UNIT_ASSERT(matching.begin()->MatchPDisk(disk.GetCategory(), {}, {}, TNodeLocation(location)));
                UNIT_ASSERT(!matching.begin()->MatchPDisk(disk.GetCategory(), {}, {}, {}));
            }
            for (ui32 i = 0; i != (id == 3 ? 1u : 2u); ++i) {
                auto& group = state.Groups[TGroupId::FromValue(0x80000000 + 2 * id + i)];
                group.SetBoxId(1);
                group.SetStoragePoolId(id);
            }
        }
        NKikimrBlobStorage::TStorageConfig config;
        auto* node = config.AddAllNodes();
        node->SetNodeId(nodeId);
        node->SetHost("host");
        node->SetPort(19001);
        node->MutableLocation()->SetDataCenter("dc");
        const auto hosts = std::make_shared<THostRecordMapImpl>(config);
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Register(CreateStorageStatsCoroCalculator(state, hosts, 0, 500000).release(),
            0, 0, TMailboxType::Simple, 0, edge);
        auto response = runtime.GrabEdgeEventRethrow<TEvCalculateStorageStatsResponse>(edge);
        ui32 entries = 0;
        for (const auto& entry : response->Get()->StorageStats) {
            if (entry.GetErasureSpecies() == "none") {
                ++entries;
                const bool supported = entry.GetPDiskFilter() == "Type:SSD,Kind:0";
                UNIT_ASSERT(supported || entry.GetPDiskFilter().empty());
                UNIT_ASSERT_VALUES_EQUAL(entry.GetCurrentGroupsCreated(), supported ? 4 : 1);
                // Six free slots, five reserved against the combined ten existing/potential groups.
                UNIT_ASSERT_VALUES_EQUAL(entry.GetAvailableGroupsToCreate(), supported ? 1 : 0);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(entries, 2);
    }

    Y_UNIT_TEST(StorageStatsReserveFixedQuotaCapacity) {
        TEnvironmentSetup env(1, 1);
        env.SetupRuntime(1, 1);
        auto& runtime = *env.Runtime;
        const ui32 nodeId = runtime.GetNodeId(0);
        const TPDiskId pdiskId(nodeId, 1);
        const auto groupId = TGroupId::FromValue(0x80000001);
        TControllerSystemViewsState state;
        auto& disk = state.PDisks[pdiskId];
        disk.SetBoxId(1);
        disk.SetCategory(TPDiskCategory(NPDisk::DEVICE_TYPE_ROT, 0).GetRaw());
        disk.SetExpectedSlotCount(8);
        disk.SetSlotSizeInUnits(2);
        disk.SetExpectedSlotSize(100);
        disk.SetEnforcedDynamicSlotSize(100);
        disk.SetTotalSize(650);
        disk.SetUserChunkPoolSize(600);
        disk.SetNumActiveSlots(3); // One static reservation, one active slot, one donor.
        disk.SetStaticSlotUsage(1);
        const auto staticGroupId = TGroupId::FromValue(1);
        state.Groups[staticGroupId].SetGroupSizeInUnits(1);
        state.VSlots[TVSlotId(pdiskId, 0)].SetGroupId(staticGroupId.GetRawId());
        auto& group = state.Groups[groupId];
        group.SetGroupSizeInUnits(2);
        group.SetBoxId(1);
        group.SetStoragePoolId(1);
        for (ui32 slotId : {1, 2, 3}) {
            auto& slot = state.VSlots[TVSlotId(pdiskId, slotId)];
            slot.SetGroupId(groupId.GetRawId());
            slot.SetGroupGeneration(slotId == 1 ? 2 : 1);
            slot.SetIsBeingDeleted(slotId == 3);
        }
        TSet<TBlobStorageController::TStoragePoolInfo::TPDiskFilter> filters{
            {.Type = NKikimrBlobStorage::ROT}};
        TStringStream filterData;
        Save(&filterData, filters);
        auto& pool = state.StoragePools[{1, 1}];
        pool.SetPDiskFilter(TBlobStorageController::TStoragePoolInfo::TPDiskFilter::ToString(filters));
        pool.SetPDiskFilterData(filterData.Str());
        pool.SetErasureSpeciesV2("none");

        NKikimrBlobStorage::TStorageConfig config;
        auto* node = config.AddAllNodes();
        node->SetNodeId(nodeId);
        node->SetHost("host");
        node->SetPort(19001);
        node->MutableLocation()->SetDataCenter("dc");
        node->MutableLocation()->SetRack("rack");
        const THostRecordMap hosts = std::make_shared<THostRecordMapImpl>(config);
        auto check = [&](ui32 expectedGroups, ui64 expectedSize) {
            const auto edge = runtime.AllocateEdgeActor();
            runtime.Register(CreateStorageStatsCoroCalculator(state, hosts, 0, 0).release(),
                0, 0, TMailboxType::Simple, 0, edge);
            auto response = runtime.GrabEdgeEventRethrow<TEvCalculateStorageStatsResponse>(edge);
            bool found = false;
            for (const auto& entry : response->Get()->StorageStats) {
                if (entry.GetErasureSpecies() == "none") {
                    found = true;
                    UNIT_ASSERT_VALUES_EQUAL(entry.GetAvailableGroupsToCreate(), expectedGroups);
                    UNIT_ASSERT_VALUES_EQUAL(entry.GetImmediateGroupsToCreate(), expectedGroups);
                    UNIT_ASSERT_VALUES_EQUAL(entry.GetAvailableSizeToCreate(), expectedSize);
                    UNIT_ASSERT_VALUES_EQUAL(entry.GetImmediateSizeToCreate(), expectedSize);
                }
            }
            UNIT_ASSERT(found);
        };
        // Five units are reserved out of 600 / 100; one more group fits.
        check(1, 100);
        // A retained PDisk without a host location cannot contribute allocatable capacity.
        state.PDisks.emplace(TPDiskId(nodeId + 1, 1), disk);
        check(1, 100);
        // Changing the slot counter must not change the reserved capacity.
        disk.SetNumActiveSlots(4);
        check(1, 100);
        disk.SetNumActiveSlots(3);
        // Both one-unit and two-unit VDisks occupy one slot here.
        group.SetGroupSizeInUnits(1);
        check(3, 300);
        group.SetGroupSizeInUnits(2);
        disk.SetUserChunkPoolSize(0);
        check(0, 0);
        disk.ClearUserChunkPoolSize();
        check(5, 500); // Without the pool metric, only slot count limits capacity.
        disk.SetTotalSize(1200);
        check(5, 500);
        disk.SetTotalSize(650);
        disk.SetUserChunkPoolSize(600);
        disk.SetEnforcedDynamicSlotSize(80); // The reported quota includes chunk rounding.
        check(2, 160); // Seven units fit in the pool; five are reserved.
        disk.SetExpectedSlotSize(200);
        check(2, 160); // The configured size does not replace the reported quota.
        disk.ClearEnforcedDynamicSlotSize();
        check(5, 1000); // Capacity is unknown until the per-unit quota is reported.
        disk.SetEnforcedDynamicSlotSize(0);
        check(5, 0);
        disk.SetEnforcedDynamicSlotSize(80);
        disk.SetExpectedSlotSize(0); // Fair-share quotas are limited only by slot count.
        check(5, 400);

        // Capacity must use the same location constraints as placement.
        auto setLocation = [&](const TString& dc) {
            NActorsInterconnect::TNodeLocation location;
            location.SetDataCenter(dc);
            auto filter = *filters.begin();
            filter.SetLocation(TNodeLocation(location).GetSerializedLocation());
            filters = {filter};
            TStringStream data;
            Save(&data, filters);
            pool.SetPDiskFilter(TBlobStorageController::TStoragePoolInfo::TPDiskFilter::ToString(filters));
            pool.SetPDiskFilterData(data.Str());
        };
        setLocation("other-dc");
        check(0, 0);
        setLocation("dc");
        check(5, 400);
    }

    Y_UNIT_TEST(ExpectedSlotSizeResourcesCappedPerGroup) {
        using TPDiskInfo = TBlobStorageController::TPDiskInfo;
        TPDiskInfo pdisk(
            TBlobStorageController::THostId(TString("host"), 1),
            TString("/dev/disk"), 0, 1, {}, {}, std::nullopt, 1, TString(), 0, 16,
            NKikimrBlobStorage::EDriveStatus::ACTIVE, TInstant::Zero(),
            NKikimrBlobStorage::EDecommitStatus::DECOMMIT_NONE, TPDiskMood::Normal,
            TString(), TString(), TString(), 0, true, NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST);
        pdisk.Metrics.SetExpectedSlotSize(100);
        pdisk.Metrics.SetEnforcedDynamicSlotSize(100);
        pdisk.Metrics.SetExpectedSlotCount(10);
        pdisk.Metrics.SetTotalSize(1200);
        pdisk.Metrics.SetUserChunkPoolSize(1000);

        TBlobStorageController::TGroupInfo group(TGroupId::FromValue(0x8200000f), 1, 0,
            TBlobStorageGroupType::ErasureNone, 0, NKikimrBlobStorage::TVDiskKind::Default,
            0, 0, TString(), TString(), 0, 0, false, true, 1, TBridgePileId(), TBoxStoragePoolId(1, 1),
            1, 1, 1, false);
        TBlobStorageController::TVSlotReadyTimestampQ readyTimestampQ;
        TBlobStorageController::TVSlotInfo slot(TVSlotId(1, 1, 1), &pdisk, group.ID, 0, 1,
            NKikimrBlobStorage::TVDiskKind::Default, 0, 0, 0, TMood::Normal, &group, &readyTimestampQ,
            TInstant::Zero(), TDuration::Zero(), 0, 0);

        auto checkResources = [&](ui32 groupSizeInUnits, ui64 expectedSize) {
            group.GroupSizeInUnits = groupSizeInUnits;
            for (bool assured : {false, true}) {
                NKikimrBlobStorage::TGroupMetrics::TGroupParameters::TResources resources;
                group.FillInResources(&resources, assured);
                UNIT_ASSERT(resources.HasSpace());
                UNIT_ASSERT_VALUES_EQUAL(resources.GetSpace(), expectedSize);
            }
        };
        checkResources(3, 300);
        checkResources(1, 100);
        checkResources(100, 1000);
        checkResources(2, 200);
        // A single-unit VDisk on a double-unit PDisk still gets one capacity unit,
        // including before PDisk starts reporting the rounded quota.
        pdisk.Metrics.SetSlotSizeInUnits(2);
        pdisk.Metrics.ClearEnforcedDynamicSlotSize();
        checkResources(1, 100);
        checkResources(2, 200);
        pdisk.Metrics.SetEnforcedDynamicSlotSize(ui64{1} << 40);
        checkResources(ui32{1} << 24, 1000); // The uncapped quota is 2^64 bytes.
        pdisk.Metrics.SetEnforcedDynamicSlotSize(100);
        pdisk.Metrics.SetUserChunkPoolSize(0);
        checkResources(100, 0);
        pdisk.Metrics.ClearUserChunkPoolSize();
        checkResources(100, 10000);
        pdisk.Metrics.SetExpectedSlotSize(0);
        checkResources(100, 10000);

        // Reported slot units only affect occupied weights while fixed quotas are active.
        pdisk.Metrics.SetSlotSizeInUnits(2);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetOwnerWeight(2), 2);
        pdisk.Metrics.SetExpectedSlotSize(100);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetOwnerWeight(2), 1);
        pdisk.Metrics.SetSlotSizeInUnits(1);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetOwnerWeight(2), 2);
        pdisk.Metrics.SetExpectedSlotSize(0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetOwnerWeight(2), 2);
    }

    void CheckGroupResourcesOnOverflow(TErasureType::EErasureSpecies erasure, ui32 numVDisks, ui64 slotSize, ui64 allocatedSize,
            ui64 expectedSpace, ui64 expectedAvailableSize, ui64 expectedAllocatedSize) {
        UNIT_ASSERT(allocatedSize <= slotSize);
        using TPDiskInfo = TBlobStorageController::TPDiskInfo;
        TPDiskInfo pdisk(
            TBlobStorageController::THostId(TString("host"), 1),
            TString("/dev/disk"), 0, 1, {}, {}, std::nullopt, 1, TString(), 0, 16,
            NKikimrBlobStorage::EDriveStatus::ACTIVE, TInstant::Zero(),
            NKikimrBlobStorage::EDecommitStatus::DECOMMIT_NONE, TPDiskMood::Normal,
            TString(), TString(), TString(), 0, true, NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST);
        pdisk.Metrics.SetEnforcedDynamicSlotSize(slotSize);

        const ui32 numFailRealms = erasure == TBlobStorageGroupType::ErasureMirror3dc ? 3 : 1;
        const ui32 numFailDomains = numVDisks / numFailRealms;
        TBlobStorageController::TGroupInfo group(TGroupId::FromValue(0x8200000f), 1, 0,
            erasure, 0, NKikimrBlobStorage::TVDiskKind::Default,
            0, 0, TString(), TString(), 0, 0, false, true, 1, TBridgePileId(), TBoxStoragePoolId(1, 1),
            numFailRealms, numFailDomains, 1, false);
        UNIT_ASSERT_VALUES_EQUAL(group.VDisksInGroup.size(), numVDisks);
        TBlobStorageController::TVSlotReadyTimestampQ readyTimestampQ;
        TVector<THolder<TBlobStorageController::TVSlotInfo>> slots;
        std::vector<TGroupDiskInfo> disks;
        for (ui32 i = 0; i < group.VDisksInGroup.size(); ++i) {
            slots.push_back(MakeHolder<TBlobStorageController::TVSlotInfo>(TVSlotId(1, 1, i), &pdisk,
                group.ID, 0, 1, NKikimrBlobStorage::TVDiskKind::Default,
                i / numFailDomains, i % numFailDomains, 0, TMood::Normal,
                &group, &readyTimestampQ, TInstant::Zero(), TDuration::Zero(), 0, 0));
            slots.back()->Metrics.SetAvailableSize(slotSize - allocatedSize);
            slots.back()->Metrics.SetAllocatedSize(allocatedSize);
            disks.push_back({&pdisk.Metrics, &slots.back()->Metrics, 1, 0});
        }

        NKikimrBlobStorage::TGroupMetrics::TGroupParameters params;
        // Only resource values matter here; PDisk metrics are intentionally partial.
        group.FillInOwnGroupParameters(&params);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAssuredResources().GetSpace(), expectedSpace);
        UNIT_ASSERT_VALUES_EQUAL(params.GetCurrentResources().GetSpace(), expectedSpace);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAvailableSize(), expectedAvailableSize);
        UNIT_ASSERT_VALUES_EQUAL(params.GetAllocatedSize(), expectedAllocatedSize);

        NKikimrSysView::TGroupInfo info;
        CalculateGroupUsageStats(&info, disks, TBlobStorageGroupType(erasure), 1);
        UNIT_ASSERT_VALUES_EQUAL(info.GetAllocatedSize(), expectedAllocatedSize);
        UNIT_ASSERT_VALUES_EQUAL(info.GetAvailableSize(), expectedAvailableSize);
    }

    Y_UNIT_TEST(GroupResourcesSaturateOnOverflow) {
        auto check_mirror_3_dc = [](ui32 numVDisks, ui64 slotSize, ui64 allocatedSize, ui64 expectedSpace, ui64 expectedAvailableSize, ui64 expectedAllocatedSize) {
            CheckGroupResourcesOnOverflow(TBlobStorageGroupType::ErasureMirror3dc, numVDisks, slotSize, allocatedSize, expectedSpace, expectedAvailableSize, expectedAllocatedSize);
        };
        check_mirror_3_dc(12, ui64{1} << 62, ui64{1} << 62, Max<ui64>(), 0, Max<ui64>());
        check_mirror_3_dc(9, ui64{1} << 62, ui64{1} << 61, ui64{3} << 62, ui64{3} << 61, ui64{3} << 61);
        check_mirror_3_dc(9, ui64{1} << 63, ui64{1} << 63, Max<ui64>(), 0, Max<ui64>());
        // Total capacity overflows while allocated capacity still fits.
        check_mirror_3_dc(9, ui64{1} << 63, ui64{1} << 62, Max<ui64>(), ui64{3} << 62, ui64{3} << 62);
        // Both capacities overflow, but their difference still fits.
        check_mirror_3_dc(9, ui64{1} << 63, ui64{3} << 61, Max<ui64>(), ui64{3} << 61, Max<ui64>());
        // Available capacity itself also overflows.
        check_mirror_3_dc(12, ui64{1} << 63, ui64{1} << 62, Max<ui64>(), Max<ui64>(), Max<ui64>());

        auto check_block_4_2 = [](ui32 numVDisks, ui64 slotSize, ui64 allocatedSize, ui64 expectedSpace, ui64 expectedAvailableSize, ui64 expectedAllocatedSize) {
            CheckGroupResourcesOnOverflow(TBlobStorageGroupType::Erasure4Plus2Block, numVDisks, slotSize, allocatedSize, expectedSpace, expectedAvailableSize, expectedAllocatedSize);
        };
        check_block_4_2(10, ui64{1} << 62, 0, Max<ui64>(), Max<ui64>(), 0);
        check_block_4_2(8, ui64{1} << 61, ui64{1} << 60, 2 * (Max<ui64>() / 3), Max<ui64>() / 3, Max<ui64>() / 3);
        check_block_4_2(8, ui64{3} << 60, 0, Max<ui64>(), Max<ui64>(), 0);
    }

    Y_UNIT_TEST(GroupUsageRoundsBeforeSubtracting) {
        NKikimrBlobStorage::TPDiskMetrics pdiskMetrics;
        pdiskMetrics.SetEnforcedDynamicSlotSize(3);
        NKikimrBlobStorage::TVDiskMetrics vdiskMetrics;
        const std::vector<TGroupDiskInfo> disks(8, {&pdiskMetrics, &vdiskMetrics, 1, 0});

        auto check = [&](ui64 allocatedSize, ui64 expectedAllocatedSize, ui64 expectedAvailableSize) {
            vdiskMetrics.SetAllocatedSize(allocatedSize);
            NKikimrSysView::TGroupInfo info;
            CalculateGroupUsageStats(&info, disks, TBlobStorageGroupType(TBlobStorageGroupType::Erasure4Plus2Block), 1);
            UNIT_ASSERT_VALUES_EQUAL(info.GetAllocatedSize(), expectedAllocatedSize);
            UNIT_ASSERT_VALUES_EQUAL(info.GetAvailableSize(), expectedAvailableSize);
        };
        check(1, 5, 11); // floor(3 * 16/3) - floor(1 * 16/3), not floor(2 * 16/3).
        check(3, 16, 0);
        check(4, 21, 0);
    }

    Y_UNIT_TEST(GroupUsagePrefersRoundedDynamicSlotSize) {
        NKikimrBlobStorage::TPDiskMetrics pdiskMetrics;
        pdiskMetrics.SetEnforcedDynamicSlotSize(96);
        pdiskMetrics.SetSlotSizeInUnits(2);
        pdiskMetrics.SetTotalSize(180);

        NKikimrBlobStorage::TVDiskMetrics vdiskMetrics;
        vdiskMetrics.SetAllocatedSize(25);

        NKikimrSysView::TGroupInfo info;
        CalculateGroupUsageStats(
            &info,
            {{&pdiskMetrics, &vdiskMetrics, 10, 100}},
            TBlobStorageGroupType(TBlobStorageGroupType::ErasureNone),
            2);

        UNIT_ASSERT_VALUES_EQUAL(info.GetAllocatedSize(), 25);
        UNIT_ASSERT_VALUES_EQUAL(info.GetAvailableSize(), 167); // No pool metric means no physical quota cap.

        auto check = [&](ui64 expectedAvailable, ui32 groupSizeInUnits = 2, ui64 expectedSlotSize = 100) {
            CalculateGroupUsageStats(&info, {{&pdiskMetrics, &vdiskMetrics, 10, expectedSlotSize}},
                TBlobStorageGroupType(TBlobStorageGroupType::ErasureNone), groupSizeInUnits);
            UNIT_ASSERT_VALUES_EQUAL(info.GetAllocatedSize(), 25);
            UNIT_ASSERT_VALUES_EQUAL(info.GetAvailableSize(), expectedAvailable);
        };
        check(71, 2, 0);
        pdiskMetrics.SetTotalSize(1000);
        check(167);
        pdiskMetrics.ClearEnforcedDynamicSlotSize();
        check(175);
        pdiskMetrics.SetEnforcedDynamicSlotSize(100);
        check(175);
        pdiskMetrics.SetEnforcedDynamicSlotSize(96);
        pdiskMetrics.SetUserChunkPoolSize(150);
        check(125);
        pdiskMetrics.SetEnforcedDynamicSlotSize(ui64{1} << 40);
        check(125, ui32{1} << 24);
        pdiskMetrics.ClearUserChunkPoolSize();
        check(Max<ui64>() - 25, Max<ui32>());
        pdiskMetrics.SetEnforcedDynamicSlotSize(96);
        pdiskMetrics.SetUserChunkPoolSize(0);
        check(0);

        // An empty pool must remain the minimum even when another disk has capacity.
        NKikimrBlobStorage::TPDiskMetrics otherPDisk = pdiskMetrics;
        otherPDisk.SetUserChunkPoolSize(1000);
        CalculateGroupUsageStats(&info,
            {{&pdiskMetrics, &vdiskMetrics, 10, 100}, {&otherPDisk, &vdiskMetrics, 10, 100}},
            TBlobStorageGroupType(TBlobStorageGroupType::ErasureNone), 2);
        UNIT_ASSERT_VALUES_EQUAL(info.GetAvailableSize(), 0);
    }

    Y_UNIT_TEST(ZeroExpectedSlotSizeDoesNotDisableDefaultExpectedSlotCount) {
        NKikimrBlobStorage::TPDiskConfig config;
        config.SetExpectedSlotSize(0);

        TString serializedConfig;
        UNIT_ASSERT(config.SerializeToString(&serializedConfig));

        using TPDiskInfo = TBlobStorageController::TPDiskInfo;
        using TPDiskTable = TPDiskInfo::Table;

        TPDiskInfo pdisk(
            TBlobStorageController::THostId(TString("host"), 1),
            TString("/dev/disk"),
            0,
            1,
            TMaybe<TPDiskTable::SharedWithOs::Type>(),
            TMaybe<TPDiskTable::ReadCentric::Type>(),
            std::nullopt,
            1,
            serializedConfig,
            0,
            16,
            NKikimrBlobStorage::EDriveStatus::ACTIVE,
            TInstant::Zero(),
            NKikimrBlobStorage::EDecommitStatus::DECOMMIT_NONE,
            TPDiskMood::Normal,
            TString(),
            TString(),
            TString(),
            0,
            true,
            NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST);

        UNIT_ASSERT(!pdisk.HasExpectedSlotSize);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetEffectiveExpectedSlotSize(), 0);
        UNIT_ASSERT_VALUES_EQUAL(pdisk.GetEffectiveExpectedSlotCount(), 16);
    }

    void CheckNumActiveDynamicSlotsAfterPDiskMetrics(ui32 slotSizeInUnits) {
        // NumActiveDynamicSlots is maintained incrementally with the owner weight computed at the
        // moment a vslot is added or removed. The weight depends on SlotSizeInUnits, which may
        // change when the PDisk starts reporting its inferred settings in metrics.
        // The counter must be kept consistent with the new weights when that happens.
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            constexpr ui64 expectedSlotSize = 100ull << 30;
            constexpr ui32 expectedSlotCount = 4;

            // A box with a single ROT drive without any explicit PDiskConfig.
            NKikimrBlobStorage::TConfigRequest request;
            env.DefineBox(1, "box", {
                {"/dev/disk1", NKikimrBlobStorage::ROT, false, false, 0},
            }, env.GetNodes(), request);

            // Pool A: one group with GroupSizeInUnits=2. Its single vslot is accounted
            // in NumActiveDynamicSlots with weight ceil(2/1) = 2 since no metrics arrived yet.
            env.DefineStoragePool(1, 1, "pool-a", 1, NKikimrBlobStorage::ROT, {}, request, "none");
            request.MutableCommand(request.CommandSize() - 1)->MutableDefineStoragePool()
                ->SetDefaultGroupSizeInUnits(2);

            const size_t baseConfigIndex = request.CommandSize();
            request.AddCommand()->MutableQueryBaseConfig();

            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            UNIT_ASSERT_C(response.GetSuccess(), response.GetErrorDescription());

            const auto& baseConfig = response.GetStatus(baseConfigIndex).GetBaseConfig();
            UNIT_ASSERT_VALUES_EQUAL(baseConfig.PDiskSize(), 1);
            const ui32 pdiskNodeId = baseConfig.GetPDisk(0).GetNodeId();
            const ui32 pdiskId = baseConfig.GetPDisk(0).GetPDiskId();
            const ui32 configuredExpectedSlotCount = baseConfig.GetPDisk(0).GetExpectedSlotCount();
            UNIT_ASSERT(configuredExpectedSlotCount != expectedSlotCount);
            UNIT_ASSERT_VALUES_EQUAL(pdiskNodeId, env.Runtime->GetNodeId(0));

            // The PDisk starts reporting ExpectedSlotSize and the materialized ExpectedSlotCount in
            // metrics, as it does when NodeWarden infers the slot count from a slot size.
            // The owner weight changes only if SlotSizeInUnits changes. BSC accepts disk status updates
            // only over the pipe that carried TEvControllerRegisterNode of the same node,
            // so register the node and send the metrics through one pipe.
            {
                const TActorId sender = env.Runtime->AllocateEdgeActor(0);
                const TActorId pipeClient = env.Runtime->ConnectToPipe(env.TabletId, sender, 0,
                    GetPipeConfigWithRetries());
                env.Runtime->SendToPipe(pipeClient, sender, new TEvBlobStorage::TEvControllerRegisterNode(
                    pdiskNodeId, TVector<ui32>{}, TVector<ui32>{}, TVector<NPDisk::TDriveData>{}));
                env.Runtime->GrabEdgeEventRethrow<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>(sender);

                auto ev = MakeHolder<TEvBlobStorage::TEvControllerUpdateDiskStatus>();
                auto* m = ev->Record.AddPDisksMetrics();
                m->SetPDiskId(pdiskId);
                m->SetExpectedSlotCount(expectedSlotCount);
                m->SetSlotSizeInUnits(slotSizeInUnits);
                m->SetExpectedSlotSize(expectedSlotSize);
                m->SetEnforcedDynamicSlotSize(expectedSlotSize);
                m->SetTotalSize(expectedSlotCount * slotSizeInUnits * expectedSlotSize);
                m->SetUserChunkPoolSize(expectedSlotCount * slotSizeInUnits * expectedSlotSize);
                env.Runtime->SendToPipe(pipeClient, sender, ev.Release());
            }

            // Make sure the metrics have been applied before proceeding.
            {
                NKikimrBlobStorage::TConfigRequest sync;
                sync.AddCommand()->MutableQueryBaseConfig();
                NKikimrBlobStorage::TConfigResponse syncResponse = env.Invoke(sync);
                UNIT_ASSERT_C(syncResponse.GetSuccess(), syncResponse.GetErrorDescription());
                const auto& syncBaseConfig = syncResponse.GetStatus(0).GetBaseConfig();
                UNIT_ASSERT_VALUES_EQUAL(syncBaseConfig.PDiskSize(), 1);
                const auto& syncPDisk = syncBaseConfig.GetPDisk(0);
                UNIT_ASSERT_VALUES_EQUAL(syncPDisk.GetPDiskMetrics().GetExpectedSlotSize(), expectedSlotSize);
                UNIT_ASSERT_VALUES_EQUAL(syncPDisk.GetPDiskMetrics().GetExpectedSlotCount(), expectedSlotCount);
                UNIT_ASSERT_VALUES_EQUAL(syncPDisk.GetExpectedSlotCount(), configuredExpectedSlotCount);
                UNIT_ASSERT_VALUES_EQUAL(syncPDisk.GetExpectedSlotSize(), expectedSlotSize);
            }

            // The existing group occupies ceil(2 / SlotSizeInUnits) slots.
            {
                NKikimrBlobStorage::TConfigRequest more;
                env.DefineStoragePool(1, 2, "pool-b", expectedSlotCount - 2 / slotSizeInUnits, NKikimrBlobStorage::ROT, {}, more, "none");
                NKikimrBlobStorage::TConfigResponse moreResponse = env.Invoke(more);
                UNIT_ASSERT_C(moreResponse.GetSuccess(), moreResponse.GetErrorDescription());
            }
            {
                NKikimrBlobStorage::TConfigRequest excess;
                env.DefineStoragePool(1, 3, "pool-c", 1, NKikimrBlobStorage::ROT, {}, excess, "none");
                UNIT_ASSERT(!env.Invoke(excess).GetSuccess());
            }
        });
    }

    Y_UNIT_TEST(NumActiveDynamicSlotsStaysConsistentWhenExpectedSlotSizeMetricsArrive) {
        CheckNumActiveDynamicSlotsAfterPDiskMetrics(2);
    }

    Y_UNIT_TEST(NumActiveDynamicSlotsStayWeightedWithExpectedSlotSize) {
        CheckNumActiveDynamicSlotsAfterPDiskMetrics(1);
    }

    Y_UNIT_TEST(UnsupportedCommandError) {
        TEnvironmentSetup env(1, 1);
        RunTestWithReboots(env.TabletIds, [&] { return env.PrepareInitialEventsFilter(); }, [&](const TString& dispatchName, std::function<void(TTestActorRuntime&)> setup, bool& outActiveZone) {
            TFinalizer finalizer(env);
            env.Prepare(dispatchName, setup, outActiveZone);

            NKikimrBlobStorage::TConfigRequest request;
            request.AddCommand();
            NKikimrBlobStorage::TConfigResponse response = env.Invoke(request);
            Cerr << (TStringBuilder() << response.DebugString() << Endl);
            UNIT_ASSERT(!response.GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response.GetErrorDescription(), "unsupported command 0");
            UNIT_ASSERT_VALUES_EQUAL(response.StatusSize(), 1);

            UNIT_ASSERT(!response.GetStatus(0).GetSuccess());
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus(0).GetErrorDescription(), "unsupported command 0");
        });
    }
}
