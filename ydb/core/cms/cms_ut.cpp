#include "cms_impl.h"
#include "info_collector.h"
#include "json_proxy_ddisk.h"
#include "ut_helpers.h"
#include "walle.h"
#include "cms_ut_common.h"

#include <ydb/core/blobstorage/base/blobstorage_events.h>
#include <ydb/core/base/ticket_parser.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/protos/blobstorage_ddisk.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/monlib/service/mon_service_http_request.h>
#include <library/cpp/svnversion/svnversion.h>
#include <library/cpp/testing/unittest/registar.h>

#include <limits>
#include <optional>
#include <util/generic/algorithm.h>
#include <util/string/printf.h>
#include <ydb/core/base/services/blobstorage_service_id.h>

#include <util/stream/null.h>
#include <util/system/hostname.h>

namespace NKikimr::NCmsTest {

using namespace NCms;
using namespace NNodeWhiteboard;
using namespace NKikimrWhiteboard;
using namespace NKikimrCms;
using namespace NKikimrBlobStorage;

namespace {

class TFakeMonHttpRequest: public NMonitoring::IMonHttpRequest {
public:
    TFakeMonHttpRequest(HTTP_METHOD method, TString uri, THttpHeaders headers, TString body)
        : Method(method)
        , Uri(std::move(uri))
        , Headers(std::move(headers))
        , Body(std::move(body))
        , Params(TStringBuf(Uri).After('?'))
        , PostParams(Body)
    {
    }

    IOutputStream& Output() override {
        return Cnull;
    }

    HTTP_METHOD GetMethod() const override {
        return Method;
    }

    TStringBuf GetPath() const override {
        return TStringBuf(Uri).Before('?');
    }

    TStringBuf GetPathInfo() const override {
        return GetPath();
    }

    TStringBuf GetUri() const override {
        return Uri;
    }

    const TCgiParameters& GetParams() const override {
        return Params;
    }

    const TCgiParameters& GetPostParams() const override {
        return PostParams;
    }

    TStringBuf GetPostContent() const override {
        return Body;
    }

    const THttpHeaders& GetHeaders() const override {
        return Headers;
    }

    TStringBuf GetHeader(TStringBuf name) const override {
        if (const auto* header = Headers.FindHeader(name)) {
            return header->Value();
        }
        return {};
    }

    TStringBuf GetCookie(TStringBuf) const override {
        return {};
    }

    TString GetRemoteAddr() const override {
        return {};
    }

    TString GetServiceTitle() const override {
        return {};
    }

    NMonitoring::IMonPage* GetPage() const override {
        return nullptr;
    }

    NMonitoring::IMonHttpRequest* MakeChild(NMonitoring::IMonPage*, const TString&) const override {
        return nullptr;
    }

private:
    const HTTP_METHOD Method;
    const TString Uri;
    const THttpHeaders Headers;
    const TString Body;
    const TCgiParameters Params;
    const TCgiParameters PostParams;
};

void CheckLoadLogRecord(const NKikimrCms::TLogRecord &rec,
                        const TString &host,
                        ui32 nodeId,
                        const TString &version)
{

    UNIT_ASSERT_VALUES_EQUAL(static_cast<TLogRecordData::EType>(rec.GetRecordType()), TLogRecordData::CMS_LOADED);
    UNIT_ASSERT_VALUES_EQUAL(static_cast<TLogRecordData::EType>(rec.GetData().GetRecordType()), TLogRecordData::CMS_LOADED);
    auto &data = rec.GetData().GetCmsLoaded();
    UNIT_ASSERT_VALUES_EQUAL(data.GetHost(), host);
    UNIT_ASSERT_VALUES_EQUAL(data.GetNodeId(), nodeId);
    UNIT_ASSERT_VALUES_EQUAL(data.GetVersion(), version);
}

void SetRunningSysTablet(ui32 nodeId, bool running) {
    TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
    auto &info = TFakeNodeWhiteboardService::Info[nodeId];
    const ui64 tabletId = MakeBSControllerID();
    if (running) {
        auto &tablet = info.TabletStateInfo[tabletId];
        tablet.SetTabletId(tabletId);
        tablet.SetType(TTabletTypes::BSController);
        tablet.SetState(NKikimrWhiteboard::TTabletStateInfo::Active);
        tablet.SetLeader(true);
    } else {
        info.TabletStateInfo.erase(tabletId);
    }
}

TString SendCmsHttpRequest(TCmsTestEnv& env, HTTP_METHOD method, const TString& uri, const TString& body,
        auto createHandler) {
    TFakeMonHttpRequest httpRequest(method, uri, {}, body);
    const auto edge = env.AllocateEdgeActor();
    auto event = IEventHandle::Downcast<NMon::TEvHttpInfo>(IEventHandle::New(
        TActorId(), edge, NActors::NewEvent<NMon::TEvHttpInfo>(httpRequest)));
    env.Register(createHandler(event));
    TAutoPtr<IEventHandle> handle;
    const auto* response = env.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(handle);
    UNIT_ASSERT(response);
    return response->Answer;
}

TString SendWalleHttpRequest(TCmsTestEnv& env, HTTP_METHOD method, const TString& uri, const TString& body = {}) {
    return SendCmsHttpRequest(env, method, uri, body, CreateWalleApiHandler);
}

TString SendDDiskHttpRequest(TCmsTestEnv& env, const TString& uri) {
    return SendCmsHttpRequest(env, HTTP_METHOD_GET, uri, {}, [](auto& event) { return new TJsonProxyDDisk(event); });
}

NJson::TJsonValue ParseHttpOkJson(const TString& response) {
    UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 200"), response);
    const auto bodyOffset = response.find("\r\n\r\n");
    UNIT_ASSERT_C(bodyOffset != TString::npos, response);
    NJson::TJsonValue json;
    UNIT_ASSERT(NJson::ReadJsonTree(TStringBuf(response).SubStr(bodyOffset + 4), &json, true));
    return json;
}

void CheckWalleHttpTask(const TString &response, const TString &status, ui32 nodeId) {
    const auto json = ParseHttpOkJson(response);
    UNIT_ASSERT_VALUES_EQUAL_C(json["status"].GetString(), status, response);
    UNIT_ASSERT_VALUES_EQUAL(json["hosts"].GetArray().size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(json["hosts"][0].GetString(), ToString(nodeId));
}

TString MakeWalleDrainDataJson(ui32 nodeId, const TString &drainData = "true",
    const TString &action = "redeploy", const TString &taskId = "eviction") {
    return Sprintf(R"({"id":"%s","type":"automated","issuer":"UT","action":"%s","hosts":["%u"],"drain_data":%s})",
        taskId.c_str(), action.c_str(), nodeId, drainData.c_str());
}

void SetVDisksMoved(TCmsTestEnv &env, const TTestEnvOpts &opts, ui32 nodeId, bool moved) {
    auto &node = TFakeNodeWhiteboardService::Info[nodeId];
    node.VDisksMoved = moved;
    if (moved) {
        node.VDiskStateInfo.clear();
    }
    env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);
}

void CheckWalleHostDrainRequest(TCmsTestEnv &env, ui32 nodeId,
    const TString &expectedStatus, bool blockedByGroup = false) {
    const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
        MakeWalleDrainDataJson(nodeId, "true", "redeploy", "policy"));
    CheckWalleHttpTask(response, expectedStatus, nodeId);
    if (blockedByGroup) {
        // An unrelated node limit or StateStorage check must not make this test pass.
        const auto json = ParseHttpOkJson(response);
        const auto &reason = json["message"].GetString();
        UNIT_ASSERT_C(reason.Contains("Issue in affected group"), reason);
        UNIT_ASSERT_C(reason.Contains("too many unavailable vdisks"), reason);
    }
}

TTestEnvOpts MakeWalleStaticGroupTestOptions(bool mirror3dc) {
    TTestEnvOpts opts(mirror3dc ? 18 : 16);
    opts.UseMirror3dcErasure = mirror3dc;
    opts.DataCenterCount = mirror3dc ? 3 : 1;
    return opts.WithSentinel();
}

void TestWalleHostDrainPreservesStaticGroupAvailability(bool mirror3dc) {
    TCmsTestEnv env(MakeWalleStaticGroupTestOptions(mirror3dc));
    const auto first = env.GetNodeId(0);
    auto config = env.GetCmsConfig();
    config.SetHostDrainAllowStaticToRemain(true);
    env.SetCmsConfig(config);

    // Existing permissions and failed static VDisks must still block maintenance.
    // Static VDisks stay in place; this test does not check BSC relocation settings.
    CheckWalleHostDrainRequest(env, first, "ok");
    CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
        MakeWalleDrainDataJson(first, "true", "redeploy", "first")), "ok", first);
    for (ui32 peer : {1, 2}) {
        CheckWalleHostDrainRequest(env, env.GetNodeId(peer), "in-process", true);
    }
    env.RestartCms();
    for (ui32 peer : {1, 2}) {
        CheckWalleHostDrainRequest(env, env.GetNodeId(peer), "in-process", true);
    }
    env.CheckWalleRemoveTask("first");
    CheckWalleHostDrainRequest(env, env.GetNodeId(1), "ok");

    auto &vdisk = TFakeNodeWhiteboardService::Info.at(first).VDiskStateInfo.begin()->second;
    vdisk.SetVDiskState(NKikimrWhiteboard::PDiskError);
    for (ui32 peer : {1, 2}) {
        CheckWalleHostDrainRequest(env, env.GetNodeId(peer), "in-process", true);
    }
    vdisk.SetVDiskState(NKikimrWhiteboard::OK);
    CheckWalleHostDrainRequest(env, env.GetNodeId(1), "ok");
    env.CheckWalleListTasks(0);
}

TVDiskID SimulateStaticVDiskRelocation(ui32 groupId, ui32 source, ui32 target) {
    TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
    auto &config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
    const ui32 targetPDisk = TFakeNodeWhiteboardService::Info.at(target).PDiskStateInfo.begin()->first;
    constexpr ui32 targetSlot = 2000;
    std::optional<NKikimrBlobStorage::TBaseConfig::TVSlot> donorSlot;
    std::optional<TVDiskID> relocatedId;

    // Model QueryBaseConfig + Whiteboard after a static group generation change.
    // This does not exercise BSC's decision to initiate the relocation.
    for (auto &slot : *config.MutableVSlot()) {
        if (slot.GetGroupId() != groupId) {
            continue;
        }
        const auto nodeId = slot.GetVSlotId().GetNodeId();
        const TVDiskID oldId(groupId, slot.GetGroupGeneration(), slot.GetFailRealmIdx(),
            slot.GetFailDomainIdx(), slot.GetVDiskIdx());
        const TVDiskID newId(groupId, oldId.GroupGeneration + 1, oldId);
        auto &whiteboard = TFakeNodeWhiteboardService::Info.at(nodeId).VDiskStateInfo;
        auto state = whiteboard.at(oldId);
        slot.SetGroupGeneration(newId.GroupGeneration);
        VDiskIDFromVDiskID(newId, state.MutableVDiskId());

        if (nodeId == source) {
            UNIT_ASSERT(!donorSlot);
            donorSlot = slot;
            donorSlot->SetGroupGeneration(oldId.GroupGeneration);
            auto *donor = slot.AddDonors();
            VDiskIDFromVDiskID(oldId, donor->MutableVDiskId());
            donor->MutableVSlotId()->CopyFrom(donorSlot->GetVSlotId());
            whiteboard.at(oldId).SetDonorMode(true);
            slot.MutableVSlotId()->SetNodeId(target);
            slot.MutableVSlotId()->SetPDiskId(targetPDisk);
            slot.MutableVSlotId()->SetVSlotId(targetSlot);
            state.SetPDiskId(targetPDisk);
            state.SetVDiskSlotId(targetSlot);
            state.SetReplicated(false);
            TFakeNodeWhiteboardService::Info.at(target).VDiskStateInfo.emplace(newId, state);
            relocatedId = newId;
        } else {
            whiteboard.erase(oldId);
            whiteboard.emplace(newId, state);
        }
    }
    UNIT_ASSERT(donorSlot);
    UNIT_ASSERT(relocatedId);
    bool updatedGroup = false;
    for (auto &group : *config.MutableGroup()) {
        if (group.GetGroupId() == groupId) {
            updatedGroup = true;
            group.SetGroupGeneration(relocatedId->GroupGeneration);
            for (auto &slotId : *group.MutableVSlotId()) {
                if (slotId.GetNodeId() == source) {
                    slotId.SetNodeId(target);
                    slotId.SetPDiskId(targetPDisk);
                    slotId.SetVSlotId(targetSlot);
                }
            }
        }
    }
    UNIT_ASSERT(updatedGroup);
    // The old static slot may remain as a donor, outside the current group membership.
    config.AddVSlot()->CopyFrom(*donorSlot);
    return *relocatedId;
}

void TestWalleHostDrainChecksAvailabilityDuringStaticVDiskRelocation(bool mirror3dc) {
    TCmsTestEnv env(MakeWalleStaticGroupTestOptions(mirror3dc));
    auto config = env.GetCmsConfig();
    config.SetHostDrainAllowStaticToRemain(true);
    env.SetCmsConfig(config);
    const auto source = env.GetNodeId(0);
    const auto peer = env.GetNodeId(1);
    const auto target = env.GetNodeId(mirror3dc ? 9 : 8);
    CheckWalleHostDrainRequest(env, peer, "ok");

    const auto relocatedId = SimulateStaticVDiskRelocation(0, source, target);
    // The new copy is not replicated. Taking another member must be blocked by the group.
    CheckWalleHostDrainRequest(env, peer, "in-process", true);

    {
        TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
        TFakeNodeWhiteboardService::Info.at(target).VDiskStateInfo.at(relocatedId).SetReplicated(true);
    }
    CheckWalleHostDrainRequest(env, peer, "ok");
}

constexpr ui32 DDiskPermissionGroupId = 100;
constexpr ui32 DDiskPermissionVSlotId = 2000;
constexpr ui32 DDiskPermissionFailDomains = 5;
constexpr ui32 DDiskPermissionDedicatedPDiskOffset = 10000;

// PDisk id of the default disk, or of the extra disk used when the
// fixture must not share a PDisk with ordinary VDisks.
ui32 DDiskPermissionPDiskId(
    TCmsTestEnv &env,
    ui32 domain,
    bool dedicatedPDisk)
{
    if (dedicatedPDisk) {
        return env.GetNodeId(domain) + DDiskPermissionDedicatedPDiskOffset;
    }
    return env.PDiskId(domain).DiskId;
}

// Add an erasure=none group to the fake BaseConfig. DDisk VDisks stay DOWN:
// no whiteboard VDisk state is published. dedicatedPDisk puts the slots on a
// second PDisk that holds only this group.
void AddFakeNoneErasureGroup(TCmsTestEnv &env, bool ddisk, bool dedicatedPDisk)
{
    TVector<ui32> nodeIds;
    TVector<ui32> pdiskIds;
    nodeIds.reserve(DDiskPermissionFailDomains);
    pdiskIds.reserve(DDiskPermissionFailDomains);
    // Collect PDisk ids before adding a second PDisk: TCmsTestEnv::PDiskId
    // derives the id from the current PDisk count on a node.
    for (ui32 domain = 0; domain < DDiskPermissionFailDomains; ++domain) {
        const ui32 nodeId = env.GetNodeId(domain);
        nodeIds.push_back(nodeId);
        pdiskIds.push_back(
            DDiskPermissionPDiskId(env, domain, dedicatedPDisk));
    }

    TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
    auto *config = TFakeNodeWhiteboardService::Config.MutableResponse()
        ->MutableStatus(0)->MutableBaseConfig();
    auto &group = *config->AddGroup();
    group.SetGroupId(DDiskPermissionGroupId);
    group.SetGroupGeneration(1);
    group.SetErasureSpecies("none");
    if (ddisk) {
        group.SetDDisk(true);
    }

    const auto now = env.GetCurrentTime();
    for (ui32 domain = 0; domain < DDiskPermissionFailDomains; ++domain) {
        const ui32 nodeId = nodeIds[domain];
        const ui32 pdiskId = pdiskIds[domain];
        if (dedicatedPDisk) {
            auto &pdisk = *config->AddPDisk();
            pdisk.SetNodeId(nodeId);
            pdisk.SetPDiskId(pdiskId);
            pdisk.SetPath(Sprintf(
                "/%" PRIu32 "/pdisk-%" PRIu32 ".data",
                nodeId,
                pdiskId));
            pdisk.SetGuid(1);
            pdisk.SetDriveStatus(NKikimrBlobStorage::ACTIVE);
            pdisk.SetMaintenanceStatus(
                NKikimrBlobStorage::TMaintenanceStatus::NO_REQUEST);

            auto &nodeInfo = TFakeNodeWhiteboardService::Info[nodeId];
            auto &pdiskState = nodeInfo.PDiskStateInfo[pdiskId];
            pdiskState.SetPDiskId(pdiskId);
            pdiskState.SetCreateTime(now.GetValue());
            pdiskState.SetChangeTime(now.GetValue());
            pdiskState.SetPath(pdisk.GetPath());
            pdiskState.SetGuid(1);
            pdiskState.SetAvailableSize(100ULL << 30);
            pdiskState.SetTotalSize(200ULL << 30);
            pdiskState.SetState(NKikimrBlobStorage::TPDiskState::Normal);
        }

        auto &vslot = *config->AddVSlot();
        vslot.MutableVSlotId()->SetNodeId(nodeId);
        vslot.MutableVSlotId()->SetPDiskId(pdiskId);
        vslot.MutableVSlotId()->SetVSlotId(DDiskPermissionVSlotId);
        vslot.SetGroupId(DDiskPermissionGroupId);
        vslot.SetGroupGeneration(1);
        vslot.SetFailRealmIdx(0);
        vslot.SetFailDomainIdx(domain);
        vslot.SetVDiskIdx(0);
        group.AddVSlotId()->CopyFrom(vslot.GetVSlotId());
    }
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(TCmsTest) {
    Y_UNIT_TEST(CollectInfo)
    {
        TCmsTestEnv env(8);

        auto before = env.GetCurrentTime();
        env.Register(CreateInfoCollector(env.GetSender(), TDuration::Minutes(1)));

        TAutoPtr<IEventHandle> handle;
        auto reply = env.GrabEdgeEventRethrow<TCms::TEvPrivate::TEvClusterInfo>(handle);
        UNIT_ASSERT(reply);
        const auto &info = *reply->Info;

        auto after = env.GetCurrentTime();
        UNIT_ASSERT_VALUES_EQUAL(info.NodesCount(), env.GetNodeCount());
        UNIT_ASSERT_VALUES_EQUAL(info.PDisksCount(), env.GetNodeCount());
        UNIT_ASSERT_VALUES_EQUAL(info.VDisksCount(), env.GetNodeCount() * 4);
        UNIT_ASSERT_VALUES_EQUAL(info.BSGroupsCount(), 4);
        UNIT_ASSERT(info.GetTimestamp() >= before && info.GetTimestamp() <= after);

        for (ui32 nodeIndex = 0; nodeIndex < env.GetNodeCount(); ++nodeIndex) {
            ui32 nodeId = env.GetNodeId(nodeIndex);
            UNIT_ASSERT(info.HasNode(nodeId));
            const auto &node = info.Node(nodeId);

            UNIT_ASSERT_VALUES_EQUAL(node.NodeId, nodeId);
            UNIT_ASSERT_VALUES_EQUAL(node.Host, "::1");
            UNIT_ASSERT_VALUES_EQUAL(node.State, NKikimrCms::UP);
            UNIT_ASSERT_VALUES_EQUAL(node.PDisks.size(), 1);
            UNIT_ASSERT(node.PDisks.contains(NCms::TPDiskID(nodeId, nodeId)));
            UNIT_ASSERT_VALUES_EQUAL(node.VDisks.size(), 4);
            UNIT_ASSERT(node.VDisks.contains(TVDiskID(0, 1, 0, nodeIndex, 0)));
            UNIT_ASSERT(node.VDisks.contains(TVDiskID(1, 1, 0, nodeIndex, 0)));
            UNIT_ASSERT(node.VDisks.contains(TVDiskID(2, 1, 0, nodeIndex, 0)));
            UNIT_ASSERT(node.VDisks.contains(TVDiskID(3, 1, 0, nodeIndex, 0)));

            UNIT_ASSERT(info.HasPDisk(NCms::TPDiskID(nodeId, nodeId)));

            UNIT_ASSERT(info.HasVDisk(TVDiskID(0, 1, 0, nodeIndex, 0)));
            UNIT_ASSERT(info.HasVDisk(TVDiskID(1, 1, 0, nodeIndex, 0)));
            UNIT_ASSERT(info.HasVDisk(TVDiskID(2, 1, 0, nodeIndex, 0)));
            UNIT_ASSERT(info.HasVDisk(TVDiskID(3, 1, 0, nodeIndex, 0)));
        }

        for (ui32 groupId = 0; groupId < 4; ++groupId) {
            UNIT_ASSERT(info.HasBSGroup(groupId));
            const auto &group = info.BSGroup(groupId);
            UNIT_ASSERT_VALUES_EQUAL(group.VDisks.size(), 8);
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 0, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 1, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 2, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 3, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 4, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 5, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 6, 0)));
            UNIT_ASSERT(group.VDisks.contains(TVDiskID(groupId, 1, 0, 7, 0)));
        }
    }

    Y_UNIT_TEST(DDiskInfoReadApiEmptyState)
    {
        TCmsTestEnv env(8);

        const auto list = env.RequestDDiskInfoList();
        UNIT_ASSERT_VALUES_EQUAL(list.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(list.TabletsSize(), 0);

        const auto snapshot = env.RequestDDiskInfo(42);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetStatus(), NKikimrProto::NOT_FOUND);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetTabletId(), 42);
    }

    Y_UNIT_TEST(DDiskInfoSyncOnCmsActivation)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool();

        const ui64 tabletId = 1001;
        const auto allocation = env.AllocateDDiskBlockGroup(tabletId, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(allocation.GetStatus(), NKikimrProto::OK,
            allocation.ShortDebugString());

        const auto bscSnapshot = env.RequestBSControllerDDiskInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL_C(bscSnapshot.GetStatus(), NKikimrProto::OK,
            bscSnapshot.ShortDebugString());
        env.WaitForDDiskInfo(tabletId, bscSnapshot.GetRevision());

        env.RestartCms();

        const auto snapshot = env.WaitForDDiskInfo(tabletId, bscSnapshot.GetRevision());
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetTabletId(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetRevision(), 1);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GroupsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(snapshot.GetGroups(0).GetDirectBlockGroupId(), 1);
    }

    Y_UNIT_TEST(DDiskInfoSyncOnBscUpdate)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(2);

        const ui64 tabletId = 1002;
        const auto first = env.AllocateDDiskBlockGroup(tabletId, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), NKikimrProto::OK,
            first.ShortDebugString());
        const auto initial = env.WaitForDDiskInfo(tabletId, 1);
        UNIT_ASSERT_VALUES_EQUAL(initial.GroupsSize(), 1);

        const auto second = env.AllocateDDiskBlockGroup(tabletId, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(second.GetStatus(), NKikimrProto::OK,
            second.ShortDebugString());
        const auto updated = env.WaitForDDiskInfo(tabletId, 2);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetRevision(), 2);
        UNIT_ASSERT_VALUES_EQUAL(updated.GroupsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetGroups(0).GetDirectBlockGroupId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetGroups(1).GetDirectBlockGroupId(), 2);
    }

    Y_UNIT_TEST(DDiskInfoSurvivesBscRestart)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool();

        const ui64 tabletId = 1003;
        const auto allocation = env.AllocateDDiskBlockGroup(tabletId, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(allocation.GetStatus(), NKikimrProto::OK,
            allocation.ShortDebugString());
        const auto before = env.WaitForDDiskInfo(tabletId, 1);

        env.RestartBSController();

        const auto after = env.WaitForDDiskInfo(tabletId, before.GetRevision());
        UNIT_ASSERT_VALUES_EQUAL(after.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(after.GetRevision(), before.GetRevision());
        UNIT_ASSERT_VALUES_EQUAL(after.GroupsSize(), before.GroupsSize());
        UNIT_ASSERT_VALUES_EQUAL(after.GetGroups(0).GetDirectBlockGroupId(), 1);
    }

    Y_UNIT_TEST(DDiskInfoSyncContinuesAfterBscRestart)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(2);

        const ui64 tabletId = 1005;
        const auto first = env.AllocateDDiskBlockGroup(tabletId, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), NKikimrProto::OK,
            first.ShortDebugString());
        env.WaitForDDiskInfo(tabletId, 1);

        env.RestartBSController();

        const auto second = env.AllocateDDiskBlockGroup(tabletId, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(second.GetStatus(), NKikimrProto::OK,
            second.ShortDebugString());
        const auto updated = env.WaitForDDiskInfo(tabletId, 2);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetRevision(), 2);
        UNIT_ASSERT_VALUES_EQUAL(updated.GroupsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetGroups(0).GetDirectBlockGroupId(), 1);
        UNIT_ASSERT_VALUES_EQUAL(updated.GetGroups(1).GetDirectBlockGroupId(), 2);
    }

    Y_UNIT_TEST(DDiskInfoPersistsWhenBscIsUnavailable)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool();

        const ui64 tabletId = 1004;
        const auto allocation = env.AllocateDDiskBlockGroup(tabletId, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(allocation.GetStatus(), NKikimrProto::OK,
            allocation.ShortDebugString());
        const auto before = env.WaitForDDiskInfo(tabletId, 1);

        env.SendRestartBSController();
        env.RestartCms();

        const auto after = env.RequestDDiskInfo(tabletId);
        UNIT_ASSERT_VALUES_EQUAL(after.GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(after.GetTabletId(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(after.GetRevision(), before.GetRevision());
        UNIT_ASSERT_VALUES_EQUAL(after.GroupsSize(), before.GroupsSize());
        UNIT_ASSERT_VALUES_EQUAL(after.GetGroups(0).GetDirectBlockGroupId(), 1);
    }

    Y_UNIT_TEST(DDiskInfoSyncLimitsInFlightRequests)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(1);

        const TActorId cmsActorId = ResolveTablet(env, env.CmsId);

        TVector<TAutoPtr<IEventHandle>> delayedResults;
        ui32 getRequests = 0;
        ui32 capturedResults = 0;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerDDiskInfoGetTablet) {
                ++getRequests;
            } else if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerDDiskInfoGetTabletResult
                    && ev->Recipient == cmsActorId
                    && capturedResults < 16) {
                ++capturedResults;
                delayedResults.emplace_back(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        for (ui64 tabletId = 1; tabletId <= 17; ++tabletId) {
            const auto allocation = env.AllocateDDiskBlockGroup(tabletId, tabletId);
            UNIT_ASSERT_VALUES_EQUAL_C(allocation.GetStatus(), NKikimrProto::OK,
                allocation.ShortDebugString());
        }

        UNIT_ASSERT_VALUES_EQUAL(getRequests, 16);
        UNIT_ASSERT_VALUES_EQUAL(delayedResults.size(), 16);

        env.Send(delayedResults.front().Release(), 0, true);
        delayedResults.erase(delayedResults.begin());

        TDispatchOptions options;
        options.FinalEvents.emplace_back([&getRequests] (IEventHandle&) {
            return getRequests == 17;
        });
        env.DispatchEvents(options);

        UNIT_ASSERT_VALUES_EQUAL(getRequests, 17);
    }

    Y_UNIT_TEST(DDiskStorageMetadata)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool();
        const ui64 tabletId = 72075186224038944;
        UNIT_ASSERT_VALUES_EQUAL(env.AllocateDDiskBlockGroup(tabletId, 1).GetStatus(), NKikimrProto::OK);
        const auto snapshot = env.RequestBSControllerDDiskInfo(tabletId);
        env.WaitForDDiskInfo(tabletId, snapshot.GetRevision());
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& tablet = TFakeNodeWhiteboardService::Info.at(env.GetNodeId(0)).TabletStateInfo[tabletId];
            tablet.SetTabletId(tabletId);
            tablet.SetLeader(true);
            tablet.SetState(NKikimrWhiteboard::TTabletStateInfo::Active);
            tablet.SetNbsDiskId("volume-42");
            auto* group = TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)
                ->MutableBaseConfig()->AddGroup();
            group->SetIsProxyGroup(true); // identity-only fixture, not an ordinary storage group
            group->SetStoragePoolName("pool-42");
            for (const auto& dbg : snapshot.GetGroups()) {
                auto addSlot = [&](const auto& id) {
                    auto* slot = group->AddVSlotId();
                    slot->SetNodeId(id.GetNodeId());
                    slot->SetPDiskId(id.GetPDiskId());
                    slot->SetVSlotId(id.GetDDiskSlotId());
                };
                for (const auto& id : dbg.GetDDiskId()) {
                    addSlot(id);
                }
                for (const auto& id : dbg.GetPersistentBufferDDiskId()) {
                    addSlot(id);
                }
            }
        }
        NKikimrCms::TDDiskTabletListRequest request;
        request.SetFilterTabletId(ToString(tabletId));
        auto tablets = env.RequestDDiskTabletList(request);
        UNIT_ASSERT_VALUES_EQUAL(tablets.TabletsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablets.GetTablets(0).GetDiskId(), "volume-42");
        const auto disks = env.RequestDDiskDiskList();
        UNIT_ASSERT(disks.DisksSize() > 0);
        for (const auto& disk : disks.GetDisks()) {
            // Pool and actor identity are available without a live whiteboard space sample.
            UNIT_ASSERT(!disk.HasDDiskOccupancy());
            UNIT_ASSERT_VALUES_EQUAL(disk.GetStoragePoolName(), "pool-42");
            const auto& id = disk.GetDiskId();
            UNIT_ASSERT(!disk.HasDDiskPath());
            UNIT_ASSERT_VALUES_EQUAL(disk.GetPersistentBufferId(), MakeBlobStoragePersistentBufferId(
                id.GetNodeId(), id.GetPDiskId(), id.GetDDiskSlotId()).ToString());
        }
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            TFakeNodeWhiteboardService::Info.at(env.GetNodeId(0)).TabletStateInfo[tabletId].ClearNbsDiskId();
        }
        tablets = env.RequestDDiskTabletList(request);
        UNIT_ASSERT(!tablets.GetTablets(0).HasDiskId());
    }

    Y_UNIT_TEST(DDiskTabletListEmptyState)
    {
        TCmsTestEnv env(8);

        const auto tablets = env.RequestDDiskTabletList();
        UNIT_ASSERT_VALUES_EQUAL(tablets.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(tablets.GetTotalCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(tablets.TabletsSize(), 0);

        const auto disks = env.RequestDDiskDiskList();
        UNIT_ASSERT_VALUES_EQUAL(disks.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(disks.GetTotalCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(disks.DisksSize(), 0);
    }

    Y_UNIT_TEST(DDiskHttpRequiresCmsSupport)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool();
        constexpr ui64 tabletId = 1001;
        UNIT_ASSERT_VALUES_EQUAL(env.AllocateDDiskBlockGroup(tabletId, 1).GetStatus(), NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(env.AllocateDDiskBlockGroup(tabletId + 1, 1).GetStatus(), NKikimrProto::OK);
        env.WaitForDDiskInfo(tabletId + 1, 1);
        env.WaitForDDiskInfo(tabletId, 1);

        const TString layoutUri = "/api/json/ddisk/tablet?tablet_id=" + ToString(tabletId);
        const TVector<TString> diagnosticsUris = {
            "/api/json/ddisk/tablets?groups_only=1&fields_required=TabletId",
            "/api/json/ddisk/tablets?only_problems=1&fields_required=TabletId",
            "/api/json/ddisk/tablets?sort_by=degrade&fields_required=TabletId",
            "/api/json/ddisk/tablets?fields_required=UnavailableDDiskCount",
            "/api/json/ddisk/disks?inventory=1&fields_required=DiskId",
            "/api/json/ddisk/disks?only_problems=1&include_component_problems=1&fields_required=DiskId",
            "/api/json/ddisk/disks?node_id=1&fields_required=DiskId",
            "/api/json/ddisk/disks?fields_required=DDiskStatus",
            layoutUri + "&include_health=1",
            "/api/json/ddisk/disks?inventory=1&tablet_id=" + ToString(tabletId) + "&node_id=1&pdisk_id=1&group_by=state&limit=0",
        };
        NKikimrCms::TVersionInfo legacyVersion;
        legacyVersion.SetSupportWalleDrainData(true);
        TString version;
        ui32 requests = 0;
        auto events = env.AddObserver<>([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTabletPipe::EvClientConnected) {
                auto* msg = ev->Get<TEvTabletPipe::TEvClientConnected>();
                if (msg->TabletId == MakeCmsID()) {
                    msg->VersionInfo = version;
                }
            } else if (ev->GetTypeRewrite() == TEvCms::EvDDiskTabletListRequest
                    || ev->GetTypeRewrite() == TEvCms::EvDDiskInfoGetRequest
                    || ev->GetTypeRewrite() == TEvCms::EvDDiskDiskListRequest) {
                ++requests;
            }
        });
        for (const TString& unsupported : {TString(), legacyVersion.SerializeAsString(), TString("\xff")}) {
            version = unsupported;
            for (const auto& uri : diagnosticsUris) {
                const auto response = SendDDiskHttpRequest(env, uri);
                UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 503"), response);
                UNIT_ASSERT_C(response.Contains("CMS does not support DDisk diagnostics"), response);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, 0);

        version = legacyVersion.SerializeAsString();
        const auto layout = ParseHttpOkJson(SendDDiskHttpRequest(env, layoutUri));
        UNIT_ASSERT_VALUES_EQUAL(layout["Status"].GetString(), "OK");
        UNIT_ASSERT_VALUES_EQUAL(layout["TabletId"].GetUInteger(), tabletId);
        UNIT_ASSERT_VALUES_EQUAL(layout["Groups"].GetArray().size(), 1);
        UNIT_ASSERT(!layout.Has("Slots"));

        // Older list responses contain only TotalCount. The proxy can recover
        // UnfilteredCount for a paginated request without a row filter.
        auto oldTablets = env.AddObserver<TEvCms::TEvDDiskTabletListResponse>([](auto& ev) {
            ev->Get()->Record.ClearUnfilteredCount();
        });
        auto oldDisks = env.AddObserver<TEvCms::TEvDDiskDiskListResponse>([](auto& ev) {
            ev->Get()->Record.ClearUnfilteredCount();
        });
        auto checkPage = [&](const TString& uri, const TString& rows, const TString& id) {
            const auto page = ParseHttpOkJson(SendDDiskHttpRequest(env, uri));
            UNIT_ASSERT_VALUES_EQUAL(page["Status"]["Code"].GetString(), "OK");
            UNIT_ASSERT_VALUES_EQUAL(page["FieldsAvailable"].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(page["FieldsAvailable"][0].GetString(), id);
            UNIT_ASSERT(page["TotalCount"].GetUInteger() > 1);
            UNIT_ASSERT_VALUES_EQUAL(page["UnfilteredCount"].GetUInteger(), page["TotalCount"].GetUInteger());
            UNIT_ASSERT_VALUES_EQUAL(page[rows].GetArray().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(page[rows][0].GetMap().size(), 1);
            UNIT_ASSERT(page[rows][0].Has(id));
            return page[rows][0][id];
        };
        const auto tablet = checkPage("/api/json/ddisk/tablets?offset=1&limit=1&fields_required=TabletId",
            "Tablets", "TabletId");
        UNIT_ASSERT_VALUES_EQUAL(tablet.GetUInteger(), tabletId + 1);
        const auto disk = checkPage("/api/json/ddisk/disks?offset=1&limit=1&fields_required=DiskId",
            "Disks", "DiskId");
        UNIT_ASSERT(disk["NodeId"].GetUInteger() > 0);
        UNIT_ASSERT_VALUES_EQUAL(requests, 3);

        const auto countsPage = ParseHttpOkJson(SendDDiskHttpRequest(env,
            "/api/json/ddisk/disks?include_tablet_ids=0&fields_required=DDiskTabletCount,PersistentBufferTabletCount"));
        const auto disksWithIds = env.RequestDDiskDiskList();
        UNIT_ASSERT(disksWithIds.DisksSize() > 0);
        UNIT_ASSERT_VALUES_EQUAL(countsPage["Disks"].GetArray().size(), disksWithIds.DisksSize());
        for (size_t i = 0; i < disksWithIds.DisksSize(); ++i) {
            const auto& row = countsPage["Disks"][i];
            UNIT_ASSERT(row.Has("DiskId"));
            UNIT_ASSERT(row.Has("DDiskTabletCount") && row.Has("PersistentBufferTabletCount"));
            UNIT_ASSERT(!row.Has("DDiskTabletIds") && !row.Has("PersistentBufferTabletIds"));
            UNIT_ASSERT_VALUES_EQUAL(row["DDiskTabletCount"].GetUInteger(), disksWithIds.GetDisks(i).DDiskTabletIdsSize());
            UNIT_ASSERT_VALUES_EQUAL(row["PersistentBufferTabletCount"].GetUInteger(), disksWithIds.GetDisks(i).PersistentBufferTabletIdsSize());
        }

        const TString filteredUri = "/api/json/ddisk/tablets?filter=1001&fields_required=TabletId";
        const auto filtered = ParseHttpOkJson(SendDDiskHttpRequest(env, filteredUri));
        UNIT_ASSERT(!filtered.Has("UnfilteredCount"));
        UNIT_ASSERT_VALUES_EQUAL(filtered["TotalCount"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filtered["Tablets"].GetArray().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filtered["Tablets"][0]["TabletId"].GetUInteger(), tabletId);

        const TString diskProblemsUri = "/api/json/ddisk/disks?only_problems=1&fields_required=DiskId";
        const auto diskProblemsWithoutCount = ParseHttpOkJson(SendDDiskHttpRequest(env, diskProblemsUri));
        UNIT_ASSERT(!diskProblemsWithoutCount.Has("UnfilteredCount"));
        UNIT_ASSERT(diskProblemsWithoutCount.Has("TotalCount"));
        UNIT_ASSERT_VALUES_EQUAL(diskProblemsWithoutCount["TotalCount"].GetUInteger(), 0);
        oldTablets.Remove();
        oldDisks.Remove();
        const auto diskProblems = ParseHttpOkJson(SendDDiskHttpRequest(env, diskProblemsUri));
        UNIT_ASSERT_VALUES_EQUAL(diskProblems["TotalCount"].GetUInteger(), 0);
        UNIT_ASSERT(diskProblems["UnfilteredCount"].GetUInteger() > 0);
        const auto filteredPage = ParseHttpOkJson(SendDDiskHttpRequest(env, filteredUri));
        UNIT_ASSERT_VALUES_EQUAL(filteredPage["TotalCount"].GetUInteger(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filteredPage["UnfilteredCount"].GetUInteger(), 2);

        events.Remove();
        const auto response = SendDDiskHttpRequest(env, "/api/json/ddisk/tablets");
        UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 200"), response);
    }

    Y_UNIT_TEST(DDiskHttpTimeoutRange)
    {
        TCmsTestEnv env(8);
        for (const TString timeout : {"0", "30001", "invalid"}) {
            const auto response = SendDDiskHttpRequest(env, "/api/json/ddisk/tablets?timeout=" + timeout);
            UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 400"), response);
            UNIT_ASSERT_C(response.Contains("timeout"), response);
            UNIT_ASSERT_C(response.Contains("30000"), response);
        }
        const auto response = SendDDiskHttpRequest(env, "/api/json/ddisk/tablets?timeout=1");
        UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 200") || response.StartsWith("HTTP/1.1 408"), response);
    }

    Y_UNIT_TEST(DDiskComponentHealthConsistency)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(1);
        const auto pdisk = env.PDiskId(0, 0);
        constexpr ui64 tabletId = 3201;
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& info = TFakeNodeWhiteboardService::Info.at(pdisk.NodeId);
            info.PDiskStateInfo.at(pdisk.DiskId).SetState(TPDiskState::Normal);
            for (ui32 slot = 100; slot <= 102; ++slot) {
                auto& sample = info.DDiskStateInfo.emplace_back();
                sample.SetPDiskId(pdisk.DiskId);
                sample.SetDDiskSlotId(slot);
                sample.SetDDiskStatus(slot == 102 ? TDDiskStateInfo::Broken : TDDiskStateInfo::Ready);
                sample.SetPersistentBufferStatus(slot == 102 ? TDDiskStateInfo::Ready : TDDiskStateInfo::Broken);
                if (slot != 102) {
                    sample.SetPersistentBufferStatusReason("buffer failure");
                }
            }
        }
        auto layout = env.AddObserver<TEvBlobStorage::TEvControllerDDiskInfoGetTabletResult>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTabletId() != tabletId) {
                return;
            }
            record.ClearGroups();
            auto* group = record.AddGroups();
            group->SetDirectBlockGroupId(1);
            for (ui32 slot = 100; slot <= 102; ++slot) {
                auto* id = slot == 101 ? group->AddPersistentBufferDDiskId() : group->AddDDiskId();
                id->SetNodeId(pdisk.NodeId);
                id->SetPDiskId(pdisk.DiskId);
                id->SetDDiskSlotId(slot);
            }
            group->AddDDiskId(); // Unallocated slots do not fail.
        });
        UNIT_ASSERT_VALUES_EQUAL(env.AllocateDDiskBlockGroup(tabletId, 1).GetStatus(), NKikimrProto::OK);
        env.WaitForDDiskInfo(tabletId, 1);
        NKikimrCms::TDDiskTabletListRequest tabletsRequest;
        tabletsRequest.SetOnlyProblems(true);
        const auto tablets = env.RequestDDiskTabletList(tabletsRequest);
        UNIT_ASSERT_VALUES_EQUAL(tablets.TabletsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablets.GetTablets(0).GetUnavailableDDiskCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablets.GetTablets(0).GetUnavailablePersistentBufferCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(tablets.GetTablets(0).GetDegrade(), 1);
        const auto detail = env.RequestDDiskInfo(tabletId, true);
        UNIT_ASSERT_VALUES_EQUAL(detail.SlotsSize(), 3);
        const auto* buffer = FindIfPtr(detail.GetSlots(), [](const auto& slot) {
            return slot.GetDDiskSlotId() == 101;
        });
        UNIT_ASSERT(buffer);
        UNIT_ASSERT(buffer->GetPersistentBufferStatus() == TDDiskStateInfo::Broken);
        UNIT_ASSERT_VALUES_EQUAL(buffer->GetPersistentBufferStatusReason(), "buffer failure");
        NKikimrCms::TDDiskDiskListRequest disksRequest;
        disksRequest.SetTabletId(tabletId);
        disksRequest.SetOnlyProblems(true);
        disksRequest.SetIncludeComponentProblems(true);
        disksRequest.SetLimit(0);
        const auto disks = env.RequestDDiskDiskList(disksRequest);
        UNIT_ASSERT_VALUES_EQUAL(disks.GetTotalCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(disks.GetUnfilteredCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(disks.DisksSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(disks.GetDisks(0).GetDiskId().GetDDiskSlotId(), 101);
        UNIT_ASSERT(disks.GetDisks(0).GetAvailable());
        UNIT_ASSERT_VALUES_EQUAL(disks.GetDisks(0).GetState(), "Normal");
        UNIT_ASSERT(disks.GetDisks(0).GetPersistentBufferStatus() == TDDiskStateInfo::Broken);
        UNIT_ASSERT_VALUES_EQUAL(disks.GetDisks(0).GetPersistentBufferStatusReason(), "buffer failure");
        UNIT_ASSERT_VALUES_EQUAL(disks.GetDisks(1).GetDiskId().GetDDiskSlotId(), 102);
        const TString problemsUri = "/api/json/ddisk/disks?only_problems=1";
        auto problemCount = [&](const TString& uri) {
            const auto json = ParseHttpOkJson(SendDDiskHttpRequest(env, uri));
            UNIT_ASSERT_VALUES_EQUAL(json["Status"]["Code"].GetString(), "OK");
            return json["TotalCount"].GetUInteger();
        };
        UNIT_ASSERT_VALUES_EQUAL(problemCount(problemsUri), 0);
        UNIT_ASSERT_VALUES_EQUAL(problemCount(problemsUri + "&include_component_problems=1"), 2);
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            TFakeNodeWhiteboardService::Info.at(pdisk.NodeId).DDiskStateInfo.clear();
        }
        // Missing component reports retain the existing unknown-is-available policy.
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskTabletList(tabletsRequest).GetTotalCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskDiskList(disksRequest).GetTotalCount(), 0);
        const auto detailWithoutSamples = env.RequestDDiskInfo(tabletId, true);
        UNIT_ASSERT_VALUES_EQUAL(detailWithoutSamples.SlotsSize(), 3);
        for (const auto& slot : detailWithoutSamples.GetSlots()) {
            UNIT_ASSERT(!slot.HasDDiskStatus());
            UNIT_ASSERT(!slot.HasPersistentBufferStatus());
            UNIT_ASSERT_VALUES_EQUAL(slot.GetPDiskState(), "Normal");
        }
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            TFakeNodeWhiteboardService::Info.at(pdisk.NodeId).PDiskStateInfo.at(pdisk.DiskId).SetState(TPDiskState::DeviceIoError);
        }
        UNIT_ASSERT_VALUES_EQUAL(problemCount(problemsUri), 3);
        UNIT_ASSERT_VALUES_EQUAL(problemCount(problemsUri + "&include_component_problems=1"), 3);
    }

    Y_UNIT_TEST(DDiskTabletListDegrade)
    {
        for (bool swapRoles : {false, true}) {
            TCmsTestEnv env(8);
            env.ConfigureDDiskPool(3);
            // Use PDisks from the same base config that CMS collects, and
            // retain the environment's routing to the fake BSC/Whiteboard.
            THashMap<ui32, ui32> pdiskIds;
            {
                TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
                const auto& config = TFakeNodeWhiteboardService::Config.GetResponse().GetStatus(0).GetBaseConfig();
                for (const auto& pdisk : config.GetPDisk()) {
                    pdiskIds.emplace(pdisk.GetNodeId(), pdisk.GetPDiskId());
                }
                for (ui32 i = 0; i < env.GetNodeCount(); ++i) {
                    const ui32 nodeId = env.GetNodeId(i);
                    UNIT_ASSERT(pdiskIds.contains(nodeId));
                    auto& disks = TFakeNodeWhiteboardService::Info.at(nodeId).PDiskStateInfo;
                    UNIT_ASSERT(disks.contains(pdiskIds.at(nodeId)));
                    disks.at(pdiskIds.at(nodeId)).SetState(NKikimrBlobStorage::TPDiskState::Normal);
                }
            }
            // Supply controlled layouts using these same PDisks.
            TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerDDiskInfoGetTabletResult) {
                    auto& record = ev->Get<TEvBlobStorage::TEvControllerDDiskInfoGetTabletResult>()->Record;
                    const ui64 tabletId = record.GetTabletId();
                    if (tabletId >= 2001 && tabletId <= 2003) {
                        record.ClearGroups();
                        auto addDisk = [&](auto* id, ui32 nodeIndex) {
                            id->SetNodeId(env.GetNodeId(nodeIndex));
                            id->SetPDiskId(pdiskIds.at(env.GetNodeId(nodeIndex)));
                            id->SetDDiskSlotId(1);
                        };
                        for (ui32 i = 0; i < 3; ++i) {
                            auto* group = record.AddGroups();
                            group->SetDirectBlockGroupId(i + 1);
                            // 2001: three DBGs with one failed disk in EACH role,
                            // degrade 1. 2002: two failures in one role and one in
                            // the other, degrade 2. 2003: healthy. Test both roles.
                            const bool failed = tabletId == 2001 || (tabletId == 2002 && i == 0);
                            auto addPrimary = [&] {
                                return swapRoles ? group->AddPersistentBufferDDiskId() : group->AddDDiskId();
                            };
                            auto addSecondary = [&] {
                                return swapRoles ? group->AddDDiskId() : group->AddPersistentBufferDDiskId();
                            };
                            addDisk(addPrimary(), failed ? 0 : 2);
                            addDisk(addSecondary(), failed ? 0 : 3);
                            if (tabletId == 2002 && i == 0) {
                                addDisk(addPrimary(), 1);
                            }
                            group->AddDDiskId(); // Unallocated slots do not fail.
                        }
                    }
                }
                return prev(ev);
            });
            for (ui64 tabletId = 2001; tabletId <= 2003; ++tabletId) {
                const auto allocation = env.AllocateDDiskBlockGroup(tabletId, 1);
                UNIT_ASSERT_VALUES_EQUAL(allocation.GetStatus(), NKikimrProto::OK);
                env.WaitForDDiskInfo(tabletId, 1);
            }
            {
                TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
                for (ui32 i = 0; i < 2; ++i) {
                    TFakeNodeWhiteboardService::Info[env.GetNodeId(i)]
                        .PDiskStateInfo.at(pdiskIds.at(env.GetNodeId(i))).SetState(NKikimrBlobStorage::TPDiskState::DeviceIoError);
                }
                auto addSample = [&](ui32 nodeId) -> TDDiskStateInfo& {
                    auto& sample = TFakeNodeWhiteboardService::Info.at(nodeId).DDiskStateInfo.emplace_back();
                    sample.SetPDiskId(pdiskIds.at(nodeId));
                    sample.SetDDiskSlotId(1);
                    return sample;
                };
                addSample(env.GetNodeId(1)).SetDDiskPath("legacy-viewer-path");
                addSample(env.GetNodeId(2)).SetDDiskStatus(TDDiskStateInfo::Ready);
            }
            // Exercise the HTTP parameter mapping through the actual proxy and CMS.
            auto checkHttpOrder = [&](const TString& params, std::initializer_list<ui64> expectedIds,
                    bool checkProjection = false) {
                const auto response = SendDDiskHttpRequest(env, "/api/json/ddisk/tablets?" + params);
                const auto json = ParseHttpOkJson(response);
                UNIT_ASSERT_VALUES_EQUAL(json["Status"]["Code"].GetString(), "OK");
                const auto& tablets = json["Tablets"].GetArray();
                UNIT_ASSERT_VALUES_EQUAL(tablets.size(), expectedIds.size());
                ui32 i = 0;
                for (ui64 tabletId : expectedIds) {
                    UNIT_ASSERT_VALUES_EQUAL(tablets[i++]["TabletId"].GetUInteger(), tabletId);
                }
                if (checkProjection) {
                    const auto& fields = json["FieldsAvailable"].GetArray();
                    UNIT_ASSERT_VALUES_EQUAL(fields.size(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(fields[0].GetString(), "TabletId");
                    UNIT_ASSERT_VALUES_EQUAL(fields[1].GetString(), "Degrade");
                    UNIT_ASSERT(tablets[0].Has("Degrade"));
                    UNIT_ASSERT(!tablets[0].Has("GroupsCount"));
                }
            };
            checkHttpOrder("sort_by=degrade&sort_desc=0", {2003, 2001, 2002});
            checkHttpOrder("sort_by=degrade&sort_desc=1", {2002, 2001, 2003});
            checkHttpOrder("group_by_degrade=1&sort_desc=0", {2002, 2001, 2003});
            checkHttpOrder("group_by_degrade=1&sort_desc=1", {2002, 2001, 2003});
            checkHttpOrder("group_by_degrade=0", {2001, 2002, 2003});
            checkHttpOrder("group_by_degrade=1&offset=1&limit=1&only_problems=1", {2001});
            checkHttpOrder("fields_required=Degrade&limit=1&timeout=30000", {2001}, true);

            // Counts must also be populated when parsing is deferred until after paging.
            for (auto sortBy : {NKikimrCms::DDISK_TABLET_SORT_BY_TABLET_ID,
                                NKikimrCms::DDISK_TABLET_SORT_BY_LAST_CHANGED_AT}) {
                NKikimrCms::TDDiskTabletListRequest lazyRequest;
                lazyRequest.SetSortBy(sortBy);
                lazyRequest.SetLimit(1);
                for (ui32 offset = 0; offset < 3; ++offset) {
                    lazyRequest.SetOffset(offset);
                    const auto response = env.RequestDDiskTabletList(lazyRequest);
                    UNIT_ASSERT_VALUES_EQUAL(response.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
                    UNIT_ASSERT_VALUES_EQUAL(response.GetTotalCount(), 3);
                    UNIT_ASSERT_VALUES_EQUAL(response.TabletsSize(), 1);
                    const auto& tablet = response.GetTablets(0);
                    const ui64 tabletId = tablet.GetTabletId();
                    UNIT_ASSERT(tabletId >= 2001 && tabletId <= 2003);
                    UNIT_ASSERT_VALUES_EQUAL(tablet.GetGroupsCount(), 3);
                    UNIT_ASSERT_VALUES_EQUAL(tablet.GetDegrade(), tabletId == 2003 ? 0 : tabletId - 2000);
                    const ui32 primary = tabletId == 2001 ? 3 : tabletId == 2002 ? 2 : 0;
                    const ui32 secondary = tabletId == 2001 ? 3 : tabletId == 2002 ? 1 : 0;
                    UNIT_ASSERT_VALUES_EQUAL(tablet.GetUnavailableDDiskCount(), swapRoles ? secondary : primary);
                    UNIT_ASSERT_VALUES_EQUAL(tablet.GetUnavailablePersistentBufferCount(), swapRoles ? primary : secondary);
                }
            }

            {
                NKikimrCms::TDDiskTabletListRequest summary;
                summary.SetGroupBy(NKikimrCms::DDISK_TABLET_GROUP_BY_DEGRADE);
                summary.SetGroupsOnly(true);
                summary.SetOnlyProblems(true);
                const auto response = env.RequestDDiskTabletList(summary);
                UNIT_ASSERT_VALUES_EQUAL(response.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
                UNIT_ASSERT_VALUES_EQUAL(response.GetUnfilteredCount(), 3);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTotalCount(), 2);
                UNIT_ASSERT_VALUES_EQUAL(response.TabletsSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(response.GroupsSize(), 2);
                UNIT_ASSERT_VALUES_EQUAL(response.GetGroups(0).GetName(), "2");
                UNIT_ASSERT_VALUES_EQUAL(response.GetGroups(1).GetName(), "1");
                UNIT_ASSERT_VALUES_EQUAL(response.GetGroups(0).GetCount(), 1);
                UNIT_ASSERT_VALUES_EQUAL(response.GetGroups(1).GetCount(), 1);

                const auto detail = env.RequestDDiskInfo(2002, true);
                UNIT_ASSERT_VALUES_EQUAL(detail.GetStatus(), NKikimrProto::OK);
                const auto& group = detail.GetGroups(0);
                UNIT_ASSERT_VALUES_EQUAL(group.DDiskIdSize(), swapRoles ? 2 : 3);
                UNIT_ASSERT_VALUES_EQUAL(group.PersistentBufferDDiskIdSize(), swapRoles ? 2 : 1);
                const auto& unallocated = group.GetDDiskId(group.DDiskIdSize() - 1);
                UNIT_ASSERT_VALUES_EQUAL(unallocated.GetNodeId(), 0);
                UNIT_ASSERT_VALUES_EQUAL(unallocated.GetPDiskId(), 0);
                UNIT_ASSERT_VALUES_EQUAL(detail.SlotsSize(), 4);
                THashMap<ui32, const TDDiskStateInfo*> slots;
                for (const auto& slot : detail.GetSlots()) {
                    UNIT_ASSERT(!slot.HasDDiskPath());
                    UNIT_ASSERT_VALUES_EQUAL(slot.GetPDiskId(), pdiskIds.at(slot.GetNodeId()));
                    UNIT_ASSERT_VALUES_EQUAL(slot.GetDDiskSlotId(), 1);
                    UNIT_ASSERT(!slot.GetPersistentBufferId().empty());
                    UNIT_ASSERT(slots.emplace(slot.GetNodeId(), &slot).second);
                }
                for (ui32 i : {0, 1}) {
                    const auto& slot = *slots.at(env.GetNodeId(i));
                    UNIT_ASSERT(!slot.GetHasWhiteboardData());
                    UNIT_ASSERT(slot.GetDDiskStatus() == TDDiskStateInfo::Broken);
                    UNIT_ASSERT(slot.GetPersistentBufferStatus() == TDDiskStateInfo::Broken);
                    UNIT_ASSERT_VALUES_EQUAL(slot.GetDDiskStatusReason(), "DeviceIoError");
                    UNIT_ASSERT_VALUES_EQUAL(slot.GetPersistentBufferStatusReason(), "DeviceIoError");
                }
                const auto& ready = *slots.at(env.GetNodeId(2));
                UNIT_ASSERT(ready.HasDDiskStatus());
                UNIT_ASSERT(ready.GetDDiskStatus() == TDDiskStateInfo::Ready);
                UNIT_ASSERT(!ready.HasPersistentBufferStatus());
                const auto& unknown = *slots.at(env.GetNodeId(3));
                UNIT_ASSERT(!unknown.HasDDiskStatus());
                UNIT_ASSERT(!unknown.HasPersistentBufferStatus());
                const auto legacy = env.RequestDDiskInfo(2002);
                UNIT_ASSERT_VALUES_EQUAL(legacy.SlotsSize(), 0);
            }

            NKikimrCms::TDDiskTabletListRequest request;
            request.SetGroupByDegrade(true);
            request.SetLimit(0);
            for (bool descending : {false, true}) {
                request.SetSortDescending(descending);
                const auto response = env.RequestDDiskTabletList(request);
                UNIT_ASSERT_VALUES_EQUAL(response.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
                UNIT_ASSERT_VALUES_EQUAL(response.TabletsSize(), 3);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(0).GetTabletId(), 2002);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(0).GetDegrade(), 2);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(1).GetTabletId(), 2001);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(1).GetDegrade(), 1);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(1).GetUnavailableDDiskCount(), 3);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(2).GetTabletId(), 2003);
                UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(2).GetDegrade(), 0);
            }
            request.SetLimit(1);
            request.SetOffset(1);
            request.SetOnlyProblems(true);
            const auto page = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(page.GetTotalCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(page.TabletsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(page.GetTablets(0).GetTabletId(), 2001);
            UNIT_ASSERT_VALUES_EQUAL(page.GetTablets(0).GetDegrade(), 1);

            // Explicit degrade sort also works without grouping, in both directions.
            request.SetGroupByDegrade(false);
            request.SetSortBy(NKikimrCms::DDISK_TABLET_SORT_BY_DEGRADE);
            request.SetOnlyProblems(false);
            request.SetOffset(0);
            request.SetLimit(0);
            for (bool descending : {false, true}) {
                request.SetSortDescending(descending);
                const auto sorted = env.RequestDDiskTabletList(request);
                UNIT_ASSERT_VALUES_EQUAL(sorted.TabletsSize(), 3);
                for (ui32 i = 0; i < 3; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(sorted.GetTablets(i).GetDegrade(), descending ? 2 - i : i);
                }
            }
            request.SetOnlyProblems(true);

            // Recover node 0: only the second disk in the primary role stays down.
            {
                TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
                TFakeNodeWhiteboardService::Info[env.GetNodeId(0)]
                    .PDiskStateInfo.at(pdiskIds.at(env.GetNodeId(0))).SetState(NKikimrBlobStorage::TPDiskState::Normal);
            }
            request.SetOffset(0);
            const auto recovered = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTotalCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTablets(0).GetTabletId(), 2002);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTablets(0).GetDegrade(), 1);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTablets(0).GetUnavailableDDiskCount(), swapRoles ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(recovered.GetTablets(0).GetUnavailablePersistentBufferCount(), swapRoles ? 1 : 0);
        }
    }

    Y_UNIT_TEST(DDiskTabletListFilterSortAndPage)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(4);

        // tabletId 2001 gets a single group.
        const ui64 tabletId1 = 2001;
        const auto a1 = env.AllocateDDiskBlockGroup(tabletId1, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(a1.GetStatus(), NKikimrProto::OK, a1.ShortDebugString());
        env.WaitForDDiskInfo(tabletId1, 1);

        // tabletId 2002 gets two groups (revision 2).
        const ui64 tabletId2 = 2002;
        const auto a2 = env.AllocateDDiskBlockGroup(tabletId2, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(a2.GetStatus(), NKikimrProto::OK, a2.ShortDebugString());
        env.WaitForDDiskInfo(tabletId2, 1);
        const auto a3 = env.AllocateDDiskBlockGroup(tabletId2, 2);
        UNIT_ASSERT_VALUES_EQUAL_C(a3.GetStatus(), NKikimrProto::OK, a3.ShortDebugString());
        env.WaitForDDiskInfo(tabletId2, 2);

        // tabletId 2003 gets a single group.
        const ui64 tabletId3 = 2003;
        const auto a4 = env.AllocateDDiskBlockGroup(tabletId3, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(a4.GetStatus(), NKikimrProto::OK, a4.ShortDebugString());
        env.WaitForDDiskInfo(tabletId3, 1);

        // No filter, default sort (by tablet id ascending), no paging.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetLimit(0);
            const auto resp = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTotalCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(resp.TabletsSize(), 3);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(0).GetTabletId(), tabletId1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(1).GetTabletId(), tabletId2);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(2).GetTabletId(), tabletId3);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(0).GetGroupsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(1).GetGroupsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(2).GetGroupsCount(), 1);
            // No PDisk cluster info is available for the dynamically allocated
            // DDisk pool disks in this test environment, so CMS conservatively
            // treats them as available and reports zero unavailable disks.
            for (const auto &tablet : resp.GetTablets()) {
                UNIT_ASSERT_VALUES_EQUAL(tablet.GetUnavailableDDiskCount(), 0);
                UNIT_ASSERT_VALUES_EQUAL(tablet.GetUnavailablePersistentBufferCount(), 0);
            }
        }

        // Filter by tablet id substring.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetFilterTabletId(ToString(tabletId2));
            const auto resp = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTotalCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.TabletsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(0).GetTabletId(), tabletId2);
        }

        // Sort by groups count ascending.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetSortBy(NKikimrCms::DDISK_TABLET_SORT_BY_GROUPS_COUNT);
            request.SetLimit(0);
            const auto resp = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.TabletsSize(), 3);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(0).GetGroupsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(1).GetGroupsCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(2).GetGroupsCount(), 2);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(2).GetTabletId(), tabletId2);
            // Tablets with equal groups count preserve tablet id ordering as a tiebreaker.
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(0).GetTabletId(), tabletId1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(1).GetTabletId(), tabletId3);
        }

        // Sort by tablet id descending.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetSortDescending(true);
            request.SetLimit(0);
            const auto resp = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.TabletsSize(), 3);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(0).GetTabletId(), tabletId3);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(1).GetTabletId(), tabletId2);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTablets(2).GetTabletId(), tabletId1);
        }

        // Paging: page size 2, verify both pages reconstruct full ascending order.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetLimit(2);
            request.SetOffset(0);
            const auto page1 = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(page1.GetTotalCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(page1.TabletsSize(), 2);
            UNIT_ASSERT_VALUES_EQUAL(page1.GetTablets(0).GetTabletId(), tabletId1);
            UNIT_ASSERT_VALUES_EQUAL(page1.GetTablets(1).GetTabletId(), tabletId2);

            request.SetOffset(2);
            const auto page2 = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(page2.GetTotalCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(page2.TabletsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(page2.GetTablets(0).GetTabletId(), tabletId3);
        }

        // Offset beyond available items returns an empty page but a correct total count.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetOffset(100);
            const auto resp = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTotalCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(resp.TabletsSize(), 0);
        }

        // OnlyProblems: with no unavailable disks known, everything is filtered out.
        {
            NKikimrCms::TDDiskTabletListRequest request;
            request.SetOnlyProblems(true);
            const auto resp = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTotalCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.TabletsSize(), 0);
        }
    }

    Y_UNIT_TEST(DDiskTabletDiskUsageSortAndPage)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(1);
        THashMap<ui32, ui32> pdiskIds;
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            const auto& config = TFakeNodeWhiteboardService::Config.GetResponse().GetStatus(0).GetBaseConfig();
            for (const auto& pdisk : config.GetPDisk()) {
                pdiskIds.emplace(pdisk.GetNodeId(), pdisk.GetPDiskId());
            }
            for (ui32 i = 0; i < 8; ++i) {
                const auto nodeId = env.GetNodeId(i);
                auto& node = TFakeNodeWhiteboardService::Info.at(nodeId);
                node.PDiskStateInfo.at(pdiskIds.at(nodeId)).SetState(i == 3
                    ? NKikimrBlobStorage::TPDiskState::DeviceIoError : NKikimrBlobStorage::TPDiskState::Normal);
                auto& sample = node.DDiskStateInfo.emplace_back();
                sample.SetPDiskId(pdiskIds.at(nodeId));
                sample.SetDDiskSlotId(1);
                if (i < 4) {
                    sample.SetDDiskOccupancy(i == 0 ? 1.2 : 0.4);
                    sample.SetPersistentBufferOccupancy(0.2);
                } else if (i == 4) {
                    sample.SetDDiskOccupancy(std::numeric_limits<double>::quiet_NaN());
                    sample.SetPersistentBufferOccupancy(std::numeric_limits<double>::infinity());
                } else if (i == 5) {
                    sample.SetDDiskOccupancy(-0.1);
                    sample.SetPersistentBufferOccupancy(-0.1);
                } else if (i == 6) {
                    sample.SetPersistentBufferOccupancy(1.1);
                }
            }
        }
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerDDiskInfoGetTabletResult) {
                auto& record = ev->Get<TEvBlobStorage::TEvControllerDDiskInfoGetTabletResult>()->Record;
                const ui64 tabletId = record.GetTabletId();
                if (tabletId >= 3201 && tabletId <= 3203) {
                    record.ClearGroups();
                    auto* group = record.AddGroups();
                    group->SetDirectBlockGroupId(1);
                    for (ui32 i : tabletId == 3201 ? TVector<ui32>{0, 1}
                            : tabletId == 3202 ? TVector<ui32>{1} : TVector<ui32>{1, 4}) {
                        auto* id = group->AddDDiskId();
                        id->SetNodeId(env.GetNodeId(i));
                        id->SetPDiskId(pdiskIds.at(env.GetNodeId(i)));
                        id->SetDDiskSlotId(1);
                    }
                }
            }
            return prev(ev);
        });
        for (ui64 tabletId = 3201; tabletId <= 3203; ++tabletId) {
            UNIT_ASSERT_VALUES_EQUAL(env.AllocateDDiskBlockGroup(tabletId, 1).GetStatus(), NKikimrProto::OK);
            env.WaitForDDiskInfo(tabletId, 1);
        }
        NKikimrCms::TDDiskTabletListRequest request;
        request.SetSortBy(NKikimrCms::DDISK_TABLET_SORT_BY_DISK_USAGE);
        for (bool descending : {false, true}) {
            request.SetSortDescending(descending);
            request.SetOffset(0);
            request.SetLimit(0);
            const auto response = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(response.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(response.GetTotalCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(response.TabletsSize(), 3);
            UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(0).GetTabletId(), descending ? 3201 : 3202);
            UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(0).GetDiskUsage(), descending ? 1.2 : 0.4);
            UNIT_ASSERT_VALUES_EQUAL(response.GetTablets(2).GetTabletId(), 3203);
            UNIT_ASSERT(!response.GetTablets(2).HasDiskUsage());
            request.SetOffset(1);
            request.SetLimit(1);
            const auto page = env.RequestDDiskTabletList(request);
            UNIT_ASSERT_VALUES_EQUAL(page.GetTotalCount(), 3);
            UNIT_ASSERT_VALUES_EQUAL(page.TabletsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(page.GetTablets(0).SerializeAsString(), response.GetTablets(1).SerializeAsString());
        }
        request.SetGroupBy(NKikimrCms::DDISK_TABLET_GROUP_BY_DISK_USAGE);
        request.SetOffset(0);
        request.SetLimit(1);
        const auto grouped = env.RequestDDiskTabletList(request);
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetTotalCount(), 3);
        UNIT_ASSERT_VALUES_EQUAL(grouped.GroupsSize(), 3);
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetGroups(0).GetName(), "100");
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetGroups(1).GetName(), "40");
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetGroups(2).GetName(), "unknown");
        for (const auto& group : grouped.GetGroups()) {
            UNIT_ASSERT_VALUES_EQUAL(group.GetCount(), 1);
        }
        request.SetFilterGroup("40");
        const auto filtered = env.RequestDDiskTabletList(request);
        UNIT_ASSERT_VALUES_EQUAL(filtered.GetTotalCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filtered.GetTablets(0).GetTabletId(), 3202);
        UNIT_ASSERT_VALUES_EQUAL(filtered.GroupsSize(), 3);
        request.SetFilterGroup("unknown");
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskTabletList(request).GetTablets(0).GetTabletId(), 3203);
        request.ClearFilterGroup();
        request.SetGroupBy(NKikimrCms::DDISK_TABLET_GROUP_BY_DEGRADE);
        const auto healthy = env.RequestDDiskTabletList(request);
        UNIT_ASSERT_VALUES_EQUAL(healthy.GroupsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(healthy.GetGroups(0).GetName(), "0");
        UNIT_ASSERT_VALUES_EQUAL(healthy.GetGroups(0).GetCount(), 3);
        request.ClearGroupBy();

        // Losing a monitoring sample must not leave the previous usage visible.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            TFakeNodeWhiteboardService::Info.at(env.GetNodeId(1)).DDiskStateInfo.clear();
        }
        request.SetOffset(0);
        request.SetLimit(0);
        const auto missing = env.RequestDDiskTabletList(request);
        for (const auto& tablet : missing.GetTablets()) {
            UNIT_ASSERT(!tablet.HasDiskUsage());
        }
    }

    Y_UNIT_TEST(DDiskOccupancyCollectionAndValidation)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(1);
        THashMap<ui32, ui32> pdiskIds;
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            const auto& config = TFakeNodeWhiteboardService::Config.GetResponse().GetStatus(0).GetBaseConfig();
            for (const auto& pdisk : config.GetPDisk()) {
                pdiskIds.emplace(pdisk.GetNodeId(), pdisk.GetPDiskId());
            }
            for (ui32 i = 0; i < 8; ++i) {
                const auto nodeId = env.GetNodeId(i);
                auto& node = TFakeNodeWhiteboardService::Info.at(nodeId);
                node.PDiskStateInfo.at(pdiskIds.at(nodeId)).SetState(i == 3
                    ? NKikimrBlobStorage::TPDiskState::DeviceIoError : NKikimrBlobStorage::TPDiskState::Normal);
                auto& sample = node.DDiskStateInfo.emplace_back();
                sample.SetPDiskId(pdiskIds.at(nodeId));
                sample.SetDDiskSlotId(1);
                if (i < 4) {
                    sample.SetDDiskOccupancy(i == 0 ? 1.2 : 0.4);
                    sample.SetPersistentBufferOccupancy(0.2);
                } else if (i == 4) {
                    sample.SetDDiskOccupancy(std::numeric_limits<double>::quiet_NaN());
                    sample.SetPersistentBufferOccupancy(std::numeric_limits<double>::infinity());
                } else if (i == 5) {
                    sample.SetDDiskOccupancy(-0.1);
                    sample.SetPersistentBufferOccupancy(-0.1);
                } else if (i == 6) {
                    sample.SetPersistentBufferOccupancy(1.1);
                }
            }
        }
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvControllerDDiskInfoGetTabletResult) {
                auto& record = ev->Get<TEvBlobStorage::TEvControllerDDiskInfoGetTabletResult>()->Record;
                if (record.GetTabletId() == 3101) {
                    record.ClearGroups();
                    auto* group = record.AddGroups();
                    group->SetDirectBlockGroupId(1);
                    for (ui32 i = 0; i < 8; ++i) {
                        auto fill = [&](auto* id) {
                            id->SetNodeId(env.GetNodeId(i));
                            id->SetPDiskId(pdiskIds.at(env.GetNodeId(i)));
                            id->SetDDiskSlotId(1);
                        };
                        if (i != 2) {
                            fill(group->AddDDiskId());
                        }
                        if (i != 1) {
                            fill(group->AddPersistentBufferDDiskId());
                        }
                    }
                }
            }
            return prev(ev);
        });
        UNIT_ASSERT_VALUES_EQUAL(env.AllocateDDiskBlockGroup(3101, 1).GetStatus(), NKikimrProto::OK);
        env.WaitForDDiskInfo(3101, 1);
        NKikimrCms::TDDiskDiskListRequest request;
        request.SetLimit(0);
        request.SetSortBy(NKikimrCms::DDISK_DISK_SORT_BY_DDISK_OCCUPANCY);
        request.SetSortDescending(true);
        const auto response = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(response.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(response.DisksSize(), 8);
        UNIT_ASSERT_VALUES_EQUAL(response.GetDisks(0).GetDDiskOccupancy(), 1.2);
        for (const auto& disk : response.GetDisks()) {
            const ui32 nodeId = disk.GetDiskId().GetNodeId();
            UNIT_ASSERT_VALUES_EQUAL(disk.HasDDiskOccupancy(), nodeId == env.GetNodeId(0) || nodeId == env.GetNodeId(1));
            UNIT_ASSERT_VALUES_EQUAL(disk.HasPersistentBufferOccupancy(), nodeId == env.GetNodeId(0) || nodeId == env.GetNodeId(2));
            UNIT_ASSERT_VALUES_EQUAL(disk.GetAvailable(), nodeId != env.GetNodeId(3));
        }
        for (const auto sort : {NKikimrCms::DDISK_DISK_SORT_BY_DDISK_OCCUPANCY,
                                NKikimrCms::DDISK_DISK_SORT_BY_PERSISTENT_BUFFER_OCCUPANCY}) {
            for (bool descending : {false, true}) {
                auto sortedRequest = request;
                sortedRequest.SetSortBy(sort);
                sortedRequest.SetSortDescending(descending);
                const auto sorted = env.RequestDDiskDiskList(sortedRequest);
                UNIT_ASSERT_VALUES_EQUAL(sorted.GetTotalCount(), 8);
                UNIT_ASSERT_VALUES_EQUAL(sorted.DisksSize(), 8);
                const bool ddisk = sort == NKikimrCms::DDISK_DISK_SORT_BY_DDISK_OCCUPANCY;
                UNIT_ASSERT_VALUES_EQUAL(sorted.GetDisks(0).GetDiskId().GetNodeId(), env.GetNodeId(ddisk && !descending ? 1 : 0));
                UNIT_ASSERT_VALUES_EQUAL(sorted.GetDisks(1).GetDiskId().GetNodeId(), env.GetNodeId(ddisk ? (descending ? 1 : 0) : 2));
                for (ui32 i = 2; i < 8; ++i) {
                    const auto& disk = sorted.GetDisks(i);
                    UNIT_ASSERT(!(ddisk ? disk.HasDDiskOccupancy() : disk.HasPersistentBufferOccupancy()));
                }
                sortedRequest.SetOffset(1);
                sortedRequest.SetLimit(2);
                const auto page = env.RequestDDiskDiskList(sortedRequest);
                UNIT_ASSERT_VALUES_EQUAL(page.GetTotalCount(), 8);
                UNIT_ASSERT_VALUES_EQUAL(page.DisksSize(), 2);
                for (ui32 i = 0; i < 2; ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(page.GetDisks(i).SerializeAsString(), sorted.GetDisks(i + 1).SerializeAsString());
                }
            }
        }
        // Each collection builds a new snapshot: absent whiteboard samples must vanish.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            for (ui32 i = 0; i < 8; ++i) {
                TFakeNodeWhiteboardService::Info.at(env.GetNodeId(i)).DDiskStateInfo.clear();
            }
        }
        const auto empty = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(empty.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(empty.DisksSize(), 8);
        for (const auto& disk : empty.GetDisks()) {
            UNIT_ASSERT(!disk.HasDDiskOccupancy());
            UNIT_ASSERT(!disk.HasPersistentBufferOccupancy());
        }
    }

    Y_UNIT_TEST(DDiskConfiguredInventoryAndFilters)
    {
        TCmsTestEnv env(8);
        NKikimrCms::TDDiskDiskListRequest request;
        request.SetInventory(true);
        request.SetLimit(0);
        request.SetIncludeTabletIds(false);
        const auto oldController = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(oldController.GetStatus().GetCode(), NKikimrCms::TStatus::ERROR_TEMP);
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
            config.SetHasDDiskPools(false);
        }
        const auto ordinary = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(ordinary.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(ordinary.GetTotalCount(), 0);

        const auto first = env.PDiskId(0, 0);
        const auto second = env.PDiskId(1, 0);
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
            config.SetHasDDiskPools(true);
            auto addSlot = [&](bool ddisk, const TPDiskID& pdisk, ui32 slotId) {
                auto* group = config.AddGroup();
                group->SetIsProxyGroup(true); // storage identity only, independent of mock VDisks
                group->SetDDisk(ddisk);
                group->SetStoragePoolName("typed-inventory");
                auto* slot = group->AddVSlotId();
                slot->SetNodeId(pdisk.NodeId);
                slot->SetPDiskId(pdisk.DiskId);
                slot->SetVSlotId(slotId);
            };
            addSlot(true, first, 1000);
            addSlot(true, second, 1001);
            addSlot(false, first, 1002);
            auto& info = TFakeNodeWhiteboardService::Info.at(first.NodeId);
            info.PDiskStateInfo.at(first.DiskId).SetState(NKikimrBlobStorage::TPDiskState::Normal);
            auto& sample = info.DDiskStateInfo.emplace_back();
            sample.SetPDiskId(first.DiskId);
            sample.SetDDiskSlotId(1000);
            sample.SetDDiskStatus(NKikimrWhiteboard::TDDiskStateInfo::Ready);
            sample.SetPersistentBufferStatus(NKikimrWhiteboard::TDDiskStateInfo::Broken);
            sample.SetPersistentBufferStatusReason("buffer failure");
            sample.SetAllocatedSize(100);
            sample.SetAvailableSize(200);
            sample.SetTotalSize(300);
            TFakeNodeWhiteboardService::Info.at(second.NodeId).PDiskStateInfo.at(second.DiskId)
                .SetState(NKikimrBlobStorage::TPDiskState::DeviceIoError);
        }
        const auto inventory = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(inventory.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(inventory.GetUnfilteredCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(inventory.DisksSize(), 2);
        const auto& healthyPDisk = inventory.GetDisks(0);
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetDiskId().GetDDiskSlotId(), 1000);
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetStoragePoolName(), "typed-inventory");
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetDDiskTabletCount(), 0);
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetPersistentBufferTabletCount(), 0);
        UNIT_ASSERT(healthyPDisk.GetAvailable());
        UNIT_ASSERT(healthyPDisk.GetDDiskStatus() == NKikimrWhiteboard::TDDiskStateInfo::Ready);
        UNIT_ASSERT(healthyPDisk.GetPersistentBufferStatus() == NKikimrWhiteboard::TDDiskStateInfo::Broken);
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetPersistentBufferStatusReason(), "buffer failure");
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetTotalSize(), 300);
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetAvailableSize(), 200);
        UNIT_ASSERT_VALUES_EQUAL(healthyPDisk.GetAllocatedSize(), 100);
        UNIT_ASSERT_VALUES_EQUAL(inventory.GetDisks(1).GetDDiskStatusReason(), "DeviceIoError");
        UNIT_ASSERT_VALUES_EQUAL(inventory.GetDisks(1).GetPersistentBufferStatusReason(), "DeviceIoError");
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskDiskList().GetTotalCount(), 0);

        request.SetGroupBy(NKikimrCms::DDISK_DISK_GROUP_BY_STATE);
        request.SetGroupsOnly(true);
        request.SetOnlyProblems(true);
        request.SetOffset(1);
        request.SetLimit(1);
        const auto grouped = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetTotalCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(grouped.GroupsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetGroups(0).GetName(), "DeviceIoError");
        UNIT_ASSERT_VALUES_EQUAL(grouped.GetGroups(1).GetName(), "Normal");
        UNIT_ASSERT_VALUES_EQUAL(grouped.DisksSize(), 0);

        request.SetGroupsOnly(false);
        request.SetOffset(0);
        request.SetFilterGroup("Normal");
        const auto expanded = env.RequestDDiskDiskList(request);
        UNIT_ASSERT_VALUES_EQUAL(expanded.GetUnfilteredCount(), 2);
        UNIT_ASSERT_VALUES_EQUAL(expanded.GetTotalCount(), 1);
        UNIT_ASSERT_VALUES_EQUAL(expanded.GetDisks(0).GetDiskId().GetNodeId(), first.NodeId);

        request.ClearFilterGroup();
        request.SetNodeId(first.NodeId);
        request.SetPDiskId(second.DiskId);
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskDiskList(request).GetTotalCount(), 0);
        request.SetPDiskId(first.DiskId);
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskDiskList(request).GetTotalCount(), 1);
        request.SetTabletId(1); // inventory narrowed to an unknown exact tablet
        UNIT_ASSERT_VALUES_EQUAL(env.RequestDDiskDiskList(request).GetTotalCount(), 0);
    }

    Y_UNIT_TEST(DDiskDiskListAggregationFilterSortAndPage)
    {
        TCmsTestEnv env(8);
        env.ConfigureDDiskPool(4);

        const ui64 tabletId1 = 3001;
        const auto a1 = env.AllocateDDiskBlockGroup(tabletId1, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(a1.GetStatus(), NKikimrProto::OK, a1.ShortDebugString());
        const auto info1 = env.WaitForDDiskInfo(tabletId1, 1);
        UNIT_ASSERT_VALUES_EQUAL(info1.GroupsSize(), 1);

        const ui64 tabletId2 = 3002;
        const auto a2 = env.AllocateDDiskBlockGroup(tabletId2, 1);
        UNIT_ASSERT_VALUES_EQUAL_C(a2.GetStatus(), NKikimrProto::OK, a2.ShortDebugString());
        const auto info2 = env.WaitForDDiskInfo(tabletId2, 1);
        UNIT_ASSERT_VALUES_EQUAL(info2.GroupsSize(), 1);

        // Expected disk usage derived directly from the BS Controller snapshots.
        THashSet<TString> expectedDiskKeys;
        auto collectKeys = [&](const NKikimrBlobStorage::TEvControllerDDiskInfoGetTabletResult &info) {
            for (const auto &group : info.GetGroups()) {
                for (const auto &id : group.GetDDiskId()) {
                    expectedDiskKeys.insert(TStringBuilder() << id.GetNodeId() << ":" << id.GetPDiskId() << ":" << id.GetDDiskSlotId());
                }
                for (const auto &id : group.GetPersistentBufferDDiskId()) {
                    expectedDiskKeys.insert(TStringBuilder() << id.GetNodeId() << ":" << id.GetPDiskId() << ":" << id.GetDDiskSlotId());
                }
            }
        };
        collectKeys(info1);
        collectKeys(info2);
        UNIT_ASSERT(!expectedDiskKeys.empty());

        // No filter, no paging: total count matches the number of distinct disks used.
        NKikimrCms::TDDiskDiskListResponse full;
        {
            NKikimrCms::TDDiskDiskListRequest request;
            request.SetLimit(0);
            full = env.RequestDDiskDiskList(request);
            UNIT_ASSERT_VALUES_EQUAL(full.GetStatus().GetCode(), NKikimrCms::TStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(full.GetTotalCount(), expectedDiskKeys.size());
            UNIT_ASSERT_VALUES_EQUAL(static_cast<size_t>(full.DisksSize()), expectedDiskKeys.size());

            THashSet<TString> actualDiskKeys;
            for (const auto &disk : full.GetDisks()) {
                actualDiskKeys.insert(TStringBuilder() << disk.GetDiskId().GetNodeId() << ":"
                    << disk.GetDiskId().GetPDiskId() << ":" << disk.GetDiskId().GetDDiskSlotId());
                // No cluster info is available for these disks in this environment,
                // so they must be conservatively reported as available.
                UNIT_ASSERT(disk.GetAvailable());
            }
            UNIT_ASSERT_VALUES_EQUAL(actualDiskKeys, expectedDiskKeys);

            // Results must be sorted ascending by (NodeId, PDiskId, DDiskSlotId) by default.
            for (size_t i = 1; i < static_cast<size_t>(full.DisksSize()); ++i) {
                const auto &prev = full.GetDisks(i - 1).GetDiskId();
                const auto &cur = full.GetDisks(i).GetDiskId();
                const auto prevKey = std::make_tuple(prev.GetNodeId(), prev.GetPDiskId(), prev.GetDDiskSlotId());
                const auto curKey = std::make_tuple(cur.GetNodeId(), cur.GetPDiskId(), cur.GetDDiskSlotId());
                UNIT_ASSERT(prevKey < curKey);
            }
        }

        // Counts match the distinct legacy lists; compact responses omit those lists.
        {
            NKikimrCms::TDDiskDiskListRequest request;
            request.SetLimit(0);
            request.SetIncludeTabletIds(false);
            const auto compact = env.RequestDDiskDiskList(request);
            UNIT_ASSERT_VALUES_EQUAL(compact.GetTotalCount(), full.GetTotalCount());
            UNIT_ASSERT_VALUES_EQUAL(compact.DisksSize(), full.DisksSize());
            for (size_t i = 0; i < full.DisksSize(); ++i) {
                const auto& legacy = full.GetDisks(i);
                const auto& disk = compact.GetDisks(i);
                UNIT_ASSERT_VALUES_EQUAL(legacy.GetDDiskTabletCount(), legacy.DDiskTabletIdsSize());
                UNIT_ASSERT_VALUES_EQUAL(legacy.GetPersistentBufferTabletCount(), legacy.PersistentBufferTabletIdsSize());
                UNIT_ASSERT_VALUES_EQUAL(disk.GetDDiskTabletCount(), legacy.GetDDiskTabletCount());
                UNIT_ASSERT_VALUES_EQUAL(disk.GetPersistentBufferTabletCount(), legacy.GetPersistentBufferTabletCount());
                UNIT_ASSERT_VALUES_EQUAL(disk.DDiskTabletIdsSize(), 0);
                UNIT_ASSERT_VALUES_EQUAL(disk.PersistentBufferTabletIdsSize(), 0);
            }
        }

        // Filter by tablet id: only disks used by tabletId1 must be returned.
        {
            NKikimrCms::TDDiskDiskListRequest request;
            request.SetFilterTabletId(ToString(tabletId1));
            request.SetLimit(0);
            const auto resp = env.RequestDDiskDiskList(request);
            for (const auto &disk : resp.GetDisks()) {
                bool foundInDDisk = false;
                for (auto id : disk.GetDDiskTabletIds()) {
                    foundInDDisk = foundInDDisk || (id == tabletId1);
                }
                bool foundInBuffer = false;
                for (auto id : disk.GetPersistentBufferTabletIds()) {
                    foundInBuffer = foundInBuffer || (id == tabletId1);
                }
                UNIT_ASSERT(foundInDDisk || foundInBuffer);
            }
            UNIT_ASSERT(resp.DisksSize() > 0);
        }

        // Filter by disk id substring: pick the first disk's key from the full list.
        {
            UNIT_ASSERT(full.DisksSize() > 0);
            const auto &sample = full.GetDisks(0).GetDiskId();
            const TString key = TStringBuilder() << sample.GetNodeId() << ":" << sample.GetPDiskId() << ":" << sample.GetDDiskSlotId();

            NKikimrCms::TDDiskDiskListRequest request;
            request.SetFilterDiskId(key);
            const auto resp = env.RequestDDiskDiskList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTotalCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.DisksSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetDisks(0).GetDiskId().GetNodeId(), sample.GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(resp.GetDisks(0).GetDiskId().GetPDiskId(), sample.GetPDiskId());
            UNIT_ASSERT_VALUES_EQUAL(resp.GetDisks(0).GetDiskId().GetDDiskSlotId(), sample.GetDDiskSlotId());
        }

        // Sort descending must return the exact reverse of the ascending order.
        {
            NKikimrCms::TDDiskDiskListRequest request;
            request.SetSortDescending(true);
            request.SetLimit(0);
            const auto resp = env.RequestDDiskDiskList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.DisksSize(), full.DisksSize());
            for (size_t i = 0; i < static_cast<size_t>(resp.DisksSize()); ++i) {
                const auto &a = resp.GetDisks(i).GetDiskId();
                const auto &b = full.GetDisks(full.DisksSize() - 1 - i).GetDiskId();
                UNIT_ASSERT_VALUES_EQUAL(a.GetNodeId(), b.GetNodeId());
                UNIT_ASSERT_VALUES_EQUAL(a.GetPDiskId(), b.GetPDiskId());
                UNIT_ASSERT_VALUES_EQUAL(a.GetDDiskSlotId(), b.GetDDiskSlotId());
            }
        }

        // Paging reconstructs the full ascending list.
        {
            NKikimrCms::TDDiskDiskListRequest request;
            request.SetLimit(1);
            request.SetOffset(0);
            const auto page1 = env.RequestDDiskDiskList(request);
            UNIT_ASSERT_VALUES_EQUAL(page1.GetTotalCount(), full.GetTotalCount());
            UNIT_ASSERT_VALUES_EQUAL(page1.DisksSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(page1.GetDisks(0).GetDiskId().GetNodeId(), full.GetDisks(0).GetDiskId().GetNodeId());
            UNIT_ASSERT_VALUES_EQUAL(page1.GetDisks(0).GetDiskId().GetPDiskId(), full.GetDisks(0).GetDiskId().GetPDiskId());
            UNIT_ASSERT_VALUES_EQUAL(page1.GetDisks(0).GetDiskId().GetDDiskSlotId(), full.GetDisks(0).GetDiskId().GetDDiskSlotId());
        }

        // OnlyProblems: no known unavailable disks, so the result must be empty.
        {
            NKikimrCms::TDDiskDiskListRequest request;
            request.SetOnlyProblems(true);
            const auto resp = env.RequestDDiskDiskList(request);
            UNIT_ASSERT_VALUES_EQUAL(resp.GetTotalCount(), 0);
            UNIT_ASSERT_VALUES_EQUAL(resp.DisksSize(), 0);
        }
    }

    Y_UNIT_TEST(StateRequest)
    {
        TCmsTestEnv env(8);
        auto before = env.GetCurrentTime();
        auto state = env.RequestState();

        auto after = env.GetCurrentTime();
        UNIT_ASSERT_VALUES_EQUAL(state.HostsSize(), 8);
        UNIT_ASSERT(state.GetTimestamp() >= before.GetValue()
                    && state.GetTimestamp() <= after.GetValue());
        for (const auto &host : state.GetHosts()) {
            UNIT_ASSERT_VALUES_EQUAL(host.GetName(), "::1");
            UNIT_ASSERT_VALUES_EQUAL(host.GetState(), UP);
            UNIT_ASSERT(host.GetTimestamp() >= before.GetValue()
                        && host.GetTimestamp() <= after.GetValue());

            UNIT_ASSERT_VALUES_EQUAL(host.ServicesSize(), 1);
            const auto &service = host.GetServices(0);
            UNIT_ASSERT_VALUES_EQUAL(service.GetName(), "storage");
            UNIT_ASSERT_VALUES_EQUAL(service.GetState(), UP);
            UNIT_ASSERT_VALUES_EQUAL(service.GetVersion(), ToString(GetProgramSvnRevision()));
            UNIT_ASSERT(service.GetTimestamp() >= before.GetValue()
                        && service.GetTimestamp() <= after.GetValue());

            UNIT_ASSERT_VALUES_EQUAL(host.DevicesSize(), 5);
            int pdisks = 1;
            int vdisks = 4;
            for (size_t i = 0; i < host.DevicesSize(); ++i) {
                const auto &device = host.GetDevices(i);
                UNIT_ASSERT_VALUES_EQUAL(device.GetState(), UP);
                UNIT_ASSERT(device.GetTimestamp() >= before.GetValue()
                            && device.GetTimestamp() <= after.GetValue());

                if (device.GetName().StartsWith("vdisk-"))
                    --vdisks;
                else if (device.GetName().StartsWith("pdisk-"))
                    --pdisks;
                else
                    UNIT_FAIL("bad device name");
            }
            UNIT_ASSERT(!vdisks && !pdisks);
        }
    }

    Y_UNIT_TEST(StateRequestNode)
    {
        TCmsTestEnv env(8, TNodeTenantsMap{{1, {"user0"}}});

        THashMap<ui32, TString> nodeIdxToServiceName = {
            {0, "storage"},
            {1, "dynnode"},
        };

        for (const auto& [nodeIdx, serviceName] : nodeIdxToServiceName) {
            NKikimrCms::TClusterStateRequest request;
            request.AddHosts(ToString(env.GetNodeId(nodeIdx)));

            auto state = env.RequestState(request);
            UNIT_ASSERT_VALUES_EQUAL(state.HostsSize(), 1);
            const auto &host = state.GetHosts(0);
            UNIT_ASSERT_VALUES_EQUAL(host.GetName(), "::1");
            UNIT_ASSERT_VALUES_EQUAL(host.GetState(), UP);
            UNIT_ASSERT_VALUES_EQUAL(host.ServicesSize(), 1);
            const auto &service = host.GetServices(0);
            UNIT_ASSERT_VALUES_EQUAL(service.GetName(), serviceName);
            UNIT_ASSERT_VALUES_EQUAL(service.GetState(), UP);
            UNIT_ASSERT_VALUES_EQUAL(service.GetVersion(), ToString(GetProgramSvnRevision()));
        }
    }

    Y_UNIT_TEST(StateRequestUnknownNode)
    {
        TCmsTestEnv env(8);

        NKikimrCms::TClusterStateRequest request;
        request.AddHosts("0");
        env.RequestState(request, TStatus::NO_SUCH_HOST);
    }

    Y_UNIT_TEST(StateRequestUnknownMultipleNodes)
    {
        TCmsTestEnv env(8);

        NKikimrCms::TClusterStateRequest request;
        request.AddHosts(FQDNHostName() + ".com");
        env.RequestState(request, TStatus::NO_SUCH_HOST);
    }

    Y_UNIT_TEST(RequestRestartServicesOk)
    {
        TCmsTestEnv env(8);

        auto rec = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec.PermissionsSize(), 1);

        const auto &action1 = rec.GetPermissions(0).GetAction();
        UNIT_ASSERT_VALUES_EQUAL(action1.GetType(), TAction::RESTART_SERVICES);
        UNIT_ASSERT_VALUES_EQUAL(action1.GetHost(), ToString(env.GetNodeId(0)));
        UNIT_ASSERT_VALUES_EQUAL(action1.ServicesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(action1.GetServices(0), "storage");
        UNIT_ASSERT_VALUES_EQUAL(action1.GetDuration(), 60000000);
    }

    Y_UNIT_TEST(RequestRestartServicesReject)
    {
        TCmsTestEnv env(8);

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
    }

    void TestRequestRestartServicesPartial(TErasureType::EErasureSpecies erasure)
    {
        TTestEnvOpts opts(TBlobStorageGroupType(erasure).BlobSubgroupSize());
        opts.BlockErasure = erasure;
        TCmsTestEnv env(opts);

        auto rec = env.CheckPermissionRequest
            ("user", true, false, false, true, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec.PermissionsSize(), 1);

        const auto &action1 = rec.GetPermissions(0).GetAction();
        UNIT_ASSERT_VALUES_EQUAL(action1.GetType(), TAction::RESTART_SERVICES);
        UNIT_ASSERT(action1.GetHost() == ToString(env.GetNodeId(0))
                    || action1.GetHost() == ToString(env.GetNodeId(1)));
        UNIT_ASSERT_VALUES_EQUAL(action1.ServicesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(action1.GetServices(0), "storage");
        UNIT_ASSERT_VALUES_EQUAL(action1.GetDuration(), 60000000);
    }

    Y_UNIT_TEST(RequestRestartServicesPartial)
    {
        TestRequestRestartServicesPartial(TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(RequestRestartServicesPartialBlock82)
    {
        TestRequestRestartServicesPartial(TErasureType::Erasure8Plus2Block);
    }

    Y_UNIT_TEST(RequestRestartServicesRejectSecond)
    {
        TCmsTestEnv env(8);

        auto allowed = env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));

        auto denied = env.CheckPermissionRequest("other-user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus().GetReason(),
            TStringBuilder() << "Cannot lock node '" << env.GetNodeId(0)
                << "': node state: 'Locked' (permission " << allowed.GetPermissions(0).GetId() << " owned by user)");
    }

    Y_UNIT_TEST(RequestRestartServicesWrongHost)
    {
        TCmsTestEnv env(8);

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::NO_SUCH_HOST,
                                   MakeAction(TAction::RESTART_SERVICES, "host", 60000000, "storage"));
    }

    Y_UNIT_TEST(RequestRestartServicesMultipleNodes)
    {
        TCmsTestEnv env(8);

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, "::1", 60000000, "storage"));
    }

    Y_UNIT_TEST(RequestRestartServicesNoUser)
    {
        TCmsTestEnv env(8);

        env.CheckPermissionRequest("", false, false, false, true, TStatus::WRONG_REQUEST,
                                   MakeAction(TAction::RESTART_SERVICES, "::1", 60000000, "storage"));
    }

    Y_UNIT_TEST(RequestRestartServicesDryRun)
    {
        TCmsTestEnv env(8);

        auto rec1 = env.CheckPermissionRequest
            ("user", false, true, false, true, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rec1.GetPermissions(0).GetId(), "");

        auto rec2 = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
    }

    Y_UNIT_TEST(ManagePermissions)
    {
        TCmsTestEnv env(8);

        auto rec1 = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);

        TString id = rec1.GetPermissions(0).GetId();
        ui64 deadline = rec1.GetPermissions(0).GetDeadline();

        // Get by ID.
        auto rec2 = env.CheckGetPermission("user", id);
        UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rec2.GetPermissions(0).GetId(), id);
        UNIT_ASSERT_VALUES_EQUAL(rec2.GetPermissions(0).GetDeadline(), deadline);
        const auto &action = rec2.GetPermissions(0).GetAction();
        UNIT_ASSERT_VALUES_EQUAL(action.GetType(), TAction::RESTART_SERVICES);
        UNIT_ASSERT_VALUES_EQUAL(action.GetHost(), ToString(env.GetNodeId(0)));
        UNIT_ASSERT_VALUES_EQUAL(action.ServicesSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(action.GetServices(0), "storage");
        UNIT_ASSERT_VALUES_EQUAL(action.GetDuration(), 60000000);

        // List all.
        env.CheckListPermissions("user", 1);
        env.CheckListPermissions("user2", 0);

        // Done with permission.
        env.CheckDonePermission("user", id);

        // List all expecting empty list.
        env.CheckListPermissions("user", 0);

        // Get permission again.
        auto rec3 = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec3.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(rec3.GetPermissions(0).GetId(), id);

        id = rec3.GetPermissions(0).GetId();

        // Reject permission.
        env.CheckRejectPermission("user", id);

        // List all expecting empty list.
        env.CheckListPermissions("user", 0);

        // Get permission again.
        auto rec4 = env.CheckPermissionRequest
            ("user", false, false, false, false, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rec4.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_UNEQUAL(rec4.GetPermissions(0).GetId(), id);

        id = rec4.GetPermissions(0).GetId();

        // Done with permission dry run.
        env.CheckDonePermission("user", id, true);

        // Reject permission dry run.
        env.CheckRejectPermission("user", id, true);

        // Get unmodified permission.
        auto rec5 = env.CheckGetPermission("user", id, true);
        UNIT_ASSERT_VALUES_EQUAL(rec5.PermissionsSize(), 1);
    }

    Y_UNIT_TEST(ManagePermissionWrongRequest)
    {
        TCmsTestEnv env(8);

        auto rec1 = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        TString id = rec1.GetPermissions(0).GetId();

        // No user.
        env.CheckGetPermission("", id, false, TStatus::WRONG_REQUEST);

        // Wrong owner for GET.
        env.CheckGetPermission("user2", id, false, TStatus::WRONG_REQUEST);

        // Wrong owner for DONE.
        env.CheckDonePermission("user2", id, false, TStatus::WRONG_REQUEST);

        // Wrong owner for REJECT.
        env.CheckRejectPermission("user2", id, false, TStatus::WRONG_REQUEST);

        // Wrong ID for GET.
        env.CheckGetPermission("user", id + "-bad", false, TStatus::WRONG_REQUEST);

        // Wrong ID for DONE.
        env.CheckDonePermission("user", id + "-bad", false, TStatus::WRONG_REQUEST);

        // Wrong ID for REJECT.
        env.CheckRejectPermission("user", id + "-bad", false, TStatus::WRONG_REQUEST);
    }

    void TestRequestReplaceDevices(TErasureType::EErasureSpecies erasure)
    {
        TTestEnvOpts opts(TBlobStorageGroupType(erasure).BlobSubgroupSize());
        opts.BlockErasure = erasure;
        TCmsTestEnv env(opts);

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::NO_SUCH_DEVICE,
                                   MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, "/dev/bad/device/path"));

        auto rec1 = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)));
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);
        auto id1 = rec1.GetPermissions(0).GetId();

        // Disallow conflicting PDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(1)));

        // Disallow locked PDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)));

        // Disallow VDisk on locked PDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, "vdisk-1-1-0-0-0"));

        // Disallow conflicting VDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, "vdisk-1-1-0-1-0"));

        // Unlock PDisk.
        env.CheckDonePermission("user", id1);

        // Lock VDisks.
        auto rec2 = env.CheckPermissionRequest
            ("user", false, false, false, true, TStatus::ALLOW,
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000,
                        "vdisk-0-1-0-0-0", "vdisk-1-1-0-1-0", "vdisk-2-1-0-2-0"));
        UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
        id1 = rec2.GetPermissions(0).GetId();

        // Disallow conflicting VDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, "vdisk-1-1-0-3-0"));

        // Disallow locked VDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, "vdisk-1-1-0-1-0"));

        // Disallow conflicting PDisk.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)));

        // Lock VDisks.
        auto rec3 = env.CheckPermissionRequest
            ("user", false, false, false,  true, TStatus::ALLOW,
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, "vdisk-3-1-0-1-0"));
        UNIT_ASSERT_VALUES_EQUAL(rec3.PermissionsSize(), 1);
        auto id2 = rec3.GetPermissions(0).GetId();

        // Unlock VDisks.
        env.CheckDonePermission("user", false, TStatus::OK, id1, id2);

        // Impossible action.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000,
                                              env.PDiskName(0), env.PDiskName(1)));

        // Impossible action.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000,
                                              env.PDiskName(0), "vdisk-3-1-0-1-0"));

        // Impossible action.
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::DISALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000,
                                              "vdisk-3-1-0-1-0", "vdisk-3-1-0-5-0"));
    }

    Y_UNIT_TEST(RequestReplaceDevices)
    {
        TestRequestReplaceDevices(TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(RequestReplaceDevicesBlock82)
    {
        TestRequestReplaceDevices(TErasureType::Erasure8Plus2Block);
    }

    Y_UNIT_TEST(RequestReplaceDevicePDisk)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::NO_SUCH_DEVICE,
                                   MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, "/dev/bad/device/path"));

        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user", false, false, false),
                    MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0, 1))
                ),
            TStatus::ALLOW
        );
    }

    Y_UNIT_TEST(RequestReplaceDevicePDiskByPath)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        auto pdiskId = env.PDiskId(0, 0);

        TString pdiskPath = "/" + std::to_string(pdiskId.NodeId) + "/pdisk-" + std::to_string(pdiskId.DiskId) + ".data";

        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user", false, false, false),
                    MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, pdiskPath)
                ),
            TStatus::ALLOW
        );
    }

    Y_UNIT_TEST(RequestReplaceDeviceTwiceWithNoVDisks)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        auto pdiskId = env.PDiskId(0, 0);

        TString pdiskPath = "/" + std::to_string(pdiskId.NodeId) + "/pdisk-" + std::to_string(pdiskId.DiskId) + ".data";

        auto& node = TFakeNodeWhiteboardService::Info[env.GetNodeId(0)];
        node.VDisksMoved = true;
        node.VDiskStateInfo.clear();
        env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);

        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user", false, false, false),
                    MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, pdiskPath)
                ),
            TStatus::ALLOW
        );

        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user", false, false, false),
                    MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, pdiskPath)
                ),
            TStatus::DISALLOW_TEMP
        );
    }

    Y_UNIT_TEST(ManualRequestApproval)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        // Disconnect 3 nodes, in this case locking is not allowed
        for (ui32 i = 0; i < 3; i++) {
            auto& node = TFakeNodeWhiteboardService::Info[env.GetNodeId(i)];
            node.Connected = false;
        }
        env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);

        auto req = MakePermissionRequest(
            TRequestOptions("user", false, false, true),
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000)
        );
        req->Record.SetAvailabilityMode(NKikimrCms::EAvailabilityMode::MODE_MAX_AVAILABILITY);

        // Request that cannot be fulfilled
        auto rec1 = env.CheckPermissionRequest(req, TStatus::DISALLOW_TEMP);

        auto rid1 = rec1.GetRequestId();

        // Manual approval
        auto approveResp = env.CheckApproveRequest("user", rid1, false, TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(approveResp.ManuallyApprovedPermissionsSize(), 1);

        // Check that request is now allowed
        env.CheckRequest("user", rid1, false, TStatus::ALLOW);

        TString permissionId = approveResp.GetManuallyApprovedPermissions(0).GetId();
        auto rec2 = env.CheckGetPermission("user", permissionId);
        UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rec2.GetPermissions(0).GetId(), permissionId);

        {
            // Request cannot be fulfilled, since node 0 is locked by previously approved request
            auto req = MakePermissionRequest(
                TRequestOptions("user", false, false, true),
                MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000)
            );
            req->Record.SetAvailabilityMode(NKikimrCms::EAvailabilityMode::MODE_MAX_AVAILABILITY);

            env.CheckPermissionRequest(req, TStatus::DISALLOW_TEMP);
        }

        env.AdvanceCurrentTime(TDuration::Minutes(30));

        {
            // This will trigger CMS cleanup.
            env.CheckPermissionRequest(MakePermissionRequest(
                TRequestOptions("user", false, false, true),
                MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000)
            ), TStatus::DISALLOW_TEMP);

            auto list = env.CheckListRequests("user", 2);
            auto reqs = list.GetRequests();
            for (const auto& req : reqs) {
                UNIT_ASSERT_VALUES_UNEQUAL(req.GetRequestId(), "user-r-1");
            }

            // Check that manually approved permission was cleaned up
            env.CheckGetPermission("user", permissionId, false, TStatus::WRONG_REQUEST);
        }
    }

    Y_UNIT_TEST(ManualRequestApprovalLockingAllNodes)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        auto& node = TFakeNodeWhiteboardService::Info[env.GetNodeId(0)];
        node.Connected = false;
        env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);

        for (ui32 i = 0; i < 8; i++) {
            auto req = MakePermissionRequest(
                TRequestOptions("user", false, false, true),
                MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(i), 60000000)
            );
            req->Record.SetAvailabilityMode(NKikimrCms::EAvailabilityMode::MODE_MAX_AVAILABILITY);

            // Request that cannot be fulfilled
            auto rec1 = env.CheckPermissionRequest(req, TStatus::DISALLOW_TEMP);

            auto rid1 = rec1.GetRequestId();

            // Manual approval
            auto approveResp = env.CheckApproveRequest("user", rid1, false, TStatus::OK);
            UNIT_ASSERT_VALUES_EQUAL(approveResp.ManuallyApprovedPermissionsSize(), 1);
            TString permissionId = approveResp.GetManuallyApprovedPermissions(0).GetId();
            auto rec2 = env.CheckGetPermission("user", permissionId);
            UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rec2.GetPermissions(0).GetId(), permissionId);
        }
    }

    Y_UNIT_TEST(ManualRequestApprovalWithPartialAlreadyApproved)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        auto req = MakePermissionRequest(
            TRequestOptions("user", true, false, true),
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000),
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000),
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(2), 60000000)
        );

        req->Record.SetAvailabilityMode(NKikimrCms::EAvailabilityMode::MODE_MAX_AVAILABILITY);

        auto rec1 = env.CheckPermissionRequest(req, TStatus::ALLOW_PARTIAL);
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);
        auto rec2 = env.CheckGetPermission("user", rec1.GetPermissions(0).GetId());
        UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rec2.GetPermissions(0).GetId(), rec1.GetPermissions(0).GetId());

        auto rid1 = rec1.GetRequestId();

        // Manual approval
        auto approveResp = env.CheckApproveRequest("user", rid1, false, TStatus::OK);
        UNIT_ASSERT_VALUES_EQUAL(approveResp.ManuallyApprovedPermissionsSize(), 2);
        for (const auto& permission : approveResp.GetManuallyApprovedPermissions()) {
            auto permissionId = permission.GetId();
            auto rec3 = env.CheckGetPermission("user", permissionId);
            UNIT_ASSERT_VALUES_EQUAL(rec3.PermissionsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rec3.GetPermissions(0).GetId(), permissionId);
        }

        // Check that request is now allowed
        env.CheckRequest("user", rid1, false, TStatus::ALLOW);
    }

    Y_UNIT_TEST(ManualRequestApprovalAlreadyLockedNode)
    {
        auto opts = TTestEnvOpts(8, 8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        auto req = MakePermissionRequest(
            TRequestOptions("user", true, false, true),
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000)
        );
        req->Record.SetAvailabilityMode(NKikimrCms::EAvailabilityMode::MODE_MAX_AVAILABILITY);

        env.CheckPermissionRequest(req, TStatus::ALLOW);

        auto req2 = MakePermissionRequest(
            TRequestOptions("user", true, false, true),
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000)
        );
        req2->Record.SetAvailabilityMode(NKikimrCms::EAvailabilityMode::MODE_MAX_AVAILABILITY);
        auto rec2 = env.CheckPermissionRequest(req2, TStatus::DISALLOW_TEMP);
        auto rid2 = rec2.GetRequestId();

        // Manual approval should fail since node 0 is already locked
        env.CheckApproveRequest("user", rid2, false, TStatus::WRONG_REQUEST);
    }

    Y_UNIT_TEST(RequestReplacePDiskDoesntBreakGroup)
    {
        auto opts = TTestEnvOpts(8, 2).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        {
            auto pdiskId = env.PDiskId(0, 0);

            TString pdiskPath = "/" + std::to_string(pdiskId.NodeId) + "/pdisk-" + std::to_string(pdiskId.DiskId) + ".data";

            env.CheckPermissionRequest(
                MakePermissionRequest(TRequestOptions("user", false, false, false),
                        MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, pdiskPath)
                    ),
                TStatus::ALLOW
            );
        }

        {
            auto pdiskId = env.PDiskId(1, 0);

            TString pdiskPath = "/" + std::to_string(pdiskId.NodeId) + "/pdisk-" + std::to_string(pdiskId.DiskId) + ".data";

            env.CheckPermissionRequest(
                MakePermissionRequest(TRequestOptions("user", false, false, false),
                        MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, pdiskPath)
                    ),
                TStatus::DISALLOW_TEMP
            );
        }
    }

    Y_UNIT_TEST(RequestReplacePDiskConsecutiveWithDone)
    {
        auto opts = TTestEnvOpts(8, 2).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);

        for (ui32 i = 0; i < 8; ++i) {
            auto pdiskId = env.PDiskId(i, 0);

            TString pdiskPath = "/" + std::to_string(pdiskId.NodeId) + "/pdisk-" + std::to_string(pdiskId.DiskId) + ".data";

            auto rec = env.CheckPermissionRequest(
                MakePermissionRequest(TRequestOptions("user", false, false, false),
                        MakeAction(TAction::REPLACE_DEVICES, "::1", 60000000, pdiskPath)
                    ),
                TStatus::ALLOW
            );

            auto pid = rec.GetPermissions(0).GetId();

            env.CheckDonePermission("user", pid);
        }
    }

    Y_UNIT_TEST(RequestReplaceManyDevicesOnOneNode)
    {
        TCmsTestEnv env(16, 3);
        NKikimrCms::TCmsConfig config;
        config.MutableClusterLimits()->SetDisabledNodesLimit(3);
        config.MutableClusterLimits()->SetDisabledNodesRatioLimit(0);
        env.SetCmsConfig(config);

        auto rec1 = env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                               MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0),
                                                          60000000, env.PDiskName(0, 0),
                                                          env.PDiskName(0, 1), env.PDiskName(0, 2)));
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);

        auto rec2 = env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                               MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(9),
                                                          60000000));
        UNIT_ASSERT_VALUES_EQUAL(rec2.PermissionsSize(), 1);
    }

    Y_UNIT_TEST(RequestReplaceBrokenDevices)
    {
        TCmsTestEnv env(8);

        // PDisk-0 on node-0 is down.
        auto &node = TFakeNodeWhiteboardService::Info[env.GetNodeId(0)];
        node.PDiskStateInfo[env.PDiskId(0).DiskId].SetState(NKikimrBlobStorage::TPDiskState::Initial);

        // OK to restart broken PDisk.
        env.CheckPermissionRequest("user", false, true, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)));

        // Not OK to replace PDisk from damaged group.
        env.CheckPermissionRequest("user", false, true, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(1)));
    }

    Y_UNIT_TEST(ManageRequestsWrong)
    {
        TCmsTestEnv env(8);

        auto res1 = env.ExtractPermissions
            (env.CheckPermissionRequest("user", true, false, true, true, TStatus::ALLOW_PARTIAL,
                                        MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)),
                                        MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(1))));
        UNIT_ASSERT_VALUES_EQUAL(res1.second.size(), 1);
        UNIT_ASSERT(res1.first);
        auto id1 = res1.second[0];

        env.CheckGetRequest("", id1, false, TStatus::WRONG_REQUEST);
        env.CheckGetRequest("user", id1 + "-bad", false, TStatus::WRONG_REQUEST);
        env.CheckGetRequest("user1", id1, false, TStatus::WRONG_REQUEST);
    }

    Y_UNIT_TEST(ManageRequestsDry)
    {
        TCmsTestEnv env(8);

        auto rec1 = env.CheckPermissionRequest
            ("user", true, false, true, true, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)),
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(1)));
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);
        auto pid1 = rec1.GetPermissions(0).GetId();
        auto rid1 = rec1.GetRequestId();

        env.CheckGetRequest("user", rid1, true);
        env.CheckRejectRequest("user", rid1, true);
        env.CheckGetRequest("user", rid1);
        env.CheckDonePermission("user", pid1);
        env.CheckRequest("user", rid1, true, TStatus::ALLOW, 1);
        env.CheckGetRequest("user", rid1);
        env.CheckRequest("user", rid1, false, TStatus::ALLOW, 1);
        env.CheckGetRequest("user", rid1, false, TStatus::WRONG_REQUEST);
    }

    Y_UNIT_TEST(ManageRequests)
    {
        TCmsTestEnv env(8, 4);

        // Schedule request-1.
        auto rec1 = env.CheckPermissionRequest
            ("user", true, false, true, true, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000),
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000),
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(2), 60000000),
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(3), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(rec1.PermissionsSize(), 1);
        auto pid1 = rec1.GetPermissions(0).GetId();
        auto rid1 = rec1.GetRequestId();

        // Schedule request-2.
        auto rec2 = env.CheckPermissionRequest
            ("user", true, false, true, true, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::REPLACE_DEVICES, 0, 60000000,
                        env.PDiskName(0, 0), env.PDiskName(0, 1)),
             MakeAction(TAction::REPLACE_DEVICES, 0, 60000000,
                        env.PDiskName(1, 2)));
        auto rid2 = rec2.GetRequestId();

        // List 2 events for user.
        env.CheckListRequests("user", 2);
        // List 0 requests for user1.
        env.CheckListRequests("user1", 0);

        // Get scheduled request-2.
        auto rec3 = env.CheckGetRequest("user", rid2);
        UNIT_ASSERT_VALUES_EQUAL(rec3.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rec3.GetRequests(0).GetRequestId(), rid2);
        UNIT_ASSERT_VALUES_EQUAL(rec3.GetRequests(0).GetOwner(), "user");
        UNIT_ASSERT_VALUES_EQUAL(rec3.GetRequests(0).ActionsSize(), 2);
        UNIT_ASSERT_VALUES_EQUAL(rec3.GetRequests(0).GetPartialPermissionAllowed(), true);
        UNIT_ASSERT_VALUES_EQUAL(rec3.GetRequests(0).GetAvailabilityMode(), MODE_MAX_AVAILABILITY);

        // Done with permission-1.
        env.CheckDonePermission("user", pid1);
        // Retry request-2.
        auto rec4 = env.CheckRequest("user", rid2, false, TStatus::ALLOW, 2);
        auto pid2 = rec4.GetPermissions(0).GetId();
        auto pid3 = rec4.GetPermissions(1).GetId();
        // Get permission-2 for request-1.
        env.CheckRequest("user", rid1, false, TStatus::DISALLOW_TEMP);

        // Get request-1 expecting 3 remaining actions.
        auto rec5 = env.CheckGetRequest("user", rid1);
        UNIT_ASSERT_VALUES_EQUAL(rec5.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rec5.GetRequests(0).ActionsSize(), 3);

        // Schedule request-3.
        auto rec6 = env.CheckPermissionRequest
            ("user1", true, false, true, true, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        auto rid3 = rec6.GetRequestId();

        // Schedule request-4.
        auto rec7 = env.CheckPermissionRequest
            ("user1", true, false, true, true, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000));
        auto rid4 = rec7.GetRequestId();

        // List 2 requests of user1.
        env.CheckListRequests("user1", 2);
        // Reject request-1.
        env.CheckRejectRequest("user", rid1);
        // Done with permissions 2 and 3.
        env.CheckDonePermission("user", pid2);
        env.CheckDonePermission("user", pid3);
        // Retry request-3.
        auto rec8 = env.CheckRequest("user1", rid3, false, TStatus::ALLOW, 1);
        auto pid4 = rec8.GetPermissions(0).GetId();
        // Retry request-4 and get reject (conflict with request-3).
        env.CheckRequest("user1", rid4, false, TStatus::DISALLOW_TEMP);

        // Restart CMS tablet.
        env.RestartCms();

        // Check there are no permissions for user.
        env.CheckListPermissions("user", 0);
        // Check permission of user1 is restored.
        auto rec9 = env.CheckListPermissions("user1", 1);
        UNIT_ASSERT_VALUES_EQUAL(rec9.GetPermissions(0).GetId(), pid4);
        // Done with permissions-4.
        env.CheckDonePermission("user1", pid4);
        // Check request for user1 is restored.
        env.CheckListRequests("user1", 1);
        // Retry request-4.
        auto rec10 = env.CheckRequest("user1", rid4, false, TStatus::ALLOW, 1);
        auto pid5 = rec10.GetPermissions(0).GetId();
        // Check there are no requests for user.
        env.CheckListRequests("user1", 0);
    }

    Y_UNIT_TEST(ActionIssue)
    {
        TCmsTestEnv env(16);

        // Acquire lock on one node
        auto rec = env.CheckPermissionRequest
            ("user", false, false, true, true, TStatus::ALLOW,
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(rec.PermissionsSize(), 1);
        UNIT_ASSERT(!rec.GetPermissions(0).GetAction().HasIssue());

        auto pid = rec.GetPermissions(0).GetId();

        // Schedule request
        rec = env.CheckPermissionRequest
            ("user", false, false, true, true, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(9), 60000000),
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(rec.PermissionsSize(), 0);

        auto rid = rec.GetRequestId();

        // Get scheduled request
        auto scheduledRec = env.CheckGetRequest("user", rid);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.GetRequests(0).ActionsSize(), 2);
        auto action1 = scheduledRec.GetRequests(0).GetActions(0);
        UNIT_ASSERT(!action1.HasIssue());
        auto action2 = scheduledRec.GetRequests(0).GetActions(1);
        UNIT_ASSERT(action2.HasIssue());
        UNIT_ASSERT_VALUES_EQUAL(action2.GetIssue().GetType(), TAction::TIssue::TOO_MANY_UNAVAILABLE_VDISKS);

        // Try to check request
        env.CheckRequest("user", rid, false, TStatus::DISALLOW_TEMP);

        // Get scheduled request
        scheduledRec = env.CheckGetRequest("user", rid);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.GetRequests(0).ActionsSize(), 2);
        action1 = scheduledRec.GetRequests(0).GetActions(0);
        UNIT_ASSERT(!action1.HasIssue());
        action2 = scheduledRec.GetRequests(0).GetActions(1);
        UNIT_ASSERT(action2.HasIssue());
        UNIT_ASSERT_VALUES_EQUAL(action2.GetIssue().GetType(), TAction::TIssue::TOO_MANY_UNAVAILABLE_VDISKS);

        // Done with permission
        env.CheckDonePermission("user", pid);

        // Try to check request
        rec = env.CheckRequest("user", rid, false, TStatus::ALLOW, 2);
        UNIT_ASSERT(!rec.GetPermissions(0).GetAction().HasIssue());
        UNIT_ASSERT(!rec.GetPermissions(1).GetAction().HasIssue());

        env.CheckGetRequest("user", rid, false, TStatus::WRONG_REQUEST);
    }

    Y_UNIT_TEST(ActionIssuePartialPermissions)
    {
        TCmsTestEnv env(8);

        // Schedule request
        auto rec = env.CheckPermissionRequest
            ("user", true, false, true, true, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000),
             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(rec.PermissionsSize(), 1);
        UNIT_ASSERT(!rec.GetPermissions(0).GetAction().HasIssue());

        auto pid = rec.GetPermissions(0).GetId();
        auto rid = rec.GetRequestId();

        // Get scheduled request
        auto scheduledRec = env.CheckGetRequest("user", rid);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.GetRequests(0).ActionsSize(), 1);
        auto action = scheduledRec.GetRequests(0).GetActions(0);
        UNIT_ASSERT_VALUES_EQUAL(action.GetIssue().GetType(), TAction::TIssue::TOO_MANY_UNAVAILABLE_VDISKS);

        // Try to check request
        env.CheckRequest("user", rid, false, TStatus::DISALLOW_TEMP);

        // Get scheduled request
        scheduledRec = env.CheckGetRequest("user", rid);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduledRec.GetRequests(0).ActionsSize(), 1);
        action = scheduledRec.GetRequests(0).GetActions(0);
        UNIT_ASSERT_VALUES_EQUAL(action.GetIssue().GetType(), TAction::TIssue::TOO_MANY_UNAVAILABLE_VDISKS);

        // Done with permission
        env.CheckDonePermission("user", pid);

        // Try to check request
        rec = env.CheckRequest("user", rid, false, TStatus::ALLOW, 1);
        UNIT_ASSERT(!rec.GetPermissions(0).GetAction().HasIssue());

        env.CheckGetRequest("user", rid, false, TStatus::WRONG_REQUEST);
    }

    Y_UNIT_TEST(WalleTasks)
    {
        TCmsTestEnv env(24, 4);

        // Prepare existing hosts.
        env.CheckWalleCreateTask("task-1", "prepare", false, TStatus::OK,
                                 env.GetNodeId(0), env.GetNodeId(1), env.GetNodeId(2));
        // Deactivate existing host.
        env.CheckWalleCreateTask("task-2", "deactivate", false, TStatus::OK,
                                 env.GetNodeId(2));
        // Prepare unknown host.
        env.CheckWalleCreateTask("task-3", "prepare", false, TStatus::WRONG_REQUEST,
                                 "host1");
        // Deactivate Unknown host.
        env.CheckWalleCreateTask("task-4", "deactivate", false, TStatus::WRONG_REQUEST,
                                 "host1");
        // Lock node-0 for reboot.
        env.CheckWalleCreateTask("task-5", "change-disk", false, TStatus::ALLOW,
                                 env.GetNodeId(0));
        // List tasks.
        env.CheckWalleListTasks("task-5", "ok", env.GetNodeId(0));
        // Schedule node-1 reboot.
        env.CheckWalleCreateTask("task-6", "reboot", false, TStatus::DISALLOW_TEMP,
                                 env.GetNodeId(1));
        // List tasks.
        env.CheckWalleListTasks(2);
        // Check task.
        env.CheckWalleCheckTask("task-5", TStatus::ALLOW, env.GetNodeId(0));
        // Check scheduled task.
        env.CheckWalleCheckTask("task-6", TStatus::DISALLOW_TEMP, env.GetNodeId(1));
        // Check unknown task.
        env.CheckWalleCheckTask("task-7", TStatus::WRONG_REQUEST);
        // Check permissions for Wall-E user.
        env.CheckListPermissions(WALLE_CMS_USER, 1);
        // Try dry run creation.
        env.CheckWalleCreateTask("task-7", "reboot", true, TStatus::DISALLOW_TEMP,
                                 env.GetNodeId(1));
        // Tasks list shouldn't grow.
        env.CheckWalleListTasks(2);
        // Finish allowed task.
        env.CheckWalleRemoveTask("task-5");
        // Remove unknown task.
        env.CheckWalleRemoveTask("task-5", TStatus::WRONG_REQUEST);
        // Check modified tasks list.
        env.CheckWalleListTasks("task-6", "in-process", env.GetNodeId(1));
        // Lock node-0 for reboot, Task-6 scheduled, but permission was not issued.
        env.CheckWalleCreateTask("task-8", "change-disk", false, TStatus::ALLOW,
                                 env.GetNodeId(0));
        // Check tasks list.
        env.CheckWalleListTasks(2);
        // Task-6 still cannot be executed.
        env.CheckWalleCheckTask("task-6", TStatus::DISALLOW_TEMP, env.GetNodeId(1));

        // Kill CMS tablet to check Wall-E tasks are preserved correctly.
        env.RestartCms();

        // Check tasks list.
        env.CheckWalleListTasks(2);
        // Task-8 is allowed.
        env.CheckWalleCheckTask("task-8", TStatus::ALLOW, env.GetNodeId(0));
        // Task-6 is waiting.
        env.CheckWalleCheckTask("task-6", TStatus::DISALLOW_TEMP, env.GetNodeId(1));
        // Remove task-8.
        env.CheckWalleRemoveTask("task-8");
        // Task-6 now can be executed.
        env.CheckWalleCheckTask("task-6", TStatus::ALLOW, env.GetNodeId(1));
        // Check modified tasks list.
        env.CheckWalleListTasks("task-6", "ok", env.GetNodeId(1));
        // Remove task-6.
        env.CheckWalleRemoveTask("task-6");
        // Try task which should be rejected.
        env.CheckWalleCreateTask("task-9", "reboot", false, TStatus::DISALLOW,
                                 env.GetNodeId(0), env.GetNodeId(1));
        env.CheckWalleListTasks(0);

        // Create task for switchs maintenance
        env.CheckWalleCreateTask("task-10", "temporary-unreachable", false, TStatus::ALLOW,
                                 env.GetNodeId(1));
        // Wait 30 minutes till timeout
        env.AdvanceCurrentTime(TDuration::Minutes(30));
        env.CheckWalleCheckTask("task-10", TStatus::ALLOW, env.GetNodeId(1));
        // Remove Task
        env.CheckWalleRemoveTask("task-10");
        // Check tasks list
        env.CheckWalleListTasks(0);
    }

    Y_UNIT_TEST(WalleTasksWithNodeLimit)
    {
        TCmsTestEnv env(24, 4);

        // set limit
        NKikimrCms::TCmsConfig config;
        config.MutableClusterLimits()->SetDisabledNodesLimit(1);
        env.SetCmsConfig(config);

        // ok
        env.CheckWalleCreateTask("task-1", "reboot", false, TStatus::ALLOW, env.GetNodeId(0));
        // schedule
        env.CheckWalleCreateTask("task-2", "reboot", false, TStatus::DISALLOW_TEMP, env.GetNodeId(1));
        // remove first task
        env.CheckWalleRemoveTask("task-1");
        // ok for second task
        env.CheckWalleCheckTask("task-2", TStatus::ALLOW, env.GetNodeId(1));

        // check task is not removed
        env.AdvanceCurrentTime(TDuration::Minutes(20));
        env.CheckWalleCheckTask("task-2", TStatus::ALLOW, env.GetNodeId(1));
    }

    Y_UNIT_TEST(WalleRebootDownNode)
    {
        TCmsTestEnv env(8);

        // alllow
        env.CheckWalleCreateTask("task-1", "reboot", false, TStatus::ALLOW, env.GetNodeId(0));
        // disallow (up)
        env.CheckWalleCreateTask("task-2", "reboot", false, TStatus::DISALLOW_TEMP, env.GetNodeId(1));
        // allow (down)
        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        env.CheckWalleCheckTask("task-2", TStatus::ALLOW, env.GetNodeId(1));
    }

    Y_UNIT_TEST(Notifications)
    {
        TCmsTestEnv env(8);
        env.AdvanceCurrentTime(TDuration::Minutes(20));

        // User is not specified.
        env.CheckNotification(TStatus::WRONG_REQUEST, "", env.GetCurrentTime(),
                              MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        // Too old.
        env.CheckNotification(TStatus::WRONG_REQUEST, "user", env.GetCurrentTime() - TDuration::Minutes(10),
                              MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        // Store notification user-1.
        auto id1 = env.CheckNotification
            (TStatus::OK, "user", env.GetCurrentTime() + TDuration::Minutes(10),
             MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(1, 0)));

        // OK to replace the same device before notification start time.
        env.CheckPermissionRequest("user", false, true, true, true, TStatus::ALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(1, 0)));

        // Intersects with notification.
        env.CheckPermissionRequest("user", false, true, true, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 10 * 60000000, env.PDiskName(1, 0)));

        // Store notification user-2.
        auto id2 = env.CheckNotification(TStatus::OK, "user", env.GetCurrentTime(),
                                         MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(2, 0)));
        // Store notificaiton user1-3.
        auto id3 = env.CheckNotification(TStatus::OK, "user1", env.GetCurrentTime(),
                                         MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(3, 0)));
        // Get notification with no user.
        env.CheckGetNotification("", id1, TStatus::WRONG_REQUEST);
        // Get user-1.
        env.CheckGetNotification("user", id1, TStatus::OK);
        // Get with wrong user.
        env.CheckGetNotification("user1", id1, TStatus::WRONG_REQUEST);
        // Get with wrong id.
        env.CheckGetNotification("user", "wrong-id", TStatus::WRONG_REQUEST);
        // List notifications for user.
        env.CheckListNotifications("user", TStatus::OK, 2);
        // List notifications for user1.
        env.CheckListNotifications("user1", TStatus::OK, 1);
        // List with no user.
        env.CheckListNotifications("", TStatus::WRONG_REQUEST, 0);
        // Reject notification with no user.
        env.CheckRejectNotification("", id1, TStatus::WRONG_REQUEST);
        // Reject notification with wrong user.
        env.CheckRejectNotification("user1", id1, TStatus::WRONG_REQUEST);
        // Reject user-1 (dry run)
        env.CheckRejectNotification("user", id1, TStatus::OK, true);
        // Get user-1.
        env.CheckGetNotification("user", id1, TStatus::OK);
        // Reject user1-3.
        env.CheckRejectNotification("user1", id3, TStatus::OK);
        // Reject user-2.
        env.CheckRejectNotification("user", id2, TStatus::OK);
        // List notifications for user.
        env.CheckListNotifications("user", TStatus::OK, 1);
        // List notifications for user1.
        env.CheckListNotifications("user1", TStatus::OK, 0);
        // Get rejected user1-3.
        env.CheckGetNotification("user1", id3, TStatus::WRONG_REQUEST);
        // Get rejected user-2.
        env.CheckGetNotification("user", id2, TStatus::WRONG_REQUEST);
        // Get user-1.
        env.CheckGetNotification("user", id1, TStatus::OK);
   }

    Y_UNIT_TEST(PermissionDuration) {
        TCmsTestEnv env(8);

        // Store notification user-1.
        auto id1 = env.CheckNotification
            (TStatus::OK, "user", env.GetCurrentTime() + TDuration::Minutes(10),
             MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(1, 0)));

        // Intersects with notification.
        const TDuration _10minutes = TDuration::Minutes(10);
        env.CheckPermissionRequest("user", false, true, true, true, _10minutes, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), _10minutes.MicroSeconds(), env.PDiskName(1, 0)));

        // OK with default duration.
        env.CheckPermissionRequest("user", false, true, true, true, TStatus::ALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(1, 0)));
    }

    Y_UNIT_TEST(ActionWithZeroDuration) {
        TCmsTestEnv env(8);

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 0, env.PDiskName(1, 0)));

        env.AdvanceCurrentTime(TDuration::Minutes(10));
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TCms::TEvPrivate::EvCleanupExpired);
        env.DispatchEvents(options);
    }

    Y_UNIT_TEST(DynamicConfig)
    {
        TCmsTestEnv env(1);

        NKikimrCms::TCmsConfig config;
        config.SetDefaultRetryTime(TDuration::Minutes(10).GetValue());
        config.SetDefaultPermissionDuration(TDuration::Minutes(11).GetValue());
        config.MutableTenantLimits()->SetDisabledNodesLimit(1);
        config.MutableTenantLimits()->SetDisabledNodesRatioLimit(10);
        config.MutableClusterLimits()->SetDisabledNodesLimit(2);
        config.MutableClusterLimits()->SetDisabledNodesRatioLimit(20);
        config.SetInfoCollectionTimeout(TDuration::Minutes(1).GetValue());
        config.MutableSentinelConfig()->SetEnable(false);
        env.SetCmsConfig(config);

        auto res = env.GetCmsConfig();
        UNIT_ASSERT_VALUES_EQUAL(res.GetDefaultRetryTime(), TDuration::Minutes(10).GetValue());
        UNIT_ASSERT_VALUES_EQUAL(res.GetDefaultPermissionDuration(), TDuration::Minutes(11).GetValue());
        UNIT_ASSERT_VALUES_EQUAL(res.GetTenantLimits().GetDisabledNodesLimit(), 1);
        UNIT_ASSERT_VALUES_EQUAL(res.GetTenantLimits().GetDisabledNodesRatioLimit(), 10);
        UNIT_ASSERT_VALUES_EQUAL(res.GetClusterLimits().GetDisabledNodesLimit(), 2);
        UNIT_ASSERT_VALUES_EQUAL(res.GetClusterLimits().GetDisabledNodesRatioLimit(), 20);
        UNIT_ASSERT_VALUES_EQUAL(res.GetInfoCollectionTimeout(), TDuration::Minutes(1).GetValue());

        auto restartAndCheckConfig = [&] {
            TActorId cms;
            THashSet<TActorId> ackSenders;
            auto activeObserver = env.AddObserver<TEvTablet::TEvTabletActive>([&](auto& ev) {
                cms = ev->Sender;
            });
            auto ackObserver = env.AddObserver<NConsole::TEvConsole::TEvConfigNotificationResponse>([&](auto& ev) {
                ackSenders.insert(ev->Sender);
            });
            env.RestartCms();
            // TabletActive precedes replay of the initial configuration.
            env.WaitFor("CMS configuration replay", [&] { return cms && ackSenders.contains(cms); }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(env.GetCmsConfig().SerializeAsString(), res.SerializeAsString());
        };
        restartAndCheckConfig();

        config.SetDefaultRetryTime(TDuration::Minutes(12).GetValue());
        config.MutableTenantLimits()->SetDisabledNodesLimit(3);
        config.MutableTenantLimits()->SetDisabledNodesRatioLimit(30);
        config.MutableClusterLimits()->SetDisabledNodesLimit(4);
        config.MutableClusterLimits()->SetDisabledNodesRatioLimit(40);
        config.MutableSentinelConfig()->SetDryRun(true);
        env.SetCmsConfig(config);
        res = env.GetCmsConfig();
        UNIT_ASSERT_VALUES_EQUAL(res.GetDefaultRetryTime(), TDuration::Minutes(12).GetValue());
        UNIT_ASSERT_VALUES_EQUAL(res.GetTenantLimits().GetDisabledNodesLimit(), 3);
        UNIT_ASSERT_VALUES_EQUAL(res.GetTenantLimits().GetDisabledNodesRatioLimit(), 30);
        UNIT_ASSERT_VALUES_EQUAL(res.GetClusterLimits().GetDisabledNodesLimit(), 4);
        UNIT_ASSERT_VALUES_EQUAL(res.GetClusterLimits().GetDisabledNodesRatioLimit(), 40);
        UNIT_ASSERT(res.GetSentinelConfig().GetDryRun());

        restartAndCheckConfig();
    }

    Y_UNIT_TEST(RestartNodeInDownState)
    {
        TCmsTestEnv env(8);

        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
    }

    void TestAvailabilityMode(EAvailabilityMode mode, bool disconnectNodes,
            TErasureType::EErasureSpecies erasure)
    {
        Y_ABORT_UNLESS(mode == MODE_KEEP_AVAILABLE
                 || mode == MODE_FORCE_RESTART);

        const ui32 nodes = TBlobStorageGroupType(erasure).BlobSubgroupSize();
        TTestEnvOpts opts(nodes);
        opts.BlockErasure = erasure;
        TCmsTestEnv env(opts);
        env.AdvanceCurrentTime(TDuration::Minutes(3));

        auto res1 = env.ExtractPermissions
            (env.CheckPermissionRequest("user", false, false, false,
                                        true, mode, TStatus::ALLOW,
                                        MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(nodes - 2), 60000000)));
        if (disconnectNodes) {
            TFakeNodeWhiteboardService::Info[env.GetNodeId(nodes - 2)].Connected = false;
        }

        env.CheckPermissionRequest("user", false, false, false,
                                   true, mode, TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(nodes - 1), 60000000));
        if (disconnectNodes) {
            TFakeNodeWhiteboardService::Info[env.GetNodeId(nodes - 1)].Connected = false;
        }

        env.CheckPermissionRequest("user", false, false, false,
                                   true, mode, mode == MODE_KEEP_AVAILABLE ? TStatus::DISALLOW_TEMP : TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(2), 60000000));
        if (mode != MODE_KEEP_AVAILABLE) {
            return;
        }

        env.RestartCms();
        env.CheckListPermissions("user", 2);
        env.CheckDonePermission("user", res1.second[0]);

        env.CheckPermissionRequest("user", false, false, false,
                                   true, mode, disconnectNodes ? TStatus::DISALLOW_TEMP: TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(3), 60000000));
        if (!disconnectNodes) {
            return;
        }

        TFakeNodeWhiteboardService::Info[env.GetNodeId(nodes - 2)].Connected = true;

        env.CheckPermissionRequest("user", false, false, false,
                                   true, mode, TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(3), 60000000));
    }

    Y_UNIT_TEST(TestKeepAvailableMode)
    {
        TestAvailabilityMode(MODE_KEEP_AVAILABLE, false, TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(TestForceRestartMode)
    {
        TestAvailabilityMode(MODE_FORCE_RESTART, false, TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(TestKeepAvailableModeDisconnects)
    {
        TestAvailabilityMode(MODE_KEEP_AVAILABLE, true, TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(TestForceRestartModeDisconnects)
    {
        TestAvailabilityMode(MODE_FORCE_RESTART, true, TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(TestKeepAvailableModeBlock82)
    {
        TestAvailabilityMode(MODE_KEEP_AVAILABLE, false, TErasureType::Erasure8Plus2Block);
    }

    Y_UNIT_TEST(TestForceRestartModeBlock82)
    {
        TestAvailabilityMode(MODE_FORCE_RESTART, false, TErasureType::Erasure8Plus2Block);
    }

    Y_UNIT_TEST(TestKeepAvailableModeDisconnectsBlock82)
    {
        TestAvailabilityMode(MODE_KEEP_AVAILABLE, true, TErasureType::Erasure8Plus2Block);
    }

    Y_UNIT_TEST(TestForceRestartModeDisconnectsBlock82)
    {
        TestAvailabilityMode(MODE_FORCE_RESTART, true, TErasureType::Erasure8Plus2Block);
    }

    void TestBlockParityMaxAvailability(TErasureType::EErasureSpecies erasure)
    {
        TTestEnvOpts opts(TBlobStorageGroupType(erasure).BlobSubgroupSize());
        opts.BlockErasure = erasure;
        TCmsTestEnv env(opts);
        auto result = env.ExtractPermissions(env.CheckPermissionRequest("user", false, false, false,
            true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(opts.NodeCount - 1), 60000000, "storage")));
        env.RestartCms();
        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY,
            TStatus::DISALLOW_TEMP,
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(opts.NodeCount - 2), 60000000, "storage"));
        env.CheckDonePermission("user", result.second[0]);
        TFakeNodeWhiteboardService::Info[env.GetNodeId(opts.NodeCount - 1)].Connected = false;
        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY,
            TStatus::DISALLOW_TEMP,
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(opts.NodeCount - 2), 60000000, "storage"));
    }

    Y_UNIT_TEST(BlockParityMaxAvailabilityBlock42)
    {
        TestBlockParityMaxAvailability(TErasureType::Erasure4Plus2Block);
    }

    Y_UNIT_TEST(BlockParityMaxAvailabilityBlock82)
    {
        TestBlockParityMaxAvailability(TErasureType::Erasure8Plus2Block);
    }

    void TestKeepAvailabileModeScheduled(bool disconnectNodes)
    {
        TCmsTestEnv env(8);
        env.AdvanceCurrentTime(TDuration::Minutes(3));

        auto res1 = env.ExtractPermissions
            (env.CheckPermissionRequest("user", true, false, true,
                                        true, MODE_KEEP_AVAILABLE, TStatus::ALLOW_PARTIAL,
                                        MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000),
                                        MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000),
                                        MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(2), 60000000)));
        if (disconnectNodes) {
            TFakeNodeWhiteboardService::Info[env.GetNodeId(0)].Connected = false;
        }

        env.CheckRequest("user", res1.first, false, MODE_KEEP_AVAILABLE, TStatus::ALLOW_PARTIAL, 1);
        if (disconnectNodes) {
            TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        }

        env.CheckRequest("user", res1.first, false, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP, 0);

        env.CheckDonePermission("user", res1.second[0]);

        env.CheckRequest("user", res1.first, false, MODE_KEEP_AVAILABLE,
                         disconnectNodes ? TStatus::DISALLOW_TEMP : TStatus::ALLOW,
                         disconnectNodes ? 0 : 1);
        if (!disconnectNodes) {
            return;
        }

        TFakeNodeWhiteboardService::Info[env.GetNodeId(0)].Connected = true;

        env.CheckRequest("user", res1.first, false, MODE_KEEP_AVAILABLE, TStatus::ALLOW, 1);
    }

    Y_UNIT_TEST(TestKeepAvailableModeScheduled)
    {
        TestKeepAvailabileModeScheduled(false);
    }

    Y_UNIT_TEST(TestKeepAvailableModeScheduledDisconnects)
    {
        TestKeepAvailabileModeScheduled(true);
    }

    Y_UNIT_TEST(TestOutdatedState)
    {
        TCmsTestEnv env(8);

        env.DisableBSBaseConfig();

        env.RequestState({}, TStatus::ERROR_TEMP);
        env.CheckPermissionRequest("user", false, false, false, true, TStatus::ERROR_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        env.CheckNotification(TStatus::ERROR_TEMP, "user", env.GetCurrentTime() + TDuration::Minutes(10),
                              MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(1, 0)));

        env.EnableBSBaseConfig();

        auto rec1 = env.CheckPermissionRequest
            ("user", true, false, true, true, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(0)),
             MakeAction(TAction::REPLACE_DEVICES, 1, 60000000, env.PDiskName(1)));
        auto rid1 = rec1.GetRequestId();

        env.DisableBSBaseConfig();

        env.CheckRequest("user", rid1, true, TStatus::ERROR_TEMP);
    }

    Y_UNIT_TEST(TestSetResetMarkers)
    {
        TCmsTestEnv env(8, 4);

        env.CheckSetMarker(MARKER_DISK_BROKEN, "", TStatus::ERROR,
                           "::1",
                           env.PDiskId(0, 0),
                           env.PDiskId(1, 1),
                           env.PDiskId(2, 2),
                           env.PDiskId(3, 3));

        env.CheckResetMarker(MARKER_DISK_BROKEN, "", TStatus::ERROR,
                             "::1",
                             env.PDiskId(0, 0),
                             env.PDiskId(1, 1));
    }

    Y_UNIT_TEST(TestLoadLog)
    {
        TCmsTestEnv env(1);

        ui64 ts[11];
        ts[0] = 0;
        for (size_t i = 0; i < 10; ++i) {
            auto log = env.GetLogTail();
            UNIT_ASSERT_VALUES_EQUAL(log.LogRecordsSize(), i + 1);
            ts[i + 1] = env.GetCurrentTime().GetValue();
            for (size_t j = 0; j <= i; ++j) {
                auto &rec = log.GetLogRecords(j);
                UNIT_ASSERT(rec.GetTimestamp() >= ts[j]);
                UNIT_ASSERT(rec.GetTimestamp() <= ts[j+1]);
                CheckLoadLogRecord(rec, FQDNHostName(), env.GetNodeId(0),
                                   Sprintf("%s:%s", GetArcadiaSourceUrl(),
                                           GetArcadiaLastChange()));
            }
            env.AdvanceCurrentTime(TDuration::Seconds(1));
            env.RestartCms();
        }
    }

    Y_UNIT_TEST(CheckUnreplicatedDiskPreventsRestart)
    {
        TCmsTestEnv env(8);

        // OK to restart node-1.
        env.CheckPermissionRequest("user", false, true, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000));

        // Some VDisk on node-0 is not replicated.
        auto &node = TFakeNodeWhiteboardService::Info[env.GetNodeId(0)];
        node.VDiskStateInfo.begin()->second.SetReplicated(false);

        // Not OK to restart node-1.
        env.CheckPermissionRequest("user", false, true, false, true, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000));
    }

    Y_UNIT_TEST(StateStorageTwoRings)
    {
        TTestEnvOpts options(5);
        options.VDisks = 0;
        options.NRings = 2;
        options.RingSize = 2;
        options.NToSelect = 2;

        TCmsTestEnv env(options);
        env.AdvanceCurrentTime(TDuration::Minutes(3));

        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
    }

    Y_UNIT_TEST(StateStorageTwoReadWriteRingGroups)
    {
        TTestEnvOpts opts(5, 0);
        opts.NRings = 3;
        opts.RingSize = 1;
        opts.NToSelect = 3;
        TCmsTestEnv env(opts);

        constexpr ui32 sharedNodeIndex = 2;
        NKikimrConfig::TStateStorageConfig config;
        config.SetSSId(1);
        for (ui32 firstNodeIndex : {0u, sharedNodeIndex}) {
            auto* group = config.AddRingGroups();
            group->SetNToSelect(3);
            for (ui32 i = 0; i < 3; ++i) {
                group->AddNode(env.GetNodeId(firstNodeIndex + i));
            }
        }
        auto info = BuildStateStorageInfo(config);
        auto observer = env.AddObserver<TEvStateStorage::TEvListStateStorageResult>([&](auto& ev) {
            ev->Get()->Info = info;
        });

        auto checkRestart = [&](ui32 nodeIndex, TStatus::ECode expectedStatus) {
            return env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, expectedStatus,
                                              MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(nodeIndex), 60000000, "storage"));
        };
        auto checkDenied = [&](ui32 nodeIndex, ui32 ringGroupId) {
            const auto response = checkRestart(nodeIndex, TStatus::DISALLOW_TEMP);
            UNIT_ASSERT_STRING_CONTAINS(response.GetStatus().GetReason(), "Too many unavailable state storage rings");
            UNIT_ASSERT_STRING_CONTAINS(response.GetStatus().GetReason(), TStringBuilder() << ". Ring group: " << ringGroupId
                                        << ". Requested ring: " << nodeIndex - 2 * ringGroupId
                                        << " (nodes: [" << env.GetNodeId(nodeIndex) << "])");
        };

        const auto firstPermission = checkRestart(0, TStatus::ALLOW);
        checkDenied(sharedNodeIndex, 0);
        env.CheckDonePermission("user", firstPermission.GetPermissions(0).GetId());

        checkRestart(3, TStatus::ALLOW);
        checkDenied(sharedNodeIndex, 1);
        checkDenied(4, 1);

        config.MutableRingGroups(1)->SetWriteOnly(true);
        info = BuildStateStorageInfo(config);
        checkRestart(sharedNodeIndex, TStatus::ALLOW);
    }

    Y_UNIT_TEST(StateStorageUnavailableRingsDiagnostics)
    {
        TTestEnvOpts opts(10, 0);
        opts.NRings = 5;
        opts.RingSize = 2;
        opts.NToSelect = 5;
        TCmsTestEnv env(opts.WithEnableCmsSmartAvailabilityMode());

        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        env.UpdateNodeStartTime(2, env.GetTimeProvider()->Now() + TDuration::Minutes(1));
        env.AdvanceCurrentTime(TDuration::Seconds(90));
        env.RestartCms();

        auto expectedReason = [&](EAvailabilityMode mode, ui32 requestedRing) -> TString {
            TStringBuilder reason;
            reason << "Too many unavailable state storage rings. Restarting rings: 1"
                   << ". Temporarily locked rings (restart cooldown: " << TDuration::Minutes(2) << "): 1";
            if (mode == MODE_KEEP_AVAILABLE) {
                reason << ". Disabled rings: 0";
            }
            reason << ". Maximum allowed number of unavailable rings for this mode: "
                   << (mode == MODE_MAX_AVAILABILITY ? 1 : 2)
                   << ". Ring group: 0. Requested ring: " << requestedRing
                   << " (nodes: [" << env.GetNodeId(2 * requestedRing) << ", " << env.GetNodeId(2 * requestedRing + 1)
                   << "]). Unavailable rings: [0 (nodes: [" << env.GetNodeId(0) << ", " << env.GetNodeId(1)
                   << "], state: Restart), 1 (nodes: [" << env.GetNodeId(2) << ", " << env.GetNodeId(3)
                   << "], state: Locked)]";
            return reason;
        };

        for (auto mode : {MODE_MAX_AVAILABILITY, MODE_KEEP_AVAILABLE, MODE_SMART_AVAILABILITY}) {
            const auto denied = env.CheckPermissionRequest("user", false, true, false, true, mode, TStatus::DISALLOW_TEMP,
                                                           MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
            UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus().GetReason(), expectedReason(mode, 2));
        }

        // An unavailable requested ring remains in the diagnostic with its actual state.
        for (ui32 ringId : {0u, 1u}) {
            const ui32 nodeIndex = ringId == 0 ? 0 : 3;
            const auto denied = env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                                           MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(nodeIndex), 60000000, "storage"));
            UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus().GetReason(), expectedReason(MODE_MAX_AVAILABILITY, ringId));
        }
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        const auto denied = env.CheckPermissionRequest("user", false, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                                       MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
        const auto scheduled = env.CheckGetRequest("user", denied.GetRequestId());
        UNIT_ASSERT_VALUES_EQUAL(scheduled.RequestsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduled.GetRequests(0).ActionsSize(), 1);
        const auto& issue = scheduled.GetRequests(0).GetActions(0).GetIssue();
        UNIT_ASSERT_VALUES_EQUAL(issue.GetType(), TAction::TIssue::TOO_MANY_UNAVAILABLE_STATE_STORAGE_RINGS);
        UNIT_ASSERT_VALUES_EQUAL(issue.GetMessage(), expectedReason(MODE_KEEP_AVAILABLE, 2));
        UNIT_ASSERT_VALUES_EQUAL(issue.GetMessage(), denied.GetStatus().GetReason());
    }

    Y_UNIT_TEST(StateStorageSameRequestRingDiagnostics)
    {
        TTestEnvOpts opts(5, 0);
        opts.NRings = 5;
        opts.RingSize = 1;
        opts.NToSelect = 5;
        TCmsTestEnv env(opts.WithEnableCmsSmartAvailabilityMode());
        env.AdvanceCurrentTime(TDuration::Minutes(3));

        const auto denied = env.CheckPermissionRequest("user", false, true, false, true, MODE_SMART_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                                       MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
                                                       MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        const TString expected = TStringBuilder() << "Too many unavailable state storage rings. Restarting rings: 1"
            << ". Temporarily locked rings (restart cooldown: " << TDuration::Minutes(2) << "): 0"
            << ". Maximum allowed number of unavailable rings for this mode: 1"
            << ". Ring group: 0. Requested ring: 1 (nodes: [" << env.GetNodeId(1)
            << "]). Unavailable rings: [0 (nodes: [" << env.GetNodeId(0)
            << "], state: Restart by this request)]";
        UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus().GetReason(), expected);
    }

    Y_UNIT_TEST(StateStorageDisabledRingsDiagnostics)
    {
        TTestEnvOpts opts(10, 0);
        opts.NRings = 5;
        opts.RingSize = 2;
        opts.NToSelect = 5;
        TCmsTestEnv env(opts);

        auto info = MakeIntrusive<TStateStorageInfo>();
        info->RingGroups = env.GetStateStorageInfo()->RingGroups;
        auto& disabledRing = info->RingGroups[0].Rings[0];
        disabledRing.IsDisabled = true;
        std::swap(disabledRing.Replicas[0], disabledRing.Replicas[1]);
        auto observer = env.AddObserver<TEvStateStorage::TEvListStateStorageResult>([&](auto& ev) {
            ev->Get()->Info = info;
        });
        TFakeNodeWhiteboardService::Info[env.GetNodeId(2)].Connected = false;
        env.RestartCms();

        const auto denied = env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                                       MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
        const TString expected = TStringBuilder() << "Too many unavailable state storage rings. Restarting rings: 1"
            << ". Temporarily locked rings (restart cooldown: " << TDuration::Minutes(2) << "): 0. Disabled rings: 1"
            << ". Maximum allowed number of unavailable rings for this mode: 2. Ring group: 0. Requested ring: 2"
            << " (nodes: [" << env.GetNodeId(4) << ", " << env.GetNodeId(5)
            << "]). Unavailable rings: [0 (nodes: [" << env.GetNodeId(0) << ", " << env.GetNodeId(1)
            << "], state: Disabled), 1 (nodes: [" << env.GetNodeId(2) << ", " << env.GetNodeId(3)
            << "], state: Restart)]";
        UNIT_ASSERT_VALUES_EQUAL(denied.GetStatus().GetReason(), expected);
    }

    Y_UNIT_TEST(StateStorageNodesFromOneRing)
    {
        TTestEnvOpts options(5);
        options.VDisks = 0;
        options.NRings = 2;
        options.RingSize = 2;
        options.NToSelect = 2;

        TCmsTestEnv env(options);
        env.AdvanceCurrentTime(TDuration::Minutes(3));

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, false, false, true, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
    }

    Y_UNIT_TEST(StateStorageAvailabilityMode)
    {
        TTestEnvOpts options(10);
        options.VDisks = 0;
        options.NRings = 5;
        options.RingSize = 2;
        options.NToSelect = 5;

        TCmsTestEnv env(options);

        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
    }

    Y_UNIT_TEST(StateStorageTwoBrokenRings)
    {
        TTestEnvOpts options(10);
        options.VDisks = 0;
        options.NRings = 5;
        options.RingSize = 2;
        options.NToSelect = 5;

        TCmsTestEnv env(options);

        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        TFakeNodeWhiteboardService::Info[env.GetNodeId(2)].Connected = false;

        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
    }

    Y_UNIT_TEST(StateStorageRollingRestart)
    {
        TTestEnvOpts options(20);
        options.VDisks = 0;
        options.NRings = 6;
        options.RingSize = 3;
        options.NToSelect = 6;

        TCmsTestEnv env(options);

        TIntrusiveConstPtr<TStateStorageInfo> info = env.GetStateStorageInfo();

        THashMap<ui32, ui32> NodeToRing;
        THashSet<ui32> StateStorageNodes;
        auto &group = info->RingGroups[0];
        for (ui32 ring = 0; ring < group.Rings.size(); ++ring) {
            for (auto& replica : group.Rings[ring].Replicas) {
                ui32 nodeId = replica.NodeId();

                NodeToRing[nodeId] = ring;
                StateStorageNodes.insert(nodeId);
            }
        }

        THashSet<TString> restarted;

        while(restarted.size() < env.GetNodeCount()) {

            TAutoPtr<NCms::TEvCms::TEvPermissionRequest> event = new NCms::TEvCms::TEvPermissionRequest;
            event->Record.SetUser("user");
            event->Record.SetPartialPermissionAllowed(true);
            event->Record.SetDryRun(false);
            event->Record.SetSchedule(false);

            for (ui32 i = 0; i < env.GetNodeCount(); ++i) {
                if (!restarted.contains(TStringBuilder() << env.GetNodeId(i))) {
                    AddActions(event, MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(i), 0, "storage"));
                }
            }

            NKikimrCms::TPermissionResponse res;

            // In the last request comes the permission
            // for all nodes of the same ring
            if (env.GetNodeCount() - restarted.size() == options.RingSize) {
                res = env.CheckPermissionRequest(event, TStatus::ALLOW);
            } else {
                res = env.CheckPermissionRequest(event, TStatus::ALLOW_PARTIAL);
            }

            ui32 permRing = env.GetNodeCount() + 1;
            for (auto& perm : res.GetPermissions()) {
                auto &action = perm.GetAction();
                restarted.insert(action.GetHost());
                env.CheckDonePermission("user", perm.GetId());

                auto nodeId = std::stoi(action.GetHost());
                if (!StateStorageNodes.contains(nodeId)) {
                    continue;
                }

                // Check that all state storages in permissions
                // from the same ring
                ui32 curRing = NodeToRing.at(nodeId);
                if (permRing >= options.NRings) { // we have not met a state storage yet
                    permRing = curRing;
                }

                UNIT_ASSERT_VALUES_EQUAL(permRing, curRing);
            }
        }
    }

    Y_UNIT_TEST(WalleCleanupTest)
    {
        TCmsTestEnv env(8);
        env.RestartCms();

        TAutoPtr<NCms::TEvCms::TEvPermissionRequest> event = new NCms::TEvCms::TEvPermissionRequest;
        event->Record.SetUser(WALLE_CMS_USER);
        event->Record.SetPartialPermissionAllowed(true);
        event->Record.SetDryRun(false);
        event->Record.SetSchedule(false);

        AddActions(event, MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 6000000000, "storage"));

        NKikimrCms::TPermissionResponse res;
        res = env.CheckPermissionRequest(event, TStatus::ALLOW);

        // Check that permission is stored
        env.CheckListPermissions(WALLE_CMS_USER, 1);

        // Adbance time to run cleanup
        env.AdvanceCurrentTime(TDuration::Minutes(3));
        env.RestartCms();

        // TODO:: перенести внутрь TCmsTestEnv
        TAutoPtr<TEvCms::TEvStoreWalleTask> event_store = NActors::NewEvent<TEvCms::TEvStoreWalleTask>();
        event_store->Task.TaskId = "walle-test-task-1";
        event_store->Task.RequestId = res.GetRequestId();

        for (auto &permission : res.GetPermissions())
            event_store->Task.Permissions.insert(permission.GetId());

        env.CheckWalleStoreTaskIsFailed(event_store.Release());
    }

    Y_UNIT_TEST(SysTabletsNode)
    {
        TCmsTestEnv env(TTestEnvOpts(6 /* nodes */, 0 /* vdisks */));
        env.EnableSysNodeChecking();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));

        TFakeNodeWhiteboardService::Info[env.GetNodeId(0)].Connected = false;
        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));

        TFakeNodeWhiteboardService::Info[env.GetNodeId(2)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        TFakeNodeWhiteboardService::Info[env.GetNodeId(3)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));

        TFakeNodeWhiteboardService::Info[env.GetNodeId(4)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));
    }

    Y_UNIT_TEST(Mirror3dcPermissions)
    {
        TTestEnvOpts options(18);
        options.UseMirror3dcErasure = true;
        options.VDisks = 9;
        options.DataCenterCount = 3;

        TCmsTestEnv env(options);

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));

        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        // 3dc disabled
        TFakeNodeWhiteboardService::Info[env.GetNodeId(7)].Connected = false;
        TFakeNodeWhiteboardService::Info[env.GetNodeId(4)].Connected = false;
        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));

        // 2dc disabled
        TFakeNodeWhiteboardService::Info[env.GetNodeId(7)].Connected = true;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(7), 60000000, "storage"));


        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));

        TFakeNodeWhiteboardService::Info[env.GetNodeId(5)].Connected = false;
        env.RestartCms();

        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
    }

    Y_UNIT_TEST(StateStorageLockedNodes)
    {
        TTestEnvOpts options(10);
        options.VDisks = 0;
        options.NRings = 9;
        options.RingSize = 1;
        options.NToSelect = 9;

        TCmsTestEnv env(options);

        TFakeNodeWhiteboardService::Info[env.GetNodeId(1)].Connected = false;
        TFakeNodeWhiteboardService::Info[env.GetNodeId(2)].Connected = false;

        // Node downtime simulation
        env.UpdateNodeStartTime(3, env.GetTimeProvider()->Now() + TDuration::Minutes(1));
        env.UpdateNodeStartTime(4, env.GetTimeProvider()->Now() + TDuration::Minutes(1));

        env.AdvanceCurrentTime(TDuration::Seconds(90));
        env.RestartCms();

        // Cant allow to restart ring when 2 restart 2 locked
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));
        // Can get node from locked ring
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
    }

    Y_UNIT_TEST(TestTwoOrMoreDisksFromGroupAtTheSameRequestBlock42)
    {
        TCmsTestEnv env(8);

        // It is impossible to get two or more permissions for one group in one request
        env.CheckPermissionRequest("user", true, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW_PARTIAL,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
        env.CheckPermissionRequest("user", true, true, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW_PARTIAL,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        // But it is possible for FORCE RESTART mode
        env.CheckPermissionRequest("user", true, true, false, true, MODE_FORCE_RESTART, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        // It's ok to get two permissions for one group if PartialPermissionAllowed is set to false
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, true, false, true, MODE_FORCE_RESTART, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        // Icorrect requests
        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
    }

    Y_UNIT_TEST(TestTwoOrMoreDisksFromGroupAtTheSameRequestMirror3dc)
    {
        TTestEnvOpts options(9);
        options.UseMirror3dcErasure = true;
        options.VDisks = 9;
        options.DataCenterCount = 3;

        TCmsTestEnv env(options);

        // It is impossible to get two or more permissions for one group in one request
        env.CheckPermissionRequest("user", true, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW_PARTIAL,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));
        env.CheckPermissionRequest("user", true, true, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW_PARTIAL,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        // But it is possible for FORCE RESTART mode
        env.CheckPermissionRequest("user", true, true, false, true, MODE_FORCE_RESTART, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(6), 60000000, "storage"));

        // It's ok to get two permissions for one group if PartialPermissionAllowed is set to false
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, true, false, true, MODE_FORCE_RESTART, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));

        // Incorrect requests
        env.CheckPermissionRequest("user", false, true, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(6), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(7), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, true, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));
    }

    Y_UNIT_TEST(TestProcessingQueue)
    {
        const ui32 nodes = 8;
        TCmsTestEnv env(nodes);
        env.CreateDefaultCmsPipe();

        auto makeRequest = [&env](ui32 nodeId) {
            auto ev = MakePermissionRequest("user", false, true, false,
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(nodeId), 60000000, "storage")
            );
            ev->Record.SetDuration(60000000);
            ev->Record.SetAvailabilityMode(MODE_FORCE_RESTART);
            env.SendToCms(ev.Release());
        };

        TActorId cmsActorId;
        {
            makeRequest(0);
            auto ev = env.GrabEdgeEvent<TEvCms::TEvPermissionResponse>(env.GetSender());
            cmsActorId = ev->Sender;
        }

        THolder<IEventHandle> delayedClusterInfo;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->Recipient == cmsActorId && ev->GetTypeRewrite() == TCms::TEvPrivate::EvClusterInfo) {
                delayedClusterInfo.Reset(ev.Release());
                return TTestActorRuntime::EEventAction::DROP;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        // We need to send messages in fixed order
        for (ui32 i = 0; i < nodes; ++i) {
            makeRequest(i);
        }

        if (!delayedClusterInfo) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayedClusterInfo](IEventHandle&) {
                return bool(delayedClusterInfo);
            });
            env.DispatchEvents(opts);
        }

        ui32 processQueueCount = 0;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->Recipient == cmsActorId && ev->GetTypeRewrite() == TCms::TEvPrivate::EvProcessQueue) {
                ++processQueueCount;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        env.Send(delayedClusterInfo.Release(), 0, true);

        // Check responses order
        for (ui32 i = 0; i < nodes; ++i) {
            auto ev = env.GrabEdgeEvent<TEvCms::TEvPermissionResponse>(env.GetSender());
            const auto &rec = ev->Get()->Record;

            UNIT_ASSERT_VALUES_EQUAL(rec.permissions_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rec.permissions()[0].GetAction().GetHost(), ToString(env.GetNodeId(i)));
        }

        // first request processed without EvProcessQueue
        UNIT_ASSERT_VALUES_EQUAL(processQueueCount, nodes - 1);
        env.DestroyDefaultCmsPipe();
    }

    Y_UNIT_TEST(TestLogOperationsRollback)
    {
        TCmsTestEnv env(24);

        const ui32 requestsCount = 8;

        env.SetLimits(0, 0, 3, 0);
        env.CreateDefaultCmsPipe();
        for (ui32 i = 0; i < requestsCount; ++i) {
            auto req = MakePermissionRequest("user", false, true, false,
                            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(i), 60000000, "storage"),
                            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(i + 8), 60000000, "storage"),
                            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(i + 16), 60000000, "storage"));
            req->Record.SetDuration(60000000);
            req->Record.SetAvailabilityMode(MODE_KEEP_AVAILABLE);

            env.SendToCms(req.Release());
        }
        env.DestroyDefaultCmsPipe();

        // Check responses order
        for (ui32 i = 0; i < requestsCount; ++i) {
            TAutoPtr<IEventHandle> handle;
            auto reply = env.GrabEdgeEventRethrow<TEvCms::TEvPermissionResponse>(handle);
            const auto &rec = reply->Record;

            UNIT_ASSERT_VALUES_EQUAL(rec.permissions_size(), 3);
            UNIT_ASSERT_VALUES_EQUAL(rec.status().code(), TStatus::ALLOW);
        }
    }

    Y_UNIT_TEST(RacyStartCollecting)
    {
        TCmsTestEnv env(8);
        env.CreateDefaultCmsPipe();

        auto makeRequest = [&env]() {
            auto ev = MakePermissionRequest("user", false, true, false,
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage")
            );
            ev->Record.SetDuration(60000000);
            ev->Record.SetAvailabilityMode(MODE_MAX_AVAILABILITY);
            env.SendToCms(ev.Release());
        };

        TActorId cmsActorId;
        {
            makeRequest();
            auto ev = env.GrabEdgeEvent<TEvCms::TEvPermissionResponse>(env.GetSender());
            cmsActorId = ev->Sender;
        }

        THolder<IEventHandle> delayedClusterInfo;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TCms::TEvPrivate::EvClusterInfo) {
                if (ev->Recipient == cmsActorId) {
                    delayedClusterInfo.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        makeRequest();
        if (!delayedClusterInfo) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayedClusterInfo](IEventHandle&) {
                return bool(delayedClusterInfo);
            });
            env.DispatchEvents(opts);
        }

        bool requestCaptured = false;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCms::EvPermissionRequest) {
                requestCaptured = true;
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        makeRequest();
        if (!requestCaptured) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&requestCaptured](IEventHandle&) {
                return requestCaptured;
            });
            env.DispatchEvents(opts);
        }

        env.Send(delayedClusterInfo.Release(), 0, true);
        bool processQueueCaptured = false;
        bool clusterInfoCaptured = false;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TCms::TEvPrivate::EvProcessQueue) {
                if (ev->Sender == cmsActorId || ev->Recipient == cmsActorId) {
                    processQueueCaptured = true;
                }
            } else if (ev->GetTypeRewrite() == TCms::TEvPrivate::EvClusterInfo) {
                if (ev->Recipient == cmsActorId) {
                    clusterInfoCaptured = true;
                    if (processQueueCaptured) {
                        delayedClusterInfo.Reset(ev.Release());
                        return TTestActorRuntime::EEventAction::DROP;
                    }
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        if (!delayedClusterInfo || !clusterInfoCaptured) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&delayedClusterInfo, &clusterInfoCaptured](IEventHandle&) {
                return delayedClusterInfo || clusterInfoCaptured;
            });
            env.DispatchEvents(opts);
        }

        requestCaptured = false;
        THolder<IEventHandle> delayedStartCollecting;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCms::EvPermissionRequest) {
                requestCaptured = true;
            } else if (ev->GetTypeRewrite() == TCms::TEvPrivate::EvStartCollecting) {
                if (ev->Sender == cmsActorId || ev->Recipient == cmsActorId) {
                    delayedStartCollecting.Reset(ev.Release());
                    return TTestActorRuntime::EEventAction::DROP;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        makeRequest();
        if (!requestCaptured || !delayedStartCollecting) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&requestCaptured, &delayedStartCollecting](IEventHandle&) {
                return requestCaptured && delayedStartCollecting;
            });
            env.DispatchEvents(opts);
        }

        bool startCollecting = false;
        env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TCms::TEvPrivate::EvStartCollecting) {
                if (ev->Sender == cmsActorId || ev->Recipient == cmsActorId) {
                    startCollecting = true;
                }
            }
            return TTestActorRuntime::EEventAction::PROCESS;
        });

        if (delayedClusterInfo) {
            env.Send(delayedClusterInfo.Release(), 0, true);
        }
        env.Send(delayedStartCollecting.Release(), 0, true);

        if (!startCollecting) {
            TDispatchOptions opts;
            opts.FinalEvents.emplace_back([&startCollecting](IEventHandle&) {
                return startCollecting;
            });
            env.DispatchEvents(opts);
        }

        env.DestroyDefaultCmsPipe();
    }

    Y_UNIT_TEST(WalleDrainDataHttpLifecycle)
    {
        const auto opts = TTestEnvOpts(8).WithSentinel();
        TCmsTestEnv env(opts);
        const auto nodeId = env.GetNodeId(0);

        // ok
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        // forbid another eviction request for same host
        const auto duplicate = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId, "true", "redeploy", "duplicate"));
        UNIT_ASSERT_C(duplicate.StartsWith("HTTP/1.1 400"), duplicate);
        env.CheckWalleListTasks(1);

        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "in-process", nodeId);
        env.CheckWalleListTasks("eviction", "in-process", nodeId);

        env.RestartCms();
        env.CheckWalleCheckTask("eviction", TStatus::DISALLOW_TEMP, nodeId);
        // "move" vdisks
        SetVDisksMoved(env, opts, nodeId, true);

        // prepared
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "ok", nodeId);
        // A retained eviction request with no pending actions is already approved.
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "ok", nodeId);
        env.CheckWalleListTasks("eviction", "ok", nodeId);

        const auto response = SendWalleHttpRequest(env, HTTP_METHOD_DELETE, "/api/walle/v11/tasks/eviction");
        UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 204"), response);
        env.CheckWalleListTasks(0);

        // allow immediately
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "ok", nodeId);
        // check markers after restart
        env.RestartCms();
        env.CheckWalleCheckTask("eviction", TStatus::ALLOW, nodeId);
        const auto duplicateAfterRestart = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId, "true", "redeploy", "duplicate"));
        UNIT_ASSERT_C(duplicateAfterRestart.StartsWith("HTTP/1.1 400"), duplicateAfterRestart);
        env.CheckWalleListTasks(1);
        env.CheckWalleRemoveTask("eviction");

        // restore vdisks
        SetVDisksMoved(env, opts, nodeId, false);
        // prepare
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        // reject until prepared
        env.CheckWalleRemoveTask("eviction");
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        env.CheckWalleRemoveTask("eviction");
        env.CheckWalleListTasks(0);
    }

    Y_UNIT_TEST(WalleHostDrainAllowsStaticVDisksToRemain)
    {
        // Without WithDynamicGroups(), all generated groups are static.
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        const auto nodeId = env.GetNodeId(0);
        const auto &vdisks = TFakeNodeWhiteboardService::Info[nodeId].VDiskStateInfo;
        UNIT_ASSERT(!vdisks.empty());
        for (const auto &entry : vdisks) {
            UNIT_ASSERT(TClusterInfo::IsStaticGroupVDisk(entry.first));
        }

        // The default configuration retains the existing behavior.
        auto config = env.GetCmsConfig();
        UNIT_ASSERT(!config.GetHostDrainAllowStaticToRemain());
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);

        // Configuration changes also apply to pending tasks and survive a CMS restart.
        config.SetHostDrainAllowStaticToRemain(true);
        env.SetCmsConfig(config);
        env.RestartCms();
        UNIT_ASSERT(env.GetCmsConfig().GetHostDrainAllowStaticToRemain());
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "ok", nodeId);
        env.CheckWalleRemoveTask("eviction");

        config.SetHostDrainAllowStaticToRemain(false);
        env.SetCmsConfig(config);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        env.CheckWalleListTasks(0);
    }

    Y_UNIT_TEST(WalleHostDrainWaitsForDynamicVDisks)
    {
        const auto opts = TTestEnvOpts(8).WithSentinel().WithDynamicGroups();
        TCmsTestEnv env(opts);
        const auto nodeId = env.GetNodeId(0);
        auto config = env.GetCmsConfig();
        config.SetHostDrainAllowStaticToRemain(true);
        env.SetCmsConfig(config);

        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);

        // Report only dynamic VDisks as evacuated; the static VDisk stays on the host.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto &vdisks = TFakeNodeWhiteboardService::Info.at(nodeId).VDiskStateInfo;
            const auto initialCount = vdisks.size();
            for (auto it = vdisks.begin(); it != vdisks.end();) {
                if (TClusterInfo::IsDynamicGroupVDisk(it->first)) {
                    it = vdisks.erase(it);
                } else {
                    ++it;
                }
            }
            UNIT_ASSERT(!vdisks.empty());
            UNIT_ASSERT(vdisks.size() < initialCount);

            auto &config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
            for (int i = config.VSlotSize() - 1; i >= 0; --i) {
                const auto &slot = config.GetVSlot(i);
                if (slot.GetVSlotId().GetNodeId() == nodeId
                    && TGroupID(slot.GetGroupId()).ConfigurationType() == EGroupConfigurationType::Dynamic) {
                    config.MutableVSlot()->DeleteSubrange(i, 1);
                }
            }
            for (auto &group : *config.MutableGroup()) {
                if (TGroupID(group.GetGroupId()).ConfigurationType() != EGroupConfigurationType::Dynamic) {
                    continue;
                }
                for (int i = group.VSlotIdSize() - 1; i >= 0; --i) {
                    if (group.GetVSlotId(i).GetNodeId() == nodeId) {
                        group.MutableVSlotId()->DeleteSubrange(i, 1);
                    }
                }
            }
        }
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "ok", nodeId);
        env.CheckWalleRemoveTask("eviction");
    }

    Y_UNIT_TEST(WalleHostDrainWaitsForDonorRelease)
    {
        TCmsTestEnv env(TTestEnvOpts(9).WithSentinel().WithDynamicGroups());
        const ui32 source = env.GetNodeId(0);
        const ui32 target = env.GetNodeId(8);
        const auto targetPDisk = env.PDiskId(8);

        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(source)), "in-process", source);

        // Move current group members to a spare node, keeping dynamic donors on the source.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
            for (auto& slot : *config.MutableVSlot()) {
                const ui32 oldNode = slot.GetVSlotId().GetNodeId();
                const TVDiskID oldId(slot.GetGroupId(), slot.GetGroupGeneration(),
                    slot.GetFailRealmIdx(), slot.GetFailDomainIdx(), slot.GetVDiskIdx());
                auto& oldStates = TFakeNodeWhiteboardService::Info.at(oldNode).VDiskStateInfo;
                auto state = oldStates.at(oldId);
                oldStates.erase(oldId);

                if (oldNode == source) {
                    if (!TClusterInfo::IsStaticGroupVDisk(oldId)) {
                        auto* donor = slot.AddDonors();
                        donor->MutableVSlotId()->CopyFrom(slot.GetVSlotId());
                        VDiskIDFromVDiskID(oldId, donor->MutableVDiskId());
                    }
                    slot.MutableVSlotId()->SetNodeId(target);
                    slot.MutableVSlotId()->SetPDiskId(targetPDisk.DiskId);
                    state.SetReplicated(false);
                }

                slot.SetGroupGeneration(oldId.GroupGeneration + 1);
                auto newId = oldId;
                ++newId.GroupGeneration;
                VDiskIDFromVDiskID(newId, state.MutableVDiskId());
                state.SetPDiskId(slot.GetVSlotId().GetPDiskId());
                state.SetVDiskSlotId(slot.GetVSlotId().GetVSlotId());
                TFakeNodeWhiteboardService::Info.at(slot.GetVSlotId().GetNodeId()).VDiskStateInfo[newId] = state;
            }
            for (auto& group : *config.MutableGroup()) {
                group.SetGroupGeneration(group.GetGroupGeneration() + 1);
                for (auto& slot : *group.MutableVSlotId()) {
                    if (slot.GetNodeId() == source) {
                        slot.SetNodeId(target);
                        slot.SetPDiskId(targetPDisk.DiskId);
                    }
                }
            }
        }

        // The donor inventory comes from BSC even when the source reports no VDisks.
        env.Register(CreateInfoCollector(env.GetSender(), TDuration::Minutes(1)));
        TAutoPtr<IEventHandle> handle;
        const auto* reply = env.GrabEdgeEventRethrow<TCms::TEvPrivate::TEvClusterInfo>(handle);
        UNIT_ASSERT(reply->Success);
        UNIT_ASSERT(reply->Info->Node(source).VDisks.empty());
        UNIT_ASSERT_VALUES_EQUAL(reply->Info->Node(source).DonorVDisks.size(), 3);
        for (const auto& id : reply->Info->Node(source).DonorVDisks) {
            UNIT_ASSERT(!TClusterInfo::IsStaticGroupVDisk(id));
            UNIT_ASSERT(!reply->Info->HasVDisk(id));
        }
        // Requests without evacuation do not wait for donors.
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(source, "false")), "ok", source);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(source)), "in-process", source);
        env.RestartCms();
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "in-process", source);

        // Wait for BSC to release the donors, even if whiteboard already reports replication complete.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            for (auto& [id, state] : TFakeNodeWhiteboardService::Info.at(target).VDiskStateInfo) {
                state.SetReplicated(true);
            }
        }
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"),
            "in-process", source);
        // BSC may release donors before replacement replication finishes; CMS waits only for donor release.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            for (auto& [id, state] : TFakeNodeWhiteboardService::Info.at(target).VDiskStateInfo) {
                state.SetReplicated(false);
            }
            auto& config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
            for (auto& slot : *config.MutableVSlot()) {
                slot.ClearDonors();
            }
        }
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"), "ok", source);
        env.CheckWalleRemoveTask("eviction");
    }

    Y_UNIT_TEST(WalleHostDrainWaitsForStaticDonorRelease)
    {
        TCmsTestEnv env(MakeWalleStaticGroupTestOptions(false));
        const auto source = env.GetNodeId(0);
        const auto target = env.GetNodeId(8);
        const auto relocatedId = SimulateStaticVDiskRelocation(0, source, target);
        auto cmsConfig = env.GetCmsConfig();
        cmsConfig.SetHostDrainAllowStaticToRemain(true);
        env.SetCmsConfig(cmsConfig);

        // Allowing static VDisks to remain must not bypass waiting for donors.
        const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(source));
        CheckWalleHttpTask(response, "in-process", source);
        UNIT_ASSERT_C(ParseHttpOkJson(response)["message"].GetString().Contains("Donor VDisks release"), response);

        NKikimrWhiteboard::TVDiskStateInfo donorState;
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& states = TFakeNodeWhiteboardService::Info.at(source).VDiskStateInfo;
            for (auto it = states.begin(); it != states.end();) {
                if (it->second.GetDonorMode()) {
                    donorState = it->second;
                    it = states.erase(it);
                } else {
                    ++it;
                }
            }
        }

        UNIT_ASSERT(donorState.GetDonorMode());
        // A Whiteboard reply without the VDisk still listed by BSC does not confirm donor release.
        const auto waitingResponse = SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction");
        CheckWalleHttpTask(waitingResponse, "in-process", source);
        UNIT_ASSERT_C(ParseHttpOkJson(waitingResponse)["message"].GetString().Contains("Waiting for VDisk status from host"), waitingResponse);

        // Whiteboard may report the state from before relocation, while BSC already reports the new placement.
        // BSC still reports the donor, so DonorMode=false does not confirm donor release.
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            donorState.SetDonorMode(false);
            const auto donorId = VDiskIDFromVDiskID(donorState.GetVDiskId());
            TFakeNodeWhiteboardService::Info.at(source).VDiskStateInfo.emplace(donorId, donorState);
            UNIT_ASSERT(!TFakeNodeWhiteboardService::Info.at(target).VDiskStateInfo.at(relocatedId).GetReplicated());
        }
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"), "in-process", source);
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto& config = *TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig();
            for (auto& slot : *config.MutableVSlot()) {
                if (slot.GetGroupId() == relocatedId.GroupID.GetRawId()) {
                    slot.ClearDonors();
                }
            }
            TFakeNodeWhiteboardService::Info.at(source).VDiskStateInfo.at(
                VDiskIDFromVDiskID(donorState.GetVDiskId())).SetDonorMode(true);
        }
        // Whiteboard alone is enough to keep waiting for the donor.
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"), "in-process", source);
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            TFakeNodeWhiteboardService::Info.at(source).VDiskStateInfo.at(
                VDiskIDFromVDiskID(donorState.GetVDiskId())).SetDonorMode(false);
        }
        // Neither source reports a donor; physical removal of the old slot is not required.
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"), "ok", source);
        env.CheckWalleRemoveTask("eviction");
    }

    Y_UNIT_TEST(WalleHostDrainWaitsForWhiteboard)
    {
        const auto opts = MakeWalleStaticGroupTestOptions(false);
        TCmsTestEnv env(opts);
        const auto source = env.GetNodeId(0);
        const auto spare = env.GetNodeId(8);
        auto config = env.GetCmsConfig();
        config.SetHostDrainAllowStaticToRemain(true);
        // Finish collection before the Walle task check times out.
        config.SetInfoCollectionTimeout(TDuration::Seconds(1).GetValue());
        env.SetCmsConfig(config);

        bool dropSourceResponse = true;
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvWhiteboard::EvVDiskStateResponse
                && ((ev->Sender.NodeId() == source && dropSourceResponse) || ev->Sender.NodeId() == spare)) {
                return TTestActorRuntime::EEventAction::DROP;
            }
            return prev(ev);
        });

        const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(source));
        CheckWalleHttpTask(response, "in-process", source);
        UNIT_ASSERT_C(ParseHttpOkJson(response)["message"].GetString().Contains("Waiting for VDisk status from host"), response);

        // Only the requested host needs complete VDisk information for this check.
        dropSourceResponse = false;
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction"), "ok", source);
        env.CheckWalleRemoveTask("eviction");
        env.SetObserverFunc(prev);

        // An evacuated host can be rebooted without a Whiteboard reply, even when it is down.
        config.SetHostDrainAllowStaticToRemain(false);
        env.SetCmsConfig(config);
        SetVDisksMoved(env, opts, source, true);
        TFakeNodeWhiteboardService::Info.at(source).Connected = false;
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(source, "true", "reboot")), "ok", source);
    }

    Y_UNIT_TEST(WalleHostDrainPreservesStaticGroupAvailabilityBlock42)
    {
        TestWalleHostDrainPreservesStaticGroupAvailability(false);
    }

    Y_UNIT_TEST(WalleHostDrainPreservesStaticGroupAvailabilityMirror3dc)
    {
        TestWalleHostDrainPreservesStaticGroupAvailability(true);
    }

    Y_UNIT_TEST(WalleHostDrainChecksAvailabilityDuringStaticVDiskRelocationBlock42)
    {
        TestWalleHostDrainChecksAvailabilityDuringStaticVDiskRelocation(false);
    }

    Y_UNIT_TEST(WalleHostDrainChecksAvailabilityDuringStaticVDiskRelocationMirror3dc)
    {
        TestWalleHostDrainChecksAvailabilityDuringStaticVDiskRelocation(true);
    }

    Y_UNIT_TEST(WalleDrainDataDryRun)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        const auto nodeId = env.GetNodeId(0);

        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        env.CheckWalleListTasks(0);
        // DryRun must not leave a marker that rejects a real eviction request.
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        env.CheckWalleRemoveTask("eviction");
    }

    Y_UNIT_TEST(WalleDrainDataValidation)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        const auto nodeId = env.GetNodeId(0);

        for (const TString drainData : {"1", "null", "{}", "[]", R"("")", R"("true")", R"("false")", R"("full")"}) {
            const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
                MakeWalleDrainDataJson(nodeId, drainData));
            UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 400"), response);
            UNIT_ASSERT_C(response.Contains("drain_data must be a boolean"), response);
        }
        for (const TString action : {"prepare", "deactivate", "change-disk"}) {
            const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
                MakeWalleDrainDataJson(nodeId, "true", action));
            UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 400"), response);
        }
        const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            Sprintf(R"({"id":"eviction","action":"redeploy","hosts":["%u","%u"],"drain_data":true})",
                nodeId, env.GetNodeId(1)));
        UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 400"), response);
        env.CheckWalleListTasks(0);

        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            Sprintf(R"({"id":"ordinary","action":"redeploy","hosts":["%u"]})", nodeId)), "ok", nodeId);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(nodeId, "false")), "ok", nodeId);
    }

    Y_UNIT_TEST(WalleDrainDataRequiresCmsSupport)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        const auto nodeId = env.GetNodeId(0);

        ui32 createRequests = 0;
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvTabletPipe::EvClientConnected) {
                auto *msg = ev->Get<TEvTabletPipe::TEvClientConnected>();
                if (msg->TabletId == MakeCmsID()) {
                    // Older CMS tablets do not provide version information on connection.
                    msg->VersionInfo.clear();
                }
            } else if (ev->GetTypeRewrite() == TEvCms::EvWalleCreateTaskRequest) {
                ++createRequests;
            }
            return prev(ev);
        });

        for (const TString uri : {"/api/walle/v11/tasks", "/api/walle/v11/tasks?dry_run=true"}) {
            const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, uri, MakeWalleDrainDataJson(nodeId));
            UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 400"), response);
            UNIT_ASSERT_C(response.Contains("CMS does not support drain_data"), response);
        }
        UNIT_ASSERT_VALUES_EQUAL(createRequests, 0);
        env.CheckWalleListTasks(0);
        env.CheckListPermissions(WALLE_CMS_USER, 0);
        env.CheckListRequests(WALLE_CMS_USER, 0);

        // Ordinary tasks do not require the support check.
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            MakeWalleDrainDataJson(nodeId, "false")), "ok", nodeId);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks?dry_run=true",
            Sprintf(R"({"id":"ordinary","action":"redeploy","hosts":["%u"]})", nodeId)), "ok", nodeId);
        UNIT_ASSERT_VALUES_EQUAL(createRequests, 2);
    }

    Y_UNIT_TEST(WalleDrainDataDisabledEvictVDisks)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        const auto nodeId = env.GetNodeId(0);

        auto config = env.GetCmsConfig();
        config.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::DISABLED);
        env.SetCmsConfig(config);
        const auto disabledRequest = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId));
        UNIT_ASSERT_C(disabledRequest.StartsWith("HTTP/1.1 500"), disabledRequest);
        UNIT_ASSERT_C(disabledRequest.Contains("Evict vdisks is disabled in Sentinel"), disabledRequest);
        env.CheckWalleListTasks(0);

        // Evict VDisks
        config.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::FAULTY);
        env.SetCmsConfig(config);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);

        // Disable VDisks eviction
        config.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::DISABLED);
        env.SetCmsConfig(config);
        const auto failedCheck = SendWalleHttpRequest(env, HTTP_METHOD_GET, "/api/walle/v11/tasks/eviction");
        UNIT_ASSERT_C(failedCheck.StartsWith("HTTP/1.1 500"), failedCheck);
        UNIT_ASSERT_C(failedCheck.Contains("Evict vdisks is disabled in Sentinel"), failedCheck);
        env.CheckWalleListTasks("eviction", "in-process", nodeId);

        // The pending task can still be checked and cancelled after a restart.
        env.RestartCms();
        env.CheckWalleCheckTask("eviction", TStatus::ERROR);
        env.CheckWalleListTasks("eviction", "in-process", nodeId);
        const auto removed = SendWalleHttpRequest(env, HTTP_METHOD_DELETE, "/api/walle/v11/tasks/eviction");
        UNIT_ASSERT_C(removed.StartsWith("HTTP/1.1 204"), removed);
        env.CheckWalleListTasks(0);

        // Enable VDisks eviction again; cancellation must have removed the host marker.
        config.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::FAULTY);
        env.SetCmsConfig(config);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "in-process", nodeId);
        env.CheckWalleRemoveTask("eviction");
    }

    Y_UNIT_TEST(WalleDrainDataCleanupAfterRestart)
    {
        const auto opts = TTestEnvOpts(8).WithSentinel();
        TCmsTestEnv env(opts);
        const auto nodeId = env.GetNodeId(0);
        SetVDisksMoved(env, opts, nodeId, true);

        // Stop before storing the Walle task, after its permission has been saved.
        bool storeTaskDropped = false;
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvCms::EvStoreWalleTask) {
                storeTaskDropped = true;
                return TTestActorRuntime::EEventAction::DROP;
            }
            return prev(ev);
        });

        TFakeMonHttpRequest httpRequest(HTTP_METHOD_POST, "/api/walle/v11/tasks", {},
            MakeWalleDrainDataJson(nodeId));
        const auto edge = env.AllocateEdgeActor();
        auto event = IEventHandle::Downcast<NMon::TEvHttpInfo>(IEventHandle::New(
            TActorId(), edge, NActors::NewEvent<NMon::TEvHttpInfo>(httpRequest)));
        env.Register(CreateWalleApiHandler(event));

        TDispatchOptions dispatchOpts;
        dispatchOpts.FinalEvents.emplace_back([&](IEventHandle&) { return storeTaskDropped; });
        env.DispatchEvents(dispatchOpts);
        env.SetObserverFunc(prev);
        UNIT_ASSERT(storeTaskDropped);

        env.CheckListPermissions(WALLE_CMS_USER, 1);
        const auto requests = env.CheckListRequests(WALLE_CMS_USER, 1);
        UNIT_ASSERT_VALUES_EQUAL(requests.GetRequests(0).ActionsSize(), 0);
        env.CheckWalleListTasks(0);

        // The HTTP handler retries the original POST after CMS restarts.
        // Cleanup must remove the old host marker so that this retry can succeed.
        env.RestartCms();
        TAutoPtr<IEventHandle> handle;
        const auto *response = env.GrabEdgeEventRethrow<NMon::TEvHttpInfoRes>(handle);
        UNIT_ASSERT(response);
        CheckWalleHttpTask(response->Answer, "ok", nodeId);
        env.CheckListRequests(WALLE_CMS_USER, 1);
        env.CheckListPermissions(WALLE_CMS_USER, 1);
        env.CheckWalleListTasks("eviction", "ok", nodeId);

        // Removing the retried task must allow another evacuation request.
        env.CheckWalleRemoveTask("eviction");
        env.CheckListRequests(WALLE_CMS_USER, 0);
        env.CheckListPermissions(WALLE_CMS_USER, 0);
        env.CheckWalleListTasks(0);
        CheckWalleHttpTask(SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(nodeId)), "ok", nodeId);
        env.CheckWalleRemoveTask("eviction");
    }

    Y_UNIT_TEST(WalleDrainDataRequiresSentinel)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithoutSentinel());
        const auto response = SendWalleHttpRequest(env, HTTP_METHOD_POST, "/api/walle/v11/tasks",
            MakeWalleDrainDataJson(env.GetNodeId(0)));
        UNIT_ASSERT_C(response.StartsWith("HTTP/1.1 500"), response);
        UNIT_ASSERT_C(response.Contains("Unable to evict vdisks while Sentinel (self heal) is disabled"), response);
        env.CheckWalleListTasks(0);
    }

    Y_UNIT_TEST(VDisksEvictionShouldFailWhileSentinelIsDisabled)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithoutSentinel());
        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000)
            ),
            TStatus::ERROR
        );
    }

    Y_UNIT_TEST(VDisksEvictionUnknownHostLeavesNoRequest)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        auto reply = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::SHUTDOWN_HOST, "unknown-host", 60000000)),
            TStatus::NO_SUCH_HOST);
        UNIT_ASSERT_VALUES_EQUAL(reply.PermissionsSize(), 0);
        env.CheckListRequests("user", 0);
        env.RestartCms();
        env.CheckListRequests("user", 0);
    }

    Y_UNIT_TEST(VDisksEvictionShouldFailOnUnsupportedAction)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::REPLACE_DEVICES, env.GetNodeId(0), 60000000, env.PDiskName(0))
            ),
            TStatus::WRONG_REQUEST
        );
    }

    Y_UNIT_TEST(VDisksEvictionShouldFailOnMultipleActions)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithSentinel());
        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000),
                MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000)
            ),
            TStatus::WRONG_REQUEST
        );
    }

    Y_UNIT_TEST(VDisksEviction)
    {
        auto opts = TTestEnvOpts(8).WithSentinel();
        TCmsTestEnv env(opts);
        env.SetLogPriority(NKikimrServices::CMS, NLog::PRI_DEBUG);

        // ok
        auto request1 = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::DISALLOW_TEMP
        );
        // forbid another prepare request for same host
        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::WRONG_REQUEST
        );

        // "move" vdisks
        auto& node = TFakeNodeWhiteboardService::Info[env.GetNodeId(0)];
        node.VDisksMoved = true;
        node.VDiskStateInfo.clear();
        env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);

        // prepared
        auto permission1 = env.CheckRequest("user", request1.GetRequestId(), false, TStatus::ALLOW, 1);
        env.CheckRejectRequest("user", request1.GetRequestId(), false, TStatus::WRONG_REQUEST);
        env.CheckDonePermission("user", permission1.GetPermissions(0).GetId());

        // allow immediately
        auto request2 = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::ALLOW
        );
        UNIT_ASSERT_VALUES_EQUAL(request2.PermissionsSize(), 1);

        // check markers after restart
        env.RestartCms();
        env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::WRONG_REQUEST
        );

        env.CheckRejectRequest("user", request2.GetRequestId(), false, TStatus::WRONG_REQUEST);
        env.CheckDonePermission("user", request2.GetPermissions(0).GetId());

        // restore vdisks
        node.VDisksMoved = false;
        env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);

        // prepare
        auto request3 = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::DISALLOW_TEMP
        );

        // reject until prepared
        env.CheckRejectRequest("user", request3.GetRequestId());
    }

    Y_UNIT_TEST(AllVDisksEvictionInRack)
    {
        auto opts = TTestEnvOpts(8)
            .WithSentinel()
            .WithNodeLocationCallback([](ui32 nodeId) {
                NActorsInterconnect::TNodeLocation location;
                location.SetRack(ToString(nodeId / 2 + 1));
                return TNodeLocation(location); // Node = [0, 1, 2, 3, 4, 5, 6, 7]
                                                // Rack = [1, 1, 2, 2, 3, 3, 4, 4]
            });
        TCmsTestEnv env(opts);
        env.SetLogPriority(NKikimrServices::CMS, NLog::PRI_DEBUG);

        // Evict all VDisks from rack 1
        auto request1 = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::DISALLOW_TEMP // ok, waiting for move VDisks
        );
        auto request2 = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 600000000, "storage")
            ),
            TStatus::DISALLOW_TEMP // ok, waiting for move VDisks
        );

        // Check that FAULTY BSC requests are sent
        env.CheckBSCUpdateRequests({ env.GetNodeId(0), env.GetNodeId(1) }, NKikimrBlobStorage::FAULTY);

        // "Move" VDisks from rack 1
        auto& node1 = TFakeNodeWhiteboardService::Info[env.GetNodeId(0)];
        node1.VDisksMoved = true;
        node1.VDiskStateInfo.clear();
        auto& node2 = TFakeNodeWhiteboardService::Info[env.GetNodeId(1)];
        node2.VDisksMoved = true;
        node2.VDiskStateInfo.clear();
        env.RegenerateBSConfig(TFakeNodeWhiteboardService::Config.MutableResponse()->MutableStatus(0)->MutableBaseConfig(), opts);

        auto permission1 = env.CheckRequest("user", request1.GetRequestId(), false, TStatus::ALLOW, 1);
        auto permission2 = env.CheckRequest("user", request2.GetRequestId(), false, TStatus::ALLOW, 1);
        env.CheckDonePermission("user", permission1.GetPermissions(0).GetId());
        env.CheckDonePermission("user", permission2.GetPermissions(0).GetId());
    }

    Y_UNIT_TEST(DisabledEvictVDisks)
    {
        auto opts = TTestEnvOpts(8).WithSentinel();
        TCmsTestEnv env(opts);
        env.SetLogPriority(NKikimrServices::CMS, NLog::PRI_DEBUG);

        // Make transition faster for tests purposes
        auto cmsConfig = env.GetCmsConfig();
        cmsConfig.MutableSentinelConfig()->SetDefaultStateLimit(1);
        env.SetCmsConfig(cmsConfig);

        // Evict VDisks
        auto request = env.CheckPermissionRequest(
            MakePermissionRequest(TRequestOptions("user").WithEvictVDisks(),
                MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 600000000, "storage")
            ),
            TStatus::DISALLOW_TEMP // ok, waiting for move VDisks
        );

        // Check that FAULTY BSC request is sent
        env.CheckBSCUpdateRequests({ env.GetNodeId(0) }, NKikimrBlobStorage::FAULTY);

        // Disable VDisks eviction
        cmsConfig.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::DISABLED);
        env.SetCmsConfig(cmsConfig);

        // Check that ACTIVE BSC request is sent
        env.CheckBSCUpdateRequests({ env.GetNodeId(0) }, NKikimrBlobStorage::ACTIVE);

        // Check that CMS returns ERROR when VDisks eviction is disabled
        env.CheckRequest("user", request.GetRequestId(), false, TStatus::ERROR, 0);

        // Enable VDisks eviction again
        cmsConfig.MutableSentinelConfig()->SetEvictVDisksStatus(NKikimrCms::TCmsConfig::TSentinelConfig::FAULTY);
        env.SetCmsConfig(cmsConfig);

        // Check that FAULTY BSC request is sent again
        env.CheckBSCUpdateRequests({ env.GetNodeId(0) }, NKikimrBlobStorage::FAULTY);
        env.CheckRequest("user", request.GetRequestId(), false, TStatus::DISALLOW_TEMP, 0);
        env.CheckRejectRequest("user", request.GetRequestId());
    }

    Y_UNIT_TEST(EmergencyDuringRollingRestart)
    {
        TCmsTestEnv env(8);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Emergency request
        auto emergency = env.CheckPermissionRequest
            ("user", true, false, true, true, -100, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));

        // Rolling restart is blocked by emergency request
        env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::DISALLOW_TEMP, 0);

        // Done with emergency request
        env.CheckDonePermission("user", emergency.GetPermissions(0).GetId());

        // Rolling restart can continue
        env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
    }

    Y_UNIT_TEST(ScheduledEmergencyDuringRollingRestart)
    {
        TCmsTestEnv env(8);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Emergency request
        auto emergency = env.CheckPermissionRequest
            ("user", true, false, true, true, -100, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Rolling restart is blocked by emergency request
        env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::DISALLOW_TEMP, 0);

        // Emergency request is not blocked
        emergency = env.CheckRequest("user", emergency.GetRequestId(), false, TStatus::ALLOW, 1);

        // Done with emergency request
        env.CheckDonePermission("user", emergency.GetPermissions(0).GetId());

        // Rolling restart can continue
        env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
    }

    Y_UNIT_TEST(WalleRequestDuringRollingRestart)
    {
        TCmsTestEnv env(8);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Wall-E task is blocked by rolling restart
        env.CheckWalleCreateTask("task-1", "reboot", false, TStatus::DISALLOW_TEMP, env.GetNodeId(1));

        // Rolling restart is not blocked
        rollingRestart = env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Done with restarting second node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Wall-E task can continue
        env.CheckWalleCheckTask("task-1", TStatus::ALLOW, env.GetNodeId(1));
    }

    Y_UNIT_TEST(ScheduledWalleRequestDuringRollingRestart)
    {
        TCmsTestEnv env(8);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Wall-E task is blocked by rolling restart
        env.CheckWalleCreateTask("task-1", "reboot", false, TStatus::DISALLOW_TEMP, env.GetNodeId(1));

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Wall-E task is stil blocked
        env.CheckWalleCheckTask("task-1", TStatus::DISALLOW_TEMP, env.GetNodeId(1));

        // Rolling restart is not blocked
        rollingRestart = env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Done with restarting second node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Wall-E task can continue
        env.CheckWalleCheckTask("task-1", TStatus::ALLOW, env.GetNodeId(1));
    }

    Y_UNIT_TEST(EnableCMSRequestPrioritiesFeatureFlag)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithoutEnableCMSRequestPriorities());
        // Start rolling restart with specified priority
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::WRONG_REQUEST,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));

        const TString expectedReason = "Unsupported: feature flag EnableCMSRequestPriorities is off";
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.GetStatus().GetReason(), expectedReason);
    }

    Y_UNIT_TEST(SamePriorityRequest)
    {
        TCmsTestEnv env(8);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Issue same priority request
        auto samePriorityRequest = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Rolling restart is not blocked by same priority request
        rollingRestart = env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Done with restarting second node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Same priority can continue
        env.CheckRequest("user", samePriorityRequest.GetRequestId(), false, TStatus::ALLOW, 1);
    }

    Y_UNIT_TEST(SamePriorityRequest2)
    {
        TCmsTestEnv env(8);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Issue same priority request
        auto samePriorityRequest = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Request is not blocked by rolling restart of same priority
        samePriorityRequest = env.CheckRequest("user", samePriorityRequest.GetRequestId(), false, TStatus::ALLOW, 1);
        UNIT_ASSERT_VALUES_EQUAL(samePriorityRequest.PermissionsSize(), 1);

        // Done with same priority request permissions
        env.CheckDonePermission("user", samePriorityRequest.GetPermissions(0).GetId());

        // Rolling restart can continue
        env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
    }

    Y_UNIT_TEST(PriorityRange)
    {
        TCmsTestEnv env(8);

        const TString expectedReason = "Priority value is out of range";

        // Out of range priority
        auto request = env.CheckPermissionRequest
            ("user", true, false, true, true, -101, TStatus::WRONG_REQUEST,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(request.GetStatus().GetReason(), expectedReason);

        // Out of range priority
        request = env.CheckPermissionRequest
            ("user", true, false, true, true, 101, TStatus::WRONG_REQUEST,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(request.GetStatus().GetReason(), expectedReason);
    }

    Y_UNIT_TEST(WalleTasksDifferentPriorities)
    {
        TCmsTestEnv env(8);

        // Without node limits
        NKikimrCms::TCmsConfig config;
        config.MutableClusterLimits()->SetDisabledNodesLimit(0);
        config.MutableClusterLimits()->SetDisabledNodesRatioLimit(0);
        env.SetCmsConfig(config);

        // Start rolling restart
        auto rollingRestart = env.CheckPermissionRequest
            ("user", true, false, true, true, -80, TStatus::ALLOW_PARTIAL,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Done with restarting first node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Rolling restart is continue
        rollingRestart = env.CheckRequest("user", rollingRestart.GetRequestId(), false, TStatus::ALLOW, 1);
        UNIT_ASSERT_VALUES_EQUAL(rollingRestart.PermissionsSize(), 1);

        // Wall-E soft maintainance task is blocked by rolling restart
        env.CheckWalleCreateTask("task-1", "temporary-unreachable", false, TStatus::DISALLOW_TEMP, env.GetNodeId(2));

        // Wall-E reboot task is blocked by rolling restart
        env.CheckWalleCreateTask("task-2", "reboot", false, TStatus::DISALLOW_TEMP, env.GetNodeId(1));

        // Done with restarting second node
        env.CheckDonePermission("user", rollingRestart.GetPermissions(0).GetId());

        // Wall-E soft maintainance task is blocked by Wall-E reboot task
        env.CheckWalleCheckTask("task-1", TStatus::DISALLOW_TEMP, env.GetNodeId(2));

        // Wall-E reboot task can continue
        env.CheckWalleCheckTask("task-2", TStatus::ALLOW, env.GetNodeId(1));

        // Done with Wall-E reboot task
        env.CheckWalleRemoveTask("task-2");

        // Wall-E soft maintainance task can continue
        env.CheckWalleCheckTask("task-1", TStatus::ALLOW, env.GetNodeId(2));
    }

    void ChangePileMap(TEvInterconnect::TEvNodesInfo::TPtr* ev) {
        UNIT_ASSERT((*ev)->Get()->PileMap);
        auto nodes = MakeIntrusive<TIntrusiveVector<TEvInterconnect::TNodeInfo>>((*ev)->Get()->Nodes);
        auto pileMap = std::make_shared<TEvInterconnect::TEvNodesInfo::TPileMap>(*(*ev)->Get()->PileMap);
        for (const auto& node : *nodes) {
            pileMap->at(node.NodeId % pileMap->size()).push_back(node.NodeId);
        }
        for (auto& node : *nodes) {
            NActorsInterconnect::TNodeLocation pb;
            node.Location.Serialize(&pb, true);
            pb.SetBridgePileName("r" + ToString(node.NodeId % pileMap->size()));
            node.Location = TNodeLocation(pb);
        }

        auto newEv = IEventHandle::Downcast<TEvInterconnect::TEvNodesInfo>(
            IEventHandle::New((*ev)->Recipient, (*ev)->Sender, NActors::NewEvent<TEvInterconnect::TEvNodesInfo>(nodes, pileMap))
        );
        ev->Swap(newEv);
    }

    Y_UNIT_TEST(BridgeModeCollectInfo)
    {
        TTestEnvOpts opts(16);
        TCmsTestEnv env(opts.WithBridgeMode());
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                auto *x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                ChangePileMap(x);
            }
            return prev(ev);
        });
        env.Register(CreateInfoCollector(env.GetSender(), TDuration::Minutes(1)));

        TAutoPtr<IEventHandle> handle;
        auto reply = env.GrabEdgeEventRethrow<TCms::TEvPrivate::TEvClusterInfo>(handle);
        UNIT_ASSERT(reply);
        const auto &info = *reply->Info;
        UNIT_ASSERT(info.IsBridgeMode);
        UNIT_ASSERT_EQUAL(info.NodeIdToPileId.size(), 16);
        UNIT_ASSERT_EQUAL(info.BSGroupsCount(), 8);
        for (const auto& [_, group] : info.AllBSGroups()) {
            // Checking (group.VDisks.size() > 0) means there are no proxy groups.
            UNIT_ASSERT(group.VDisks.size() > 0);
        }
        for (const auto [nodeId, pileId] : info.NodeIdToPileId) {
            // In ChangePileMap, nodes are distributed among piles based on the parity.
            UNIT_ASSERT(nodeId % opts.PileCount == pileId);
        }
        for (const auto& [nodeId, node] : info.AllNodes()) {
            UNIT_ASSERT(node->PileId);
            UNIT_ASSERT_EQUAL(nodeId % opts.PileCount, node->PileId);
        }

        auto state = env.RequestState();
        for (const auto& host : state.GetHosts()) {
            const ui32 correctPileId = host.GetNodeId() % opts.PileCount;
            if (correctPileId != 0) {
                UNIT_ASSERT(host.GetPileId());
                UNIT_ASSERT_EQUAL(correctPileId, host.GetPileId());
            }
            const auto bridgePileName = host.GetLocation().GetBridgePileName();
            UNIT_ASSERT(bridgePileName);
            UNIT_ASSERT_EQUAL(correctPileId, static_cast<ui32>(bridgePileName[1] - '0'));
        }

        auto listNodes = env.RequestListNodes();
        for (const auto& node : listNodes) {
            const auto bridgePileName = node.location().bridge_pile_name();
            UNIT_ASSERT(bridgePileName);
            UNIT_ASSERT_EQUAL(node.node_id() % opts.PileCount, static_cast<ui32>(bridgePileName[1] - '0'));
        }
    }

    Y_UNIT_TEST(BridgeModeGroups)
    {
        TTestEnvOpts opts(16, 4);
        opts.NToSelect = 8;
        TCmsTestEnv env(opts.WithBridgeMode());
        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                auto *x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                ChangePileMap(x);
            }
            return prev(ev);
        });

        // Pile #1.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        // Pile #0: there are no vdisks that are the same as on the node with index 0.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(9), 60000000, "storage"));
        // Pile #1: the vdisk from this pile is already locked.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        // Pile #0: the vdisk from this pile is already locked.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(11), 60000000, "storage"));
        // Pile #1: in MODE_KEEP_AVAILABLE mode, two vdisks can be locked in a pile.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        // Pile #2: in MODE_KEEP_AVAILABLE mode, two vdisks can be locked in a pile.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(11), 60000000, "storage"));
        // Pile #1: in MODE_KEEP_AVAILABLE mode, no more than two vdisks can be locked in a pile.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
        // Pile #2: in MODE_KEEP_AVAILABLE mode, no more than two vdisks can be locked in a pile.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(13), 60000000, "storage"));
    }

    Y_UNIT_TEST(BridgeModeStateStorage)
    {
        TTestEnvOpts opts(16);
        opts.VDisks = 0;
        opts.NToSelect = 5;
        TCmsTestEnv env(opts.WithBridgeMode());

        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                auto *x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                ChangePileMap(x);
            }
            return prev(ev);
        });

        // Pile #1: There are 0 rings locked on this pile => it is possible to lock.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        // Pile #0: There are 0 rings locked on this pile => it is possible to lock.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        // Pile #1: There is already one ring locked on this pile => it is not possible to lock.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        // Pile #0: There is already one ring locked on this pile => it is not possible to lock.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
        // Pile #1: On a pile in MODE_KEEP_AVAILABLE mode, it is possible to lock <= 2 rings => it is possible to lock
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        // Pile #0: On a pile in MODE_KEEP_AVAILABLE mode, it is possible to lock <= 2 rings => it is possible to lock
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
        // Pile #1: On a pile in MODE_KEEP_AVAILABLE mode, it is possible to lock <= 2 rings — the limit has been exhausted => it is not possible to lock.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
        // Pile #0: On a pile in MODE_KEEP_AVAILABLE mode, it is possible to lock <= 2 rings — the limit has been exhausted => it is not possible to lock.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));
    }

    Y_UNIT_TEST(BridgeModeStateStorageAfterRemovePile)
    {
        TTestEnvOpts opts(16, 0);
        opts.NToSelect = 5;
        TCmsTestEnv env(opts.WithBridgeMode());

        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                auto* nodesInfo = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                ChangePileMap(nodesInfo);
            } else if (ev->GetTypeRewrite() == TEvStateStorage::EvListStateStorageResult) {
                auto* reply = ev->Get<TEvStateStorage::TEvListStateStorageResult>();
                auto info = MakeIntrusive<TStateStorageInfo>();
                // Removing pile 0 leaves pile 1 at its original index and moves its ring group to position 0.
                auto& group = info->RingGroups.emplace_back(reply->Info->RingGroups.at(1));
                group.State = ERingGroupState::PRIMARY;
                group.BridgePileId = TBridgePileId::FromPileIndex(1);
                reply->Info = std::move(info);
            }
            return prev(ev);
        });

        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        const auto denied = env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                                       MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        UNIT_ASSERT_STRING_CONTAINS(denied.GetStatus().GetReason(), "Too many unavailable state storage rings");
        UNIT_ASSERT_STRING_CONTAINS(denied.GetStatus().GetReason(), TStringBuilder() << ". Ring group: 0. Requested ring: 1"
                                    << " (nodes: [" << env.GetNodeId(2) << "])");
    }

    Y_UNIT_TEST(BridgeModeNodeLimit)
    {
        TTestEnvOpts opts(16);
        opts.VDisks = 0;
        opts.NToSelect = 8;
        TCmsTestEnv env(opts.WithBridgeMode());

        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                auto *x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                ChangePileMap(x);
            }
            return prev(ev);
        });

        // set limit
        NKikimrCms::TCmsConfig config;
        config.MutableClusterLimits()->SetDisabledNodesLimit(1);
        env.SetCmsConfig(config);

        // Pile #1: We can lock one node.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        // Pile #0: We can lock one node.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(9), 60000000, "storage"));
        // Pile #1: We cannot lock more than one node.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        // Pile #0: We cannot lock more than one node.
        env.CheckPermissionRequest("user", true, false, true, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                    MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(11), 60000000, "storage"));
    }

    Y_UNIT_TEST(BridgeModeSysTablets) {
        TTestEnvOpts opts(12, 0);
        TCmsTestEnv env(opts.WithBridgeMode(2, true));
        env.EnableSysNodeChecking();

        TTestActorRuntime::TEventObserver prev = env.SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvInterconnect::EvNodesInfo) {
                auto *x = reinterpret_cast<TEvInterconnect::TEvNodesInfo::TPtr*>(&ev);
                ChangePileMap(x);
            }
            return prev(ev);
        });

        // Locking 3 nodes in each pile
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));

        // Pile #1: tablet 'FLAT_BS_CONTROLLER' has too many unavailable nodes. Locked: 3, down: 0, limit: 3
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(6), 60000000, "storage"));
        // Pile #2: tablet 'FLAT_BS_CONTROLLER' has too many unavailable nodes. Locked: 3, down: 0, limit: 3
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(7), 60000000, "storage"));

        // Locking 5 nodes in each pile (MODE_KEEP_AVAILABLE)
        env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(6), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(7), 60000000, "storage"));

        env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(8), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(9), 60000000, "storage"));

        // Pile #1: tablet 'FLAT_BS_CONTROLLER' has too many unavailable nodes. Locked: 5, down: 0, limit: 5 (MODE_KEEP_AVAILABLE)
        env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(10), 60000000, "storage"));
        // Pile #0: tablet 'FLAT_BS_CONTROLLER' has too many unavailable nodes. Locked: 5, down: 0, limit: 5 (MODE_KEEP_AVAILABLE)
        env.CheckPermissionRequest("user", false, false, false, true, MODE_KEEP_AVAILABLE, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(11), 60000000, "storage"));

    }

    Y_UNIT_TEST(CheckSysTabletsOnNodesWithPDisks) {
        TTestEnvOpts opts(8, 1);
        opts.NodesWithoutPDisksCount = 4;
        TCmsTestEnv env(opts);
        env.EnableSysNodeChecking();

        // Locking 4 nodes without pdisks.
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"));

        // tablet 'FLAT_BS_CONTROLLER' has too many unavailable nodes.
        env.CheckPermissionRequest("user", false, false, false, true, MODE_MAX_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
    }

    Y_UNIT_TEST(DisableMaintenance) {
        TCmsTestEnv env(16);

        auto r1 = env.CheckPermissionRequest("user", false, false, true, true, TStatus::ALLOW,
                                             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(r1.PermissionsSize(), 1);

        // Scheduled request
        auto r2 = env.CheckPermissionRequest("user", false, false, /* scheduled */ true, true, TStatus::DISALLOW_TEMP,
                                             MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));

        // Disable maintenance
        NKikimrCms::TCmsConfig config;
        config.SetDisableMaintenance(true);
        env.SetCmsConfig(config);

        env.CheckDonePermission("user", r1.GetPermissions(0).GetId());

        // Requests should fail
        env.CheckPermissionRequest("user", false, false, true, true, TStatus::ERROR_TEMP,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(9), 60000000));
        env.CheckRequest("user", r2.GetRequestId(), true, TStatus::ERROR_TEMP);

        // Enable maintenance back
        config.SetDisableMaintenance(false);
        env.SetCmsConfig(config);

        // Requests should be ok
        auto r3 = env.CheckPermissionRequest("user", false, false, true, true, TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(9), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(r3.PermissionsSize(), 1);
        env.CheckRequest("user", r2.GetRequestId(), true, TStatus::ALLOW, 1);
    }

    Y_UNIT_TEST(WalleDisableMaintenance) {
        TCmsTestEnv env(16);

        env.CheckWalleCreateTask("task-1", "reboot", false, TStatus::ALLOW, env.GetNodeId(0));

        // Scheduled request
        env.CheckWalleCreateTask("task-2", "reboot", false, TStatus::DISALLOW_TEMP, env.GetNodeId(0));

        // Disable maintenance
        NKikimrCms::TCmsConfig config;
        config.SetDisableMaintenance(true);
        env.SetCmsConfig(config);

        env.CheckWalleRemoveTask("task-1");

        // Requests should fail
        env.CheckWalleCreateTask("task-3", "reboot", false, TStatus::ERROR_TEMP, env.GetNodeId(9));
        env.CheckWalleCheckTask("task-2", TStatus::ERROR_TEMP);

        // Enable maintenance back
        config.SetDisableMaintenance(false);
        env.SetCmsConfig(config);

        // Requests should be ok
        env.CheckWalleCreateTask("task-3", "reboot", false, TStatus::ALLOW, env.GetNodeId(9));
        env.CheckWalleCheckTask("task-2", TStatus::ALLOW);
    }

    Y_UNIT_TEST(PriorityLocks)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithEnableCmsLocksPriority());

        // Set cluster limits
        NKikimrCms::TCmsConfig config;
        config.MutableClusterLimits()->SetDisabledNodesLimit(1);
        config.MutableClusterLimits()->SetDisabledNodesRatioLimit(0);
        env.SetCmsConfig(config);

        // Make basic request, allow
        auto r1 = env.CheckPermissionRequest
            ("user", true, false, true, true, /* priority */ 0, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(r1.PermissionsSize(), 1);
        env.CheckListPermissions("user", 1);

        // Make request with high priority for the same node, allow
        auto r2 = env.CheckPermissionRequest
            ("user", true, false, true, true, /* priority */ -100, TStatus::ALLOW,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        UNIT_ASSERT_VALUES_EQUAL(r1.PermissionsSize(), 1);
        env.CheckListPermissions("user", 2);

        // Make request with middle priority for the same node, blocked by higher priority
        auto r3 = env.CheckPermissionRequest
            ("user", true, false, true, true, /* priority */ -50, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        env.CheckListPermissions("user", 2);

        // Done with high priority request
        env.CheckDonePermission("user", r2.GetPermissions(0).GetId());
        env.CheckListPermissions("user", 1);

        // Make new request, blocked by scheduled middle priority request
        env.CheckPermissionRequest
            ("user", true, false, true, false, /* priority */ -25, TStatus::DISALLOW_TEMP,
             MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"));
        env.CheckListPermissions("user", 1);

        // Middle priority request can continue
        r3 = env.CheckRequest("user", r3.GetRequestId(), false, TStatus::ALLOW, 1);
        env.CheckListPermissions("user", 2);

        // Done with basic request
        env.CheckDonePermission("user", r1.GetPermissions(0).GetId());
        env.CheckListPermissions("user", 1);

        // Done with middle priority request
        env.CheckDonePermission("user", r3.GetPermissions(0).GetId());
        env.CheckListPermissions("user", 0);
    }

    Y_UNIT_TEST(TestSmartAvailabilityModeFeatureFlagDisabled)
    {
        TCmsTestEnv env(8);
        env.CheckPermissionRequest("user", false, false, false,
                                   true, MODE_SMART_AVAILABILITY, TStatus::WRONG_REQUEST,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
    }

    Y_UNIT_TEST(TestSmartAvailabilityModeFallsBackToKeepAvailable)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithEnableCmsSmartAvailabilityMode());
        env.EnableSysNodeChecking();

        // Works as max availability
        env.CheckPermissionRequest("user", false, false, false,
                                   true, MODE_SMART_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));

        // Works as keep available
        env.CheckPermissionRequest("user", false, false, false,
                                   true, MODE_SMART_AVAILABILITY, TStatus::ALLOW,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000));

        // Works as keep available
        env.CheckPermissionRequest("user", false, false, false,
                                   true, MODE_SMART_AVAILABILITY, TStatus::DISALLOW_TEMP,
                                   MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(2), 60000000));
    }

    Y_UNIT_TEST(TestSmartAvailabilityModeStaysMaxAvailability)
    {
        TCmsTestEnv env(TTestEnvOpts(8).WithEnableCmsSmartAvailabilityMode());
        env.EnableSysNodeChecking();

        // Works as max availability
        auto res1 = env.ExtractPermissions(
            env.CheckPermissionRequest("user", true, false, true,
                                       true, MODE_SMART_AVAILABILITY, TStatus::ALLOW_PARTIAL,
                                       MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000),
                                       MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(1), 60000000),
                                       MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(2), 60000000)));
        UNIT_ASSERT_VALUES_EQUAL(res1.second.size(), 1);

        // Works as max availability
        env.CheckRequest("user", res1.first, false, MODE_SMART_AVAILABILITY, TStatus::DISALLOW_TEMP, 0);

        env.CheckDonePermission("user", res1.second[0]);

        // Works as max availability
        env.CheckRequest("user", res1.first, false, MODE_SMART_AVAILABILITY, TStatus::ALLOW_PARTIAL, 1);
    }

    Y_UNIT_TEST(SysTabletsNodeSortOrder)
    {
        TCmsTestEnv env(TTestEnvOpts(8, 0));

        // Nodes 0-3: sys tablet candidates. Nodes 4-7: no sys tablets.
        NKikimrConfig::TBootstrap bootstrapConfig;
        TVector<ui32> sysNodes;
        for (ui32 i = 0; i < 4; ++i) {
            sysNodes.push_back(env.GetNodeId(i));
        }
        auto addTablet = [&](NKikimrConfig::TBootstrap::ETabletType type) {
            auto *tablet = bootstrapConfig.AddTablet();
            tablet->SetType(type);
            for (ui32 nodeId : sysNodes) {
                tablet->AddNode(nodeId);
            }
        };
        addTablet(NKikimrConfig::TBootstrap::FLAT_BS_CONTROLLER);
        addTablet(NKikimrConfig::TBootstrap::FLAT_SCHEMESHARD);
        addTablet(NKikimrConfig::TBootstrap::CMS);

        TFakeNodeWhiteboardService::BootstrapConfig = bootstrapConfig;
        env.EnableSysNodeChecking();
        env.RestartCms();

        THashSet<TString> sysNodeHosts;
        for (ui32 id : sysNodes) {
            sysNodeHosts.insert(ToString(id));
        }

        // Request: interleaved sys / non-sys nodes.
        auto resp = env.CheckPermissionRequest("user", true, true, false, true,
                                               MODE_MAX_AVAILABILITY, TStatus::ALLOW,
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"));

        UNIT_ASSERT_VALUES_EQUAL(resp.PermissionsSize(), 4);
        // First 2 permissions must be non-sys-tablet nodes
        UNIT_ASSERT(!sysNodeHosts.contains(resp.GetPermissions(0).GetAction().GetHost()));
        UNIT_ASSERT(!sysNodeHosts.contains(resp.GetPermissions(1).GetAction().GetHost()));
        // Last 2 permissions must be sys-tablet nodes
        UNIT_ASSERT(sysNodeHosts.contains(resp.GetPermissions(2).GetAction().GetHost()));
        UNIT_ASSERT(sysNodeHosts.contains(resp.GetPermissions(3).GetAction().GetHost()));
    }

    Y_UNIT_TEST(SysTabletsNodeSortOrderScheduledRequest)
    {
        TCmsTestEnv env(TTestEnvOpts(8, 0));

        // Nodes 0-5: sys tablet candidates. Nodes 6-7: no sys tablets.
        NKikimrConfig::TBootstrap bootstrapConfig;
        TVector<ui32> sysNodes;
        for (ui32 i = 0; i < 6; ++i) {
            sysNodes.push_back(env.GetNodeId(i));
        }
        auto addTablet = [&](NKikimrConfig::TBootstrap::ETabletType type) {
            auto *tablet = bootstrapConfig.AddTablet();
            tablet->SetType(type);
            for (ui32 nodeId : sysNodes) {
                tablet->AddNode(nodeId);
            }
        };
        addTablet(NKikimrConfig::TBootstrap::FLAT_BS_CONTROLLER);

        TFakeNodeWhiteboardService::BootstrapConfig = bootstrapConfig;
        env.EnableSysNodeChecking();
        env.RestartCms();

        THashSet<TString> sysNodeHosts;
        for (ui32 id : sysNodes) {
            sysNodeHosts.insert(ToString(id));
        }

        // Request restart of all 8 nodes with schedule + partial.
        // First round: non-sys-tablet nodes + some sys-tablet nodes get permission.
        // Remaining sys-tablet nodes get scheduled.
        auto resp = env.CheckPermissionRequest("user", true, false, true, true,
                                               MODE_MAX_AVAILABILITY, TStatus::ALLOW_PARTIAL,
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(6), 60000000, "storage"),
                                               MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(7), 60000000, "storage"));

        UNIT_ASSERT_VALUES_EQUAL(resp.PermissionsSize(), 5);
        UNIT_ASSERT(!resp.GetRequestId().empty());

        // First 2 must be non-sys-tablet, next 3 must be sys-tablet
        UNIT_ASSERT(!sysNodeHosts.contains(resp.GetPermissions(0).GetAction().GetHost()));
        UNIT_ASSERT(!sysNodeHosts.contains(resp.GetPermissions(1).GetAction().GetHost()));
        for (int i = 2; i < 5; ++i) {
            UNIT_ASSERT(sysNodeHosts.contains(resp.GetPermissions(i).GetAction().GetHost()));
        }

        THashSet<TString> grantedHosts;
        for (size_t i = 0; i < resp.PermissionsSize(); ++i) {
            const auto &host = resp.GetPermissions(i).GetAction().GetHost();
            UNIT_ASSERT_C(grantedHosts.insert(host).second, "Duplicate permission for host " << host);
            env.CheckDonePermission("user", resp.GetPermissions(i).GetId());
        }

        // Now check the scheduled request: the remaining 3 sys-tablet nodes
        // should all get permission since the previous locks are released.
        auto resp2 = env.CheckRequest("user", resp.GetRequestId(), false,
                                      MODE_MAX_AVAILABILITY, TStatus::ALLOW, 3);
        UNIT_ASSERT_VALUES_EQUAL(resp2.PermissionsSize(), 3);
        for (size_t i = 0; i < resp2.PermissionsSize(); ++i) {
            const auto &host = resp2.GetPermissions(i).GetAction().GetHost();
            UNIT_ASSERT(sysNodeHosts.contains(host));
            UNIT_ASSERT_C(grantedHosts.insert(host).second, "Duplicate permission for host " << host);
        }
        for (ui32 i = 0; i < 8; ++i) {
            UNIT_ASSERT_C(grantedHosts.contains(ToString(env.GetNodeId(i))),
                          "Missing permission for node " << env.GetNodeId(i));
        }
    }

    Y_UNIT_TEST(SysTabletsRunningLeaderDeferredWithoutBootstrapConfig)
    {
        TCmsTestEnv env(TTestEnvOpts(4, 0));

        TFakeNodeWhiteboardService::BootstrapConfig.Clear();
        env.EnableSysNodeChecking();
        SetRunningSysTablet(env.GetNodeId(0), true);
        env.RestartCms();

        auto req = MakePermissionRequest("user", /* partial = */ true, /* dry = */ false,
            /* schedule = */ true,
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"));
        req->Record.SetMaxPermissionCount(2);

        auto resp = env.CheckPermissionRequest(req, TStatus::ALLOW_PARTIAL);
        UNIT_ASSERT_VALUES_EQUAL(resp.PermissionsSize(), 2);
        UNIT_ASSERT(!resp.GetRequestId().empty());

        THashSet<TString> grantedHosts;
        for (const auto &permission : resp.GetPermissions()) {
            grantedHosts.insert(permission.GetAction().GetHost());
            env.CheckDonePermission("user", permission.GetId());
        }
        UNIT_ASSERT_VALUES_EQUAL(grantedHosts.size(), 2);
        UNIT_ASSERT(grantedHosts.contains(ToString(env.GetNodeId(1))));
        UNIT_ASSERT(grantedHosts.contains(ToString(env.GetNodeId(2))));

        auto finalResp = env.CheckRequest("user", resp.GetRequestId(), false,
                                          MODE_MAX_AVAILABILITY, TStatus::ALLOW, 1);
        UNIT_ASSERT_VALUES_EQUAL(finalResp.GetPermissions(0).GetAction().GetHost(),
                                 ToString(env.GetNodeId(0)));
    }

    Y_UNIT_TEST(SysTabletsNodeDeferredOnCheckRequestAfterMigration)
    {
        TCmsTestEnv env(TTestEnvOpts(16, 0));

        // Nodes 0-9: sys tablet candidates. No running tablets initially.
        NKikimrConfig::TBootstrap bootstrapConfig;
        TVector<ui32> sysNodes;
        for (ui32 i = 0; i < 10; ++i) {
            sysNodes.push_back(env.GetNodeId(i));
        }
        auto addTablet = [&](NKikimrConfig::TBootstrap::ETabletType type) {
            auto *tablet = bootstrapConfig.AddTablet();
            tablet->SetType(type);
            for (ui32 nodeId : sysNodes) {
                tablet->AddNode(nodeId);
            }
        };
        addTablet(NKikimrConfig::TBootstrap::FLAT_BS_CONTROLLER);

        TFakeNodeWhiteboardService::BootstrapConfig = bootstrapConfig;
        env.EnableSysNodeChecking();
        env.RestartCms();

        // Batch 1: cap of 1 permission. No running tablets yet, so order is kept:
        // node1 is granted, [node2, node3, node4] are scheduled.
        auto req = MakePermissionRequest("user", /* partial = */ true, /* dry = */ false,
            /* schedule = */ true,
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4), 60000000, "storage"));
        req->Record.SetMaxPermissionCount(1);

        auto resp = env.CheckPermissionRequest(req, TStatus::ALLOW_PARTIAL);
        UNIT_ASSERT_VALUES_EQUAL(resp.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resp.GetPermissions(0).GetAction().GetHost(),
                                 ToString(env.GetNodeId(1)));
        const TString requestId = resp.GetRequestId();
        UNIT_ASSERT(!requestId.empty());

        // Release the lock taken by the granted permission.
        env.CheckDonePermission("user", resp.GetPermissions(0).GetId());

        // A tablet migrates onto node2 (the first scheduled action).
        SetRunningSysTablet(env.GetNodeId(2), true);
        env.RestartCms();

        auto resp2 = env.CheckRequest("user", requestId, false,
                                      MODE_MAX_AVAILABILITY, TStatus::ALLOW_PARTIAL, 1);
        UNIT_ASSERT_VALUES_EQUAL(resp2.PermissionsSize(), 1);
        UNIT_ASSERT_VALUES_EQUAL(resp2.GetPermissions(0).GetAction().GetHost(),
                                 ToString(env.GetNodeId(3)));
    }

    // Scenario for the batched permission loop:
    //  * 16 nodes split into three separated groups
    //      G1 (non-candidates, not in bootstrap config)     : nodes 12..15
    //      G2 (sys-tablet candidates without running leader): nodes 2..11
    //      G3 (candidates currently hosting a running leader): nodes 0, 1
    //  * A single permission request lists ALL 16 nodes in a shuffled order.
    //  * With MaxPermissionCount=4 the permissions are handed out in 4 batches:
    //      Batch 1 must contain exactly the G1 nodes (highest priority).
    //      Between Batch 1 and Batch 2 the BSController leader migrates from
    //      node 0 to node 2 — a former G2 node becomes G3, a former G3 node
    //      becomes G2. The test verifies that CheckRequest observes the new
    //      state and defers node 2 via DISALLOW_TEMP_SYS_TABLET.
    //      Between Batch 2 and Batch 3 another migration happens: node 1
    //      stops being a leader, node 8 becomes one.
    //      Batch 4 contains the remaining nodes, including the current G3
    //      leaders that are finally allowed once no G2 candidates are left
    //      (the deferred sys-tablet actions loop kicks in).
    Y_UNIT_TEST(SysTabletsBatchedPermissionsWithMigrations)
    {
        TCmsTestEnv env(TTestEnvOpts(16, 0));

        // Sys-tablet candidates: nodes 0..11.
        NKikimrConfig::TBootstrap bootstrapConfig;
        TVector<ui32> sysNodes;
        for (ui32 i = 0; i < 12; ++i) {
            sysNodes.push_back(env.GetNodeId(i));
        }
        auto *tablet = bootstrapConfig.AddTablet();
        tablet->SetType(NKikimrConfig::TBootstrap::FLAT_BS_CONTROLLER);
        for (ui32 nodeId : sysNodes) {
            tablet->AddNode(nodeId);
        }

        TFakeNodeWhiteboardService::BootstrapConfig = bootstrapConfig;
        env.EnableSysNodeChecking();
        env.RestartCms();

        // Initial state: nodes 0 and 1 are the only running leaders (G3).
        SetRunningSysTablet(env.GetNodeId(0), true);
        SetRunningSysTablet(env.GetNodeId(1), true);
        env.RestartCms();

        auto hostOf = [&](ui32 idx) { return ToString(env.GetNodeId(idx)); };

        const THashSet<TString> g1Hosts = { // non-candidates
            hostOf(12), hostOf(13), hostOf(14), hostOf(15),
        };
        const THashSet<TString> initialG2Hosts = { // candidates, no running leader
            hostOf(2), hostOf(3), hostOf(4),  hostOf(5), hostOf(6),
            hostOf(7), hostOf(8), hostOf(9), hostOf(10), hostOf(11),
        };

        // Shuffled action list mixing all three groups.
        auto req = MakePermissionRequest("user", /* partial = */ true, /* dry = */ false,
            /* schedule = */ true,
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(0),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(12), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(3),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(1),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(13), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(5),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(2),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(14), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(6),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(15), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(7),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(8),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(9),  60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(10), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(11), 60000000, "storage"),
            MakeAction(TAction::RESTART_SERVICES, env.GetNodeId(4),  60000000, "storage"));
        req->Record.SetMaxPermissionCount(4);

        auto extractHosts = [](const NKikimrCms::TPermissionResponse &r) {
            THashSet<TString> hosts;
            for (size_t i = 0; i < r.PermissionsSize(); ++i) {
                hosts.insert(r.GetPermissions(i).GetAction().GetHost());
            }
            return hosts;
        };
        auto releaseAll = [&](const NKikimrCms::TPermissionResponse &r) {
            for (size_t i = 0; i < r.PermissionsSize(); ++i) {
                env.CheckDonePermission("user", r.GetPermissions(i).GetId());
            }
        };

        // Batch 1 — sort places G1 first, cap=4 exactly matches G1 size.
        auto batch1 = env.CheckPermissionRequest(req, TStatus::ALLOW_PARTIAL);
        UNIT_ASSERT_VALUES_EQUAL(batch1.PermissionsSize(), 4);
        const TString requestId = batch1.GetRequestId();
        UNIT_ASSERT(!requestId.empty());
        {
            auto hosts = extractHosts(batch1);
            UNIT_ASSERT_VALUES_EQUAL(hosts.size(), 4);
            for (const auto &h : hosts) {
                UNIT_ASSERT_C(g1Hosts.contains(h),
                    "Batch 1 must contain only G1 hosts, unexpected host: " << h);
            }
        }
        releaseAll(batch1);

        // Migration #1: leader moves from node 0 to node 2.
        // node 0 becomes G2, node 2 becomes G3.
        SetRunningSysTablet(env.GetNodeId(0), false);
        SetRunningSysTablet(env.GetNodeId(2), true);
        env.RestartCms();

        // Batch 2 — deferred G2/G3 tail is reprocessed. Cap=4 is consumed by
        // four G2 nodes. Node 2 (newly G3) must be deferred via
        // DISALLOW_TEMP_SYS_TABLET and must NOT appear in this batch.
        auto batch2 = env.CheckRequest("user", requestId, false,
                                       MODE_MAX_AVAILABILITY, TStatus::ALLOW_PARTIAL, 4);
        UNIT_ASSERT_VALUES_EQUAL(batch2.PermissionsSize(), 4);
        THashSet<TString> batch2Hosts;
        {
            batch2Hosts = extractHosts(batch2);
            UNIT_ASSERT_VALUES_EQUAL(batch2Hosts.size(), 4);
            UNIT_ASSERT_C(!batch2Hosts.contains(hostOf(2)),
                "New leader (node 2) must not receive permission in Batch 2");
            for (const auto &h : batch2Hosts) {
                UNIT_ASSERT_C(initialG2Hosts.contains(h),
                    "Batch 2 must contain only initial G2 hosts, unexpected host: " << h);
            }
        }
        releaseAll(batch2);

        // Migration #2: leader moves from node 1 to node 8.
        // node 1 becomes G2, node 8 becomes G3. Current leaders: {2, 8}.
        SetRunningSysTablet(env.GetNodeId(1), false);
        SetRunningSysTablet(env.GetNodeId(8), true);
        env.RestartCms();

        // Batch 3 — again cap=4 is consumed by G2 nodes. Node 8 (new leader)
        // must be deferred. Node 2 stays deferred as well.
        auto batch3 = env.CheckRequest("user", requestId, false,
                                       MODE_MAX_AVAILABILITY, TStatus::ALLOW_PARTIAL, 4);
        UNIT_ASSERT_VALUES_EQUAL(batch3.PermissionsSize(), 4);
        THashSet<TString> batch3Hosts;
        {
            batch3Hosts = extractHosts(batch3);
            UNIT_ASSERT_VALUES_EQUAL(batch3Hosts.size(), 4);
            UNIT_ASSERT_C(!batch3Hosts.contains(hostOf(2)),
                "Deferred leader (node 2) must not appear in Batch 3");
            UNIT_ASSERT_C(!batch3Hosts.contains(hostOf(8)),
                "New leader (node 8) must not appear in Batch 3");
            // Batch 3 nodes must be candidates without a running leader now,
            // taken from the set (initial G2 ∪ former G3) \ (still-running).
            const THashSet<TString> allowedInBatch3 = {
                hostOf(0), hostOf(1),
                hostOf(3), hostOf(4),  hostOf(5), hostOf(6),
                hostOf(7), hostOf(9), hostOf(10), hostOf(11),
            };
            for (const auto &h : batch3Hosts) {
                UNIT_ASSERT_C(allowedInBatch3.contains(h),
                    "Batch 3 host " << h << " must be a current non-leader candidate");
                UNIT_ASSERT_C(!batch2Hosts.contains(h),
                    "Batch 3 must not repeat Batch 2 hosts: " << h);
            }
        }
        releaseAll(batch3);

        // Batch 4 — only the deferred/current-leader nodes remain. Since no
        // other candidates are left the sys-tablet deferred loop (allowDefer=false)
        // hands out the remaining permissions even though cap>0.
        auto batch4 = env.CheckRequest("user", requestId, false,
                                       MODE_MAX_AVAILABILITY, TStatus::ALLOW, 4);
        UNIT_ASSERT_VALUES_EQUAL(batch4.PermissionsSize(), 4);
        {
            auto batch4Hosts = extractHosts(batch4);
            UNIT_ASSERT_VALUES_EQUAL(batch4Hosts.size(), 4);

            // Every original node must appear in exactly one of the batches.
            THashSet<TString> allGranted;
            allGranted.insert(g1Hosts.begin(), g1Hosts.end());
            allGranted.insert(batch2Hosts.begin(), batch2Hosts.end());
            allGranted.insert(batch3Hosts.begin(), batch3Hosts.end());
            allGranted.insert(batch4Hosts.begin(), batch4Hosts.end());
            UNIT_ASSERT_VALUES_EQUAL(allGranted.size(), 16);
            for (ui32 i = 0; i < 16; ++i) {
                UNIT_ASSERT_C(allGranted.contains(hostOf(i)),
                    "Node " << i << " (" << hostOf(i) << ") never received a permission");
            }

            // The current running leaders (2 and 8) must be part of the very
            // last batch, confirming they were correctly prioritized last.
            UNIT_ASSERT_C(batch4Hosts.contains(hostOf(2)),
                "Current leader node 2 must be granted only in the final batch");
            UNIT_ASSERT_C(batch4Hosts.contains(hostOf(8)),
                "Current leader node 8 must be granted only in the final batch");
        }
        releaseAll(batch4);
    }

    Y_UNIT_TEST(DDiskPermissionShutdownHostAllow)
    {
        // Contract: SHUTDOWN_HOST of a host with a DOWN DDisk group is ALLOW.
        TCmsTestEnv env(8);
        AddFakeNoneErasureGroup(env, true, false);

        const auto rec = env.CheckPermissionRequest(
            "user", false, false, false, true, TStatus::ALLOW,
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        UNIT_ASSERT_VALUES_EQUAL(rec.PermissionsSize(), 1);
        const auto &reason = rec.GetStatus().GetReason();
        UNIT_ASSERT_C(!reason.Contains("no parity parts"), reason);
        UNIT_ASSERT_C(
            !reason.Contains("too many unavailable vdisks"),
            reason);
    }

    Y_UNIT_TEST(DDiskPermissionBlock42StillRefused)
    {
        // Contract: a mixed host is still refused when block-4-2 fails
        // MODE_MAX_AVAILABILITY. The reason names the ordinary group.
        TCmsTestEnv env(8);
        AddFakeNoneErasureGroup(env, true, false);
        {
            TGuard<TMutex> guard(TFakeNodeWhiteboardService::Mutex);
            auto &info = TFakeNodeWhiteboardService::Info.at(env.GetNodeId(1));
            info.VDiskStateInfo.clear();
        }

        const auto rec = env.CheckPermissionRequest(
            "user", false, false, false, true, TStatus::DISALLOW_TEMP,
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        const auto &reason = rec.GetStatus().GetReason();
        UNIT_ASSERT_STRING_CONTAINS(reason, "too many unavailable vdisks");
        UNIT_ASSERT_STRING_CONTAINS(reason, "affected group with id '0'");
        UNIT_ASSERT_C(!reason.Contains("no parity parts"), reason);
    }

    Y_UNIT_TEST(DDiskPermissionOrdinaryNoneStillDisallow)
    {
        // Contract: ordinary erasure=none that is not DDisk is still DISALLOW.
        TCmsTestEnv env(8);
        AddFakeNoneErasureGroup(env, false, false);

        const auto rec = env.CheckPermissionRequest(
            "user", false, false, false, true, TStatus::DISALLOW,
            MakeAction(TAction::SHUTDOWN_HOST, env.GetNodeId(0), 60000000));
        UNIT_ASSERT_STRING_CONTAINS(
            rec.GetStatus().GetReason(),
            Sprintf(
                "Affected group %" PRIu32 " has no parity parts",
                DDiskPermissionGroupId));
    }

    Y_UNIT_TEST(DDiskPermissionReplaceDevicesAllow)
    {
        // Contract: REPLACE_DEVICES of a DDisk VDisk, or of a PDisk that holds
        // only DDisk slots, is ALLOW.
        TCmsTestEnv env(8);
        AddFakeNoneErasureGroup(env, true, true);

        const ui32 nodeId = env.GetNodeId(0);
        const ui32 pdiskId = DDiskPermissionPDiskId(env, 0, true);
        const auto vdiskRec = env.CheckPermissionRequest(
            "user", false, false, false, true, TStatus::ALLOW,
            MakeAction(TAction::REPLACE_DEVICES, nodeId, 60000000,
                Sprintf("vdisk-%" PRIu32 "-1-0-0-0", DDiskPermissionGroupId)));
        UNIT_ASSERT_VALUES_EQUAL(vdiskRec.PermissionsSize(), 1);

        env.CheckDonePermission("user", vdiskRec.GetPermissions(0).GetId());

        const auto pdiskRec = env.CheckPermissionRequest(
            "user", false, false, false, true, TStatus::ALLOW,
            MakeAction(TAction::REPLACE_DEVICES, nodeId, 60000000,
                Sprintf("pdisk-%" PRIu32 "-%" PRIu32, nodeId, pdiskId)));
        UNIT_ASSERT_VALUES_EQUAL(pdiskRec.PermissionsSize(), 1);
    }
}

}
