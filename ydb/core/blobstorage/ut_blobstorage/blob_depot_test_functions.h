#pragma once

#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>
#include <ydb/core/blobstorage/ut_blobstorage/lib/scheme_cache_stub.h>
#include <ydb/core/blob_depot/events.h>

#include <util/random/mersenne.h>
#include <util/random/random.h>

#include <algorithm>
#include <random>

#include "blob_depot_event_managers.h"

inline const TString DecommitBlobDepotPool = "decommit_blob_depot_pool"; // where DecommitGroup puts BlobDepot channels
void DecommitGroup(TBlobDepotTestEnvironment& tenv, ui32 groupId, bool createPool = true);

void TestBasicPutAndGet(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId);

void TestBasicRange(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId);

void TestBasicDiscover(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId);

void TestBasicBlock(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId);

void TestBasicCollectGarbage(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId);

void TestRestoreGet(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId, ui32 blobsNum, std::vector<TActorId>* vdisks);

void TestRestoreDiscover(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId, ui32 blobsNum, std::vector<TActorId>* vdisks);

void TestRestoreRange(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId, ui32 blobsNum, std::vector<TActorId>* vdisks);

void TestVerifiedRandom(TBlobDepotTestEnvironment& tenv, ui32 nodeCount, ui64 tabletId0, ui32 groupId, ui32 iterationsNum,
        ui32 decommitStep = 1e9, ui32 timeLimitSec = 0, std::vector<ui32> probabilities = { 10, 10, 3, 3, 2, 1, 1, 3, 3, 1 });

void TestLoadPutAndGet(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId, ui32 blobsNum, ui32 maxBlobSize, ui32 readsNum,
        bool decommit = false, ui32 timeLimitSec = 0, std::vector<ui32> probabilities = { 5, 1, 5, 5, 1, 1 });

void TestBasicCheckIntegrity(TBlobDepotTestEnvironment& tenv, ui64 tabletId, ui32 groupId);

struct TRecommissionFixture {
    static constexpr ui64 Tablet = 100500;
    using D = NKikimrBlobStorage::TGroupDecommitStatus;
    static TFeatureFlags Features() {
        TFeatureFlags flags;
        flags.SetEnableGroupRecommission(true);
        return flags;
    }

    explicit TRecommissionFixture(bool encryption = false, ui32 nodes = 8,
            TBlobStorageGroupType erasure = TBlobStorageGroupType::ErasureMirror3of4)
        : Test(0, 1, nodes, erasure, Features(), encryption)
    {}

    TBlobDepotTestEnvironment Test;
    TEnvironmentSetup& Env = *Test.Env;
    const ui32 Group = Test.RegularGroups.front();
    TBSState State;
    std::vector<TBlobInfo> Blobs;

    NKikimrBlobStorage::TBaseConfig::TGroup Describe() {
        const auto config = Env.FetchBaseConfig();
        for (const auto& group : config.GetGroup()) {
            if (group.GetGroupId() == Group) {
                return group;
            }
        }
        UNIT_FAIL("group disappeared");
        return {};
    }

    template<typename TPredicate>
    void WaitFor(TPredicate predicate) {
        for (ui32 i = 0; i < 180; ++i) {
            if (predicate(Describe())) {
                return;
            }
            Env.Sim(TDuration::Seconds(1));
        }
        UNIT_FAIL(Describe().ShortDebugString());
    }

    void Decommit() {
        State[Tablet];
        Blobs.emplace_back(Test.DataGen(100), Tablet, 1);
        VerifiedPut(Env, 1, Group, Blobs.front(), State);
        SetupSchemeCacheStub(Env, {DecommitBlobDepotPool});
        DecommitGroup(Test, Group);
        WaitFor([](const auto& group) {
            return group.GetVirtualGroupInfo().GetDecommitStatus() == D::DONE && !group.VSlotIdSize();
        });
    }

    void Recommission(bool cancel = false) {
        NKikimrBlobStorage::TConfigRequest request;
        auto* cmd = request.AddCommand()->MutableRecommissionGroups();
        cmd->AddGroupIds(Group);
        cmd->SetCancel(cancel);
        const auto response = Env.Invoke(request);
        UNIT_ASSERT_C(response.GetSuccess(), response.ShortDebugString());
    }

    void WriteThroughDepot() {
        Blobs.emplace_back(Test.DataGen(1024), Tablet, 2, 2);
        VerifiedPut(Env, 1, Group, Blobs.back(), State);
        VerifiedCollectGarbage(Env, 1, Group, Tablet, 2, 1, 0, true, 1, 1,
            new TVector<TLogoBlobID>{Blobs.front().Id}, nullptr, false, false, Blobs, State);
        VerifiedBlock(Env, 1, Group, Tablet, 1, State);
        CheckReads();
    }

    void CheckReads() {
        for (ui32 node : {1u, 2u}) {
            const auto edge = Env.Runtime->AllocateEdgeActor(node);
            SendTEvGet(Env, edge, Group, Blobs);
            auto result = CaptureMultiTEvGetResult(Env, edge);
            const auto& msg = *result->Get();
            UNIT_ASSERT_VALUES_EQUAL_C(msg.Status, NKikimrProto::OK, msg.ToString());
            UNIT_ASSERT_VALUES_EQUAL(msg.ResponseSz, Blobs.size());
            for (size_t i = 0; i < Blobs.size(); ++i) {
                if (Blobs[i].Status != TBlobInfo::COLLECTED) {
                    UNIT_ASSERT(Blobs[i].Status == TBlobInfo::WRITTEN);
                    UNIT_ASSERT_VALUES_EQUAL_C(msg.Responses[i].Status, NKikimrProto::OK, msg.ToString());
                }
            }
            VerifyTEvGetResult(result.Release(), Blobs, false, false, std::nullopt, State);
        }
    }
};
