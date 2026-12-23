#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

Y_UNIT_TEST_SUITE(ExtraBlockChecks) {
    Y_UNIT_TEST(StorageInfoVersion) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });

        auto& runtime = env.Runtime;
        env.CreateBoxAndPool(1, 1);
        const auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());
        const TActorId edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        const ui64 tabletId = 1;
        const ui64 issuerGuid = 1;

        auto block = [&](ui32 generation, ui32 version) {
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, generation,
                    TInstant::Max(), issuerGuid, TWriteSource::Unknown, version));
            });
            return env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
        };

        auto result = block(10, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(20, 0);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);

        result = block(11, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(10, 2);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(!result->Get()->IsTabletStorageInfoVersionObsolete);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->ActualGeneration, 11);

        // The rejected version bump must not mutate either record.
        result = block(12, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(13, 2);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(14, 1);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);

        runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvBlock>(~tabletId, 4, TInstant::Max(),
                TWriteSource::SyncerMergeBlock));
        });
        result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(15, 3);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);

        // A client that omits Version (an old binary) must still be able to raise the block,
        // and must not clobber the stored version with 0.
        runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvBlock>(tabletId, 16,
                TInstant::Max(), issuerGuid));
        });
        result = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);

        result = block(17, 3);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT(result->Get()->IsTabletStorageInfoVersionObsolete);
    }

    Y_UNIT_TEST(Basic) {
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 8,
            .Erasure = TBlobStorageGroupType::Erasure4Plus2Block,
        });

        auto& runtime = env.Runtime;

        env.CreateBoxAndPool(1, 1);
        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);
        const TIntrusivePtr<TBlobStorageGroupInfo> info = env.GetGroupInfo(groups.front());

        const auto& edge = runtime->AllocateEdgeActor(1, __FILE__, __LINE__);
        runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvBlock>(1, 10, TInstant::Max()));
            SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvBlock>(2, 10, TInstant::Max()));
        });
        {
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvBlockResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }

        const TString data = "data";

        runtime->WrapInActorContext(edge, [&] {
            auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TLogoBlobID(1, 11, 1, 0, data.size(), 1), data, TInstant::Max());
            ev->ExtraBlockChecks.emplace_back(2, 10);
            SendToBSProxy(edge, info->GroupID, ev.release());
        });
        {
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::BLOCKED);
        }

        runtime->WrapInActorContext(edge, [&] {
            SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvPut>(TLogoBlobID(1, 11, 1, 0, data.size(), 2), data, TInstant::Max()));
        });
        {
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }

        const TLogoBlobID a(1, 11, 1, 0, data.size(), 3);
        const TLogoBlobID b(1, 11, 1, 0, data.size(), 4);
        runtime->WrapInActorContext(edge, [&] {
            auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(a, data, TInstant::Max());
            ev->ExtraBlockChecks.emplace_back(2, 10);
            SendToBSProxy(edge, info->GroupID, ev.release());
            SendToBSProxy(edge, info->GroupID, NActors::NewEvent<TEvBlobStorage::TEvPut>(b, data, TInstant::Max()));
        });
        {
            std::unordered_map<TLogoBlobID, NKikimrProto::EReplyStatus> map;
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            map[res->Get()->Id] = res->Get()->Status;
            res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge, false);
            map[res->Get()->Id] = res->Get()->Status;
            UNIT_ASSERT(map.contains(a));
            UNIT_ASSERT_VALUES_EQUAL(map[a], NKikimrProto::BLOCKED);
            UNIT_ASSERT(map.contains(b));
            UNIT_ASSERT_VALUES_EQUAL(map[b], NKikimrProto::OK);
        }
    }
}
