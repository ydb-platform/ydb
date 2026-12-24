#include <ydb/core/blobstorage/ut_blobstorage/lib/env.h>

Y_UNIT_TEST_SUITE(ProxyEncryption) {
    Y_UNIT_TEST(CorrectlyFailOnNoKeys) {
        const ui8 keyData[32] = "Hello, I'm your new key";
        const TEncryptionKey key{
            .Key = {keyData, sizeof(keyData)},
            .Version = 1,
            .Id = "tenant key"
        };
        auto preprocess = [&](ui32 nodeId, TNodeWardenConfig& config) {
            if (nodeId == 9 || nodeId == 10) {
                config.TenantKey = key;
            }
        };
        TEnvironmentSetup env(TEnvironmentSetup::TSettings{
            .NodeCount = 11,
            .Erasure = TBlobStorageGroupType::ErasureMirror3of4,
            .Encryption = true,
            .ConfigPreprocessor = preprocess
        });
        auto& runtime = env.Runtime;
        env.CreateBoxAndPool(1, 1);
        env.Sim(TDuration::Minutes(1));

        auto groups = env.GetGroups();
        UNIT_ASSERT_VALUES_EQUAL(groups.size(), 1);

        TString data = "hello";
        TLogoBlobID id(1, 1, 1, 0, data.size(), 0);

        // node with keys: write data
        {
            TActorId edge = runtime->AllocateEdgeActor(9);
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groups[0], NActors::NewEvent<TEvBlobStorage::TEvPut>(id, data, TInstant::Max()));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvPutResult>(edge);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
        }

        auto tryToRead = [&](ui32 nodeId) {
            TActorId edge = runtime->AllocateEdgeActor(nodeId);
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groups[0], NActors::NewEvent<TEvBlobStorage::TEvGet>(id, 0, 0, TInstant::Max(),
                    NKikimrBlobStorage::EGetHandleClass::FastRead));
            });
            auto res = env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge);
            auto *msg = res->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->ResponseSz, 1);
            return msg->Responses[0].Status;
        };

        for (ui32 i = 1; i <= 11; ++i) {
            UNIT_ASSERT_VALUES_EQUAL(tryToRead(i), (i == 9 || i == 10) ? NKikimrProto::OK : NKikimrProto::ERROR);
        }

        const auto info = env.GetGroupInfo(groups[0]);
        const TLogoBlobID part(id, 1);
        TEvBlobStorage::TEvGet request(part, 0, 0, TInstant::Max(), NKikimrBlobStorage::AsyncRead);
        request.ReplicationTarget = info->GetOrderNumber(info->GetVDiskInSubgroup(0, id.Hash()));
        request.ForceGroupGeneration = info->GroupGeneration;
        auto getPart = [&](ui32 nodeId, const TEvBlobStorage::TEvGet& get) {
            const auto edge = runtime->AllocateEdgeActor(nodeId);
            runtime->WrapInActorContext(edge, [&] {
                SendToBSProxy(edge, groups[0], NActors::NewEvent<TEvBlobStorage::TEvGet>(TEvBlobStorage::CloneEventPolicy, get));
            });
            return env.WaitForEdgeActorEvent<TEvBlobStorage::TEvGetResult>(edge);
        };

        // Mirror data parts are identical. Compare with the bytes actually returned by a peer.
        TString stored;
        runtime->FilterFunction = [&](ui32, std::unique_ptr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvBlobStorage::EvVGetResult) {
                auto* result = ev->Get<TEvBlobStorage::TEvVGetResult>();
                for (const auto& item : result->Record.GetResult()) {
                    if (item.GetStatus() == NKikimrProto::OK && LogoBlobIDFromLogoBlobID(item.GetBlobID()).FullID() == id) {
                        stored = result->GetBlobData(item).ConvertToString();
                    }
                }
            }
            return true;
        };
        for (ui32 nodeId : {1, 9}) {
            stored.clear();
            const auto res = getPart(nodeId, request);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->ResponseSz, 1);
            const auto& response = res->Get()->Responses[0];
            UNIT_ASSERT_VALUES_EQUAL(response.Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(response.Id, part);
            UNIT_ASSERT_VALUES_EQUAL(stored.size(), data.size());
            UNIT_ASSERT(stored != data);
            UNIT_ASSERT_VALUES_EQUAL(response.Buffer.ConvertToString(), stored);
        }
        runtime->FilterFunction = {};

        {
            const TLogoBlobID missing(1, 1, 2, 0, data.size(), 0);
            const auto idx = info->GetIdxInSubgroup(info->GetVDiskId(*request.ReplicationTarget), missing.Hash());
            const TLogoBlobID missingPart(missing, idx % 2 + 1);
            TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[2]);
            queries[0].Set(missingPart);
            queries[1].Set(part);
            TEvBlobStorage::TEvGet batch(queries, 2, TInstant::Max(), NKikimrBlobStorage::AsyncRead);
            batch.ReplicationTarget = request.ReplicationTarget;
            batch.ForceGroupGeneration = request.ForceGroupGeneration;
            const auto res = getPart(1, batch);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->ResponseSz, 2);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[0].Id, missingPart);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[0].Status, NKikimrProto::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[1].Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[1].Buffer.ConvertToString(), stored);
        }

        auto checkInvalid = [&](auto change) {
            TEvBlobStorage::TEvGet get(TEvBlobStorage::CloneEventPolicy, request);
            change(get);
            const auto res = getPart(1, get);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(res->Get()->Responses[0].Status, NKikimrProto::ERROR);
            UNIT_ASSERT(!res->Get()->Responses[0].Buffer);
        };
        checkInvalid([&](auto& get) { get.Queries[0].Id = id; });
        checkInvalid([&](auto& get) { get.Queries[0].Id = TLogoBlobID(id, 2); });
        checkInvalid([&](auto& get) { get.Queries[0].Id = TLogoBlobID(id, 3); });
        checkInvalid([](auto& get) { get.Queries[0].Size = 1; });
        checkInvalid([](auto& get) { get.ForceGroupGeneration.reset(); });
        checkInvalid([](auto& get) { get.MustRestoreFirst = true; });
        checkInvalid([](auto& get) { get.PhantomCheck = true; });
        checkInvalid([](auto& get) { get.IsIndexOnly = true; });
        checkInvalid([](auto& get) { get.GetHandleClass = NKikimrBlobStorage::FastRead; });
        checkInvalid([&](auto& get) { get.ReplicationTarget = info->GetTotalVDisksNum(); });

        // Duplicates share source reads, but each still contributes to the response size.
        const TLogoBlobID large(1, 1, 1, 0, 8 << 20, 0);
        TArrayHolder<TEvBlobStorage::TEvGet::TQuery> queries(new TEvBlobStorage::TEvGet::TQuery[8]);
        for (ui32 i = 0; i < 8; ++i) {
            queries[i].Set(TLogoBlobID(large, 1));
        }
        TEvBlobStorage::TEvGet batch(queries, 8, TInstant::Max(), NKikimrBlobStorage::AsyncRead);
        batch.ReplicationTarget = info->GetOrderNumber(info->GetVDiskInSubgroup(0, large.Hash()));
        batch.ForceGroupGeneration = info->GroupGeneration;
        UNIT_ASSERT_VALUES_EQUAL(getPart(1, batch)->Get()->Status, NKikimrProto::ERROR);

        request.ForceGroupGeneration = info->GroupGeneration + 1;
        const auto race = getPart(1, request);
        UNIT_ASSERT_VALUES_EQUAL(race->Get()->Status, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(race->Get()->Responses[0].Id, part);
        UNIT_ASSERT(!race->Get()->Responses[0].Buffer);
    }
}
