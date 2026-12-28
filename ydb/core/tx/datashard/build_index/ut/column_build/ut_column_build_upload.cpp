#include "column_build_test.h"

#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/tx/tx_proxy/upload_rows.h>

namespace NKikimr {
namespace {

using namespace Tests;
using NDataShard::NTest::TColumnBuildTest;
using TUpload = TEvDataShard::TEvUploadRowsRequest;

class TColumnBuildUploadTest : public TColumnBuildTest {
public:
    using TColumnBuildTest::TColumnBuildTest;

    TActorId StartFillWithUploadActor(std::initializer_list<ui32> keys, ui32 value, ui64 sourceTabletId = 0) {
        Ydb::Type type;
        type.set_type_id(Ydb::Type::UINT32);
        auto types = std::make_shared<NTxProxy::TUploadTypes>(NTxProxy::TUploadTypes{{"key", type}, {"value", type}});
        auto rows = std::make_shared<NTxProxy::TUploadRows>();
        const auto cells = TSerializedCellVec::Serialize({TCell::Make(value)});
        for (ui32 key : keys) {
            rows->emplace_back(TSerializedCellVec({TCell::Make(key)}), cells);
        }

        return Runtime.Register(NTxProxy::CreateUploadColumnBuild(UploadReplyTo, "/Root", "/Root/Table", std::move(types), std::move(rows),
            NTxProxy::TColumnBuildTarget{BuildId, {ValueColumn}, sourceTabletId}));
    }

    TEvTxUserProxy::TEvUploadRowsResponse::TPtr WaitUploadActorResponse() {
        return Runtime.GrabEdgeEventRethrow<TEvTxUserProxy::TEvUploadRowsResponse>(UploadReplyTo);
    }

    void CheckUploadAfterSourceSplit() {
        InsertKeys({1, 100});
        const auto sourceTablet = GetShardId();
        TActorId uploader;
        TBlockEvents<TEvTxProxySchemeCache::TEvNavigateKeySet> resolving(Runtime, [&](const auto& event) {
            return event->Sender == uploader;
        });
        ui32 uploadCount = 0;
        auto observeUploads = Runtime.AddObserver<TUpload>([&](const auto&) { ++uploadCount; });
        uploader = StartFillWithUploadActor({1}, 555, sourceTablet);
        Runtime.WaitFor("uploader schema lookup", [&] { return !resolving.empty(); }, TDuration::Seconds(10));

        SetSplitMergePartCountLimit(&Runtime, -1);
        WaitTxNotification(Server, Writer, AsyncSplitTable(Server, Writer, "/Root/Table", sourceTablet, 50));
        Shards = GetTableShards(Server, Writer, "/Root/Table");
        UNIT_ASSERT_VALUES_EQUAL(Shards.size(), 2u);
        UNIT_ASSERT(Shards[0] != sourceTablet && Shards[1] != sourceTablet);

        resolving.Stop().Unblock();
        const auto response = WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::UNAVAILABLE, response->Get()->Issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "source partition changed");
        UNIT_ASSERT_VALUES_EQUAL(uploadCount, 0u);
        ExpectRows({{1, std::nullopt}});
        ExpectRows({{100, std::nullopt}}, 1);
    }

    void FillWithUploadActor(std::initializer_list<ui32> keys, ui32 value) {
        bool sentFill = false;
        auto inspectUpload = Runtime.AddObserver<TUpload>([&](const auto& event) {
            const auto& record = event->Get()->Record;
            UNIT_ASSERT(record.HasFillIfUnset());
            UNIT_ASSERT_VALUES_EQUAL(record.GetFillIfUnset().GetBuildIndexId(), BuildId);
            UNIT_ASSERT_VALUES_EQUAL(record.GetRowScheme().ValueColumnIdsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(record.GetRowScheme().GetValueColumnIds(0), ValueColumn);
            UNIT_ASSERT(record.GetUpsertIfExists());
            UNIT_ASSERT(record.GetDisableChangeCollection());
            UNIT_ASSERT(!record.GetWriteToTableShadow());
            sentFill = true;
        });

        StartFillWithUploadActor(keys, value);
        const auto result = WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
        UNIT_ASSERT(sentFill);
    }

    void CheckOverloadRetriesAcrossShards() {
        constexpr ui32 secondKey = 1u << 31;
        InsertKeyOnShard(1, 0);
        InsertKeyOnShard(secondKey, 1);

        TBlockEvents<TUpload> uploads(Runtime);
        const auto uploader = StartFillWithUploadActor({1, secondKey}, 100);
        Runtime.EnableScheduleForActor(uploader);
        Runtime.WaitFor("two initial requests", [&] { return uploads.size() == 2; }, TDuration::Seconds(10));

        size_t overloadReady = 0;
        auto observeReady = Runtime.AddObserver<TEvDataShard::TEvOverloadReady>([&](const auto& event) {
            overloadReady += event->GetRecipientRewrite() == uploader;
        });
        std::deque<TUpload::TPtr> originals;
        originals.swap(uploads);
        for (const auto& upload : originals) {
            const auto& record = upload->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.RowsSize(), 1);
            const TSerializedCellVec key(record.GetRows(0).GetKeyColumns());
            const auto keyValue = key.GetCells()[0].AsValue<ui32>();
            const auto tablet = Shards.at(keyValue == secondKey ? 1 : 0);
            const auto seqNo = record.GetOverloadSubscribe();
            UNIT_ASSERT_VALUES_EQUAL(seqNo, 1u);
            const auto shardActor = upload->GetRecipientRewrite();
            auto overloaded = MakeHolder<TEvDataShard::TEvUploadRowsResponse>(tablet, NKikimrTxDataShard::TError::WRONG_SHARD_STATE);
            overloaded->Record.SetOverloadSubscribed(seqNo);
            Runtime.Send(new IEventHandle(uploader, shardActor, overloaded.Release()), 0, true);
            Runtime.Send(new IEventHandle(uploader, shardActor, new TEvDataShard::TEvOverloadReady(tablet, seqNo)), 0, true);
        }
        Runtime.WaitFor("both overload notifications dispatched", [&] { return overloadReady == 2; });

        // Both shards can retry while the original requests are still retained.
        Runtime.WaitFor("both overload retries", [&] { return uploads.size() == 2; }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_UNEQUAL(uploads[0]->GetRecipientRewrite(), uploads[1]->GetRecipientRewrite());
        for (const auto& upload : uploads) {
            UNIT_ASSERT_VALUES_EQUAL(upload->Get()->Record.GetOverloadSubscribe(), 2u);
        }
        uploads.Stop().Unblock();
        const auto result = WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Status, Ydb::StatusIds::SUCCESS, result->Get()->Issues.ToString());
        ExpectRows({{1, 100}});
        ExpectRows({{secondKey, 100}}, 1);
    }

    void MoveValueToAlternateFamily() {
        bool buildingColumnInDelta = false;
        // Keep the mock build state when SchemeShard sends the real family change.
        auto keepBuilding = Runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
                return;
            }

            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            UNIT_ASSERT(tx.ParseFromString(record.GetTxBody()));
            if (!tx.HasAlterTable() || tx.GetAlterTable().GetName() != "Table") {
                return;
            }

            for (auto& column : *tx.MutableAlterTable()->MutableColumns()) {
                if (column.GetId() == ValueColumn) {
                    UNIT_ASSERT(!column.HasBuildIndexId());
                    column.SetIsBuildInProgress(true);
                    buildingColumnInDelta = true;
                }
            }
            record.SetTxBody(tx.SerializeAsString());
        });
        WaitTxNotification(Server, AsyncSetColumnFamily(Server, "/Root", "Table", "value", {.Name = "alt"}));
        UNIT_ASSERT(buildingColumnInDelta);
        TableId = ResolveTableId(Server, Writer, "/Root/Table");
    }

private:
    const TActorId UploadReplyTo = Runtime.AllocateEdgeActor();
};

} // namespace

Y_UNIT_TEST_SUITE(TTxDataShardColumnBuildUpload) {
    Y_UNIT_TEST(UploadActorFillsUnsetCellsOfExistingRows) {
        TColumnBuildUploadTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3, 4});
        test.DeleteKeys({4});

        test.FillWithUploadActor({1, 2, 3, 4, 5}, 100);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }

    Y_UNIT_TEST(UploadActorAcceptsMatchingSourceShard) {
        TColumnBuildUploadTest test;
        test.InsertKeys({1});
        ui32 uploads = 0;
        auto observe = test.Runtime.AddObserver<TUpload>([&](const auto&) { ++uploads; });

        test.StartFillWithUploadActor({1}, 555, test.GetShardId());
        const auto response = test.WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(uploads, 1u);
        test.ExpectRows({{1, 555}});
    }

    Y_UNIT_TEST_TWIN(UploadActorRejectsChangedSourcePartition, MultipleShards) {
        constexpr ui32 secondKey = 1u << 31;
        TColumnBuildUploadTest test(MultipleShards ? 2 : 1);
        test.InsertKeys({1});
        if (MultipleShards) {
            test.InsertKeyOnShard(secondKey, 1);
        }
        ui32 uploads = 0;
        auto observe = test.Runtime.AddObserver<TUpload>([&](const auto&) { ++uploads; });

        if (MultipleShards) {
            test.StartFillWithUploadActor({1, secondKey}, 555, test.GetShardId());
        } else {
            test.StartFillWithUploadActor({1}, 555, test.GetShardId() + 1);
        }
        const auto response = test.WaitUploadActorResponse();
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::UNAVAILABLE, response->Get()->Issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "source partition changed");
        UNIT_ASSERT_VALUES_EQUAL(uploads, 0u);
        test.ExpectRows({{1, std::nullopt}});
        if (MultipleShards) {
            test.ExpectRows({{secondKey, std::nullopt}}, 1);
        }
    }

    Y_UNIT_TEST(UploadActorRejectsSplitSourceBeforeResolving) {
        TColumnBuildUploadTest test;
        test.CheckUploadAfterSourceSplit();
    }

    Y_UNIT_TEST(UploadActorRetriesAllOverloadedShardsTogether) {
        TColumnBuildUploadTest test(2);
        test.CheckOverloadRetriesAcrossShards();
    }

    Y_UNIT_TEST(PreservesBuildIdAcrossColumnFamilyChange) {
        TColumnBuildUploadTest test;
        test.UpsertRows({{1, 11}, {2, std::nullopt}});
        test.InsertKeys({3});

        test.MoveValueToAlternateFamily();
        test.RestartShard();

        test.FillWithUploadActor({1, 2, 3}, 100);
        test.ExpectRows({{1, 11}, {2, std::nullopt}, {3, 100}});
    }
}

} // namespace NKikimr
