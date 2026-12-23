#include <ydb/core/kqp/runtime/kqp_write_table.h>

#include <ydb/core/scheme/scheme_tabledefs.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/core/scheme_types/scheme_type_info.h>
#include <ydb/public/lib/scheme_types/scheme_type_id.h>
#include <ydb/core/tx/data_events/payload_helper.h>
#include <yql/essentials/minikql/mkql_alloc.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <initializer_list>
#include <memory>
#include <queue>
#include <utility>

namespace {

using namespace NKikimr;
using namespace NKikimr::NKqp;

constexpr ui64 TestShardId = 1;
constexpr ui64 UnknownShardId = 12345;

TVector<TKeyDesc::TPartitionInfo> MakeSingleShardPartitions() {
    TVector<TKeyDesc::TPartitionInfo> partitions;
    // A default range (empty EndKeyPrefix) covers all keys up to +inf, so every
    // written row lands on TestShardId.
    auto& partition = partitions.emplace_back(TestShardId);
    partition.Range = TKeyDesc::TPartitionRangeInfo{};
    return partitions;
}

NKikimrKqp::TKqpColumnMetadataProto MakeColumn(const TString& name, const ui32 id, const ui32 typeId) {
    NKikimrKqp::TKqpColumnMetadataProto column;
    column.SetName(name);
    column.SetId(id);
    column.SetTypeId(typeId);
    return column;
}

class TShardedWriteControllerFixture : public NUnitTest::TBaseTestCase {
public:
    TShardedWriteControllerFixture()
        : Alloc(std::make_shared<NMiniKQL::TScopedAlloc>(__LOCATION__))
    {
        Controller = CreateShardedWriteController(TShardedWriteControllerSettings{}, Alloc);
        Controller->OnPartitioningChanged(std::make_shared<TPartitioning>(MakeSingleShardPartitions()));
    }

    void WriteRound(const ui64 key, const ui64 value, const IShardedWriteController::TWriteToken token,
            bool flush = true) {
        WriteRows({{key, value}}, token, flush);
    }

    // Keep the rows under one token so a flush can put them in the same CELLVEC.
    void WriteRows(std::initializer_list<std::pair<ui64, ui64>> rows,
            IShardedWriteController::TWriteToken token, bool flush = true) {
        TVector<NKikimrKqp::TKqpColumnMetadataProto> keyColumns;
        keyColumns.push_back(MakeColumn("key", 1, NScheme::NTypeIds::Uint64));

        TVector<NKikimrKqp::TKqpColumnMetadataProto> inputColumns;
        inputColumns.push_back(MakeColumn("key", 1, NScheme::NTypeIds::Uint64));
        inputColumns.push_back(MakeColumn("value", 2, NScheme::NTypeIds::Uint64));

        Controller->Open(
            token,
            TTableId(1, 2),
            NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
            std::move(keyColumns),
            std::move(inputColumns),
            /* defaultColumnsCount */ 0,
            /* mvccSnapshot */ std::nullopt);

        auto batcher = CreateRowsBatcher(/* columnsCount */ 2, Alloc);
        for (const auto& [key, value] : rows) {
            batcher->AddCell(TCell::Make(key));
            batcher->AddCell(TCell::Make(value));
            batcher->AddRow();
        }
        Controller->Write(token, batcher->Flush());
        if (!flush) {
            return;
        }
        Controller->FlushBuffers();

        Controller->Close(token);
        Controller->FlushBuffers();
    }

protected:
    std::shared_ptr<NMiniKQL::TScopedAlloc> Alloc;
    IShardedWriteControllerPtr Controller;
};

class TAncestorsControllerFixture : public TShardedWriteControllerFixture {
public:
    TAncestorsControllerFixture() {
        TShardedWriteControllerSettings settings;
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{TestShardId, std::nullopt}});
    }

    void SetPartitions(const TVector<std::pair<ui64, std::optional<ui64>>>& ranges) {
        TVector<TKeyDesc::TPartitionInfo> partitions;
        for (const auto& [shardId, end] : ranges) {
            auto& partition = partitions.emplace_back(shardId);
            partition.Range = TKeyDesc::TPartitionRangeInfo{};
            if (end) {
                const TVector<TCell> cells{TCell::Make(*end)};
                partition.Range->EndKeyPrefix = TSerializedCellVec(cells);
            }
        }
        Controller->OnPartitioningChanged(std::make_shared<TPartitioning>(std::move(partitions)));
    }

    void Reroute() {
        Controller->ReRouteShards(Controller->GetDeletedShards());
    }

    std::unique_ptr<NEvents::TDataEvents::TEvWrite> Capture(ui64 shardId) {
        auto ev = std::make_unique<NEvents::TDataEvents::TEvWrite>(NKikimrDataEvents::TEvWrite::MODE_IMMEDIATE);
        Controller->PrepareMessageMetadata(shardId);
        Controller->SerializeMessageToPayload(shardId, *ev, false);
        return ev;
    }

    static void Check(const NEvents::TDataEvents::TEvWrite& ev, size_t index,
            const TVector<ui64>& ancestors, ui64 wsn, const TVector<ui64>& keys) {
        UNIT_ASSERT(index < ev.Record.OperationsSize());
        const auto& op = ev.Record.GetOperations(index);
        UNIT_ASSERT_VALUES_EQUAL(op.GetWriteSeqNum().GetWriterIndex(), 7);
        UNIT_ASSERT_VALUES_EQUAL(op.GetWriteSeqNum().GetWriteSeqNum(), wsn);
        UNIT_ASSERT_VALUES_EQUAL(op.AncestorsSize(), ancestors.size());
        for (size_t i = 0; i < ancestors.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(op.GetAncestors(i), ancestors[i]);
        }
        NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(ev);
        TSerializedCellMatrix matrix;
        UNIT_ASSERT(TSerializedCellMatrix::TryParse(reader.GetDataFromPayload(op.GetPayloadIndex()), matrix));
        UNIT_ASSERT_VALUES_EQUAL(matrix.GetRowCount(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(matrix.GetCell(i, 0).AsValue<ui64>(), keys[i]);
        }
    }
};

IShardedWriteController::TMessageMetadata MetadataWithCookie(const ui64 cookie) {
    IShardedWriteController::TMessageMetadata metadata;
    metadata.Cookie = cookie;
    return metadata;
}

} // namespace

Y_UNIT_TEST_SUITE(KqpWriteTable) {
    Y_UNIT_TEST_F(MultiRowCellVecFitsExactlyAtPayloadLimit, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        // Two matrices share the limit: (6 + 2 * 24) bytes for two rows and (6 + 24) for one.
        settings.DataShardMaxWritePayloadBytes = 84;
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{TestShardId, std::nullopt}});
        WriteRows({{1, 10}, {2, 20}}, 1);
        WriteRound(3, 30, 2);
        WriteRound(4, 40, 3);

        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{TestShardId});
        auto first = Capture(TestShardId);
        UNIT_ASSERT_VALUES_EQUAL(first->Record.OperationsSize(), 2);
        Check(*first, 0, {}, 1, {1, 2});
        Check(*first, 1, {}, 2, {3});
        const auto twoRowBytes = first->GetPayload(first->Record.GetOperations(0).GetPayloadIndex()).GetSize();
        const auto oneRowBytes = first->GetPayload(first->Record.GetOperations(1).GetPayloadIndex()).GetSize();
        UNIT_ASSERT_VALUES_EQUAL(twoRowBytes + oneRowBytes, settings.DataShardMaxWritePayloadBytes);

        const auto firstCookie = Controller->AllocateMessageCookie(TestShardId);
        Controller->OnMessageSent(TestShardId, firstCookie);
        UNIT_ASSERT(Controller->GetPendingFlushShards().empty());
        UNIT_ASSERT(Controller->OnMessageAcknowledged(TestShardId, firstCookie).HasNextData);
        auto last = Capture(TestShardId);
        UNIT_ASSERT_VALUES_EQUAL(last->Record.OperationsSize(), 1);
        Check(*last, 0, {}, 3, {4});
        const auto lastCookie = Controller->AllocateMessageCookie(TestShardId);
        Controller->OnMessageSent(TestShardId, lastCookie);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(TestShardId, lastCookie).IsShardEmpty);
    }

    Y_UNIT_TEST_F(PayloadLimitDrainsOnlyTheSelectedFlush, TAncestorsControllerFixture) {
        // Each two-Uint64 operation serializes to 6 + 2 * (4 + 8) bytes.
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 60;
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, 50}, {2, std::nullopt}});
        for (ui64 key = 1; key <= 5; ++key) {
            WriteRound(key, key, key);
        }
        WriteRound(51, 51, 51);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true).size(), 2);

        auto send = [&](ui64 shard, std::initializer_list<ui64> keys, ui64 firstWsn) {
            auto ev = Capture(shard);
            UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), keys.size());
            NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(*ev);
            size_t bytes = 0;
            size_t i = 0;
            for (ui64 key : keys) {
                Check(*ev, i, {}, firstWsn + i, {key});
                bytes += reader.GetDataFromPayload(ev->Record.GetOperations(i++).GetPayloadIndex()).size();
            }
            UNIT_ASSERT_VALUES_EQUAL(bytes, 30 * keys.size());
            UNIT_ASSERT(bytes <= settings.DataShardMaxWritePayloadBytes);
            const auto cookie = Controller->AllocateMessageCookie(shard);
            Controller->OnMessageSent(shard, cookie);
            return cookie;
        };
        const auto first = send(1, {1, 2}, 1);
        const auto other = send(2, {51}, 1);
        WriteRound(6, 6, 6);
        const auto retry = send(1, {1, 2}, 1);
        UNIT_ASSERT(IsSupersededWriteResult(first, Controller->GetMessageMetadata(1)));
        UNIT_ASSERT(Controller->OnMessageAcknowledged(2, other).IsShardEmpty);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(1, retry).HasNextData);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(1, send(1, {3, 4}, 3)).HasNextData);
        const auto tail = Controller->OnMessageAcknowledged(1, send(1, {5}, 5));
        UNIT_ASSERT(!tail.HasNextData);
        UNIT_ASSERT(!tail.IsShardEmpty);
        UNIT_ASSERT(!Controller->GetMessageMetadata(1));
        Controller->AddCoveringMessages();
        Controller->Close();
        auto finalShards = Controller->StartFlush(/*limitPayload=*/false);
        std::sort(finalShards.begin(), finalShards.end());
        UNIT_ASSERT_VALUES_EQUAL(finalShards, (TVector<ui64>{1, 2}));
        for (ui64 shard : finalShards) {
            const auto final = Controller->PrepareMessageMetadata(shard);
            UNIT_ASSERT(final.IsFinal);
            NEvents::TDataEvents::TEvWrite write(NKikimrDataEvents::TEvWrite::MODE_PREPARE);
            Controller->SerializeMessageToPayload(shard, write, /*isFinalPrepareOrCommit=*/true);
            // Both shards get a covering marker. Only shard 1 still has data to serialize.
            UNIT_ASSERT_VALUES_EQUAL(final.OperationsCount, write.Record.OperationsSize() + 1);
            UNIT_ASSERT_VALUES_EQUAL(write.Record.OperationsSize(), shard == 1 ? 1 : 0);
            if (shard == 1) {
                NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(write);
                const TSerializedCellMatrix matrix(reader.GetDataFromPayload(write.Record.GetOperations(0).GetPayloadIndex()));
                UNIT_ASSERT_VALUES_EQUAL(matrix.GetRowCount(), 1);
                UNIT_ASSERT_VALUES_EQUAL(matrix.GetCell(0, 0).AsValue<ui64>(), 6);
            }
        }
    }

    Y_UNIT_TEST_F(CommitFlushFinishesSelectedPortionsBeforeUnrestrictedTail, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 30; // One two-Uint64 operation.
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, std::nullopt}});
        WriteRound(1, 1, 1);
        WriteRound(2, 2, 2);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
        auto send = [&](ui32 count) {
            UNIT_ASSERT_VALUES_EQUAL(Capture(1)->Record.OperationsSize(), count);
            const auto cookie = Controller->AllocateMessageCookie(1);
            Controller->OnMessageSent(1, cookie);
            return cookie;
        };
        const auto first = send(1);
        WriteRound(3, 3, 3);
        WriteRound(4, 4, 4);
        UNIT_ASSERT(Controller->StartFlush(/*limitPayload=*/false).empty());
        UNIT_ASSERT(Controller->OnMessageAcknowledged(1, first).HasNextData);
        UNIT_ASSERT(!Controller->OnMessageAcknowledged(1, send(1)).HasNextData);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(1, send(2)).IsShardEmpty);
    }

    Y_UNIT_TEST_F(ResolveResumesSelectedPortionsOnly, TAncestorsControllerFixture) {
        for (const bool replaceShard : {false, true}) {
            TShardedWriteControllerSettings settings;
            settings.DataShardMaxWritePayloadBytes = 60; // Two one-row matrices.
            settings.EnableWriteSeqNum = true;
            settings.WriterIndex = 7;
            Controller = CreateShardedWriteController(settings, Alloc);
            SetPartitions({{1, 50}, {2, std::nullopt}});
            for (ui64 key : {1, 2, 3}) {
                WriteRound(key, key, key);
            }
            UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
            UNIT_ASSERT_VALUES_EQUAL(Capture(1)->Record.OperationsSize(), 2);
            Controller->OnMessageSent(1, Controller->AllocateMessageCookie(1));
            Controller->DeferRetryUntilResolve(1);
            // Both the queued row and the row still in the serializer arrived after the trigger.
            WriteRound(4, 4, 4);
            WriteRound(51, 51, 51, /*flush=*/false);
            const ui64 dest = replaceShard ? 3 : 1;
            SetPartitions({{dest, 50}, {2, std::nullopt}});
            Reroute();
            const TVector<ui64> ancestors = replaceShard ? TVector<ui64>{1} : TVector<ui64>{};
            UNIT_ASSERT_VALUES_EQUAL(Controller->GetPendingFlushShards(), TVector<ui64>{dest});
            auto retry = Capture(dest);
            UNIT_ASSERT_VALUES_EQUAL(retry->Record.OperationsSize(), 2);
            Check(*retry, 0, ancestors, 1, {1});
            Check(*retry, 1, ancestors, 2, {2});
            auto ack = [&] {
                const auto cookie = Controller->AllocateMessageCookie(dest);
                Controller->OnMessageSent(dest, cookie);
                return Controller->OnMessageAcknowledged(dest, cookie);
            };
            UNIT_ASSERT(ack().HasNextData);
            auto last = Capture(dest);
            UNIT_ASSERT_VALUES_EQUAL(last->Record.OperationsSize(), 1);
            Check(*last, 0, ancestors, 3, {3});
            UNIT_ASSERT(!ack().HasNextData);
            UNIT_ASSERT(Controller->GetPendingFlushShards().empty());
            UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true).size(), 2);
            Check(*Capture(dest), 0, ancestors, 4, {4});
            Check(*Capture(2), 0, {}, 1, {51});
        }
    }

    Y_UNIT_TEST_F(MergePreservesOutstandingWriteOnIndependentShard, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 60; // Both source shards' operations fit after the merge.
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, 25}, {2, 50}, {3, std::nullopt}});
        WriteRound(10, 10, 1);
        WriteRound(30, 30, 2);
        WriteRound(60, 60, 3);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true).size(), 3);
        auto send = [&](ui64 shard, const TVector<ui64>& ancestors, ui64 wsn, ui64 key) {
            auto ev = Capture(shard);
            UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), 1);
            Check(*ev, 0, ancestors, wsn, {key});
            const auto cookie = Controller->AllocateMessageCookie(shard);
            Controller->OnMessageSent(shard, cookie);
            return cookie;
        };
        send(1, {}, 1, 10);
        send(2, {}, 1, 30);
        const auto independentCookie = send(3, {}, 1, 60);
        WriteRound(61, 61, 4);

        // Shards 1 and 2 merge into a new tablet. Shard 3 keeps its range and its outstanding WRITE.
        Controller->DeferRetryUntilResolve(1);
        SetPartitions({{4, 50}, {3, std::nullopt}});
        Reroute();
        UNIT_ASSERT_VALUES_EQUAL(Controller->GetPendingFlushShards(), TVector<ui64>{4});
        auto merged = Capture(4);
        UNIT_ASSERT_VALUES_EQUAL(merged->Record.OperationsSize(), 2);
        THashSet<ui64> sources;
        for (size_t i = 0; i < 2; ++i) {
            const auto& op = merged->Record.GetOperations(i);
            UNIT_ASSERT_VALUES_EQUAL(op.AncestorsSize(), 1);
            const ui64 source = op.GetAncestors(0);
            Check(*merged, i, {source}, 1, {source == 1 ? 10u : 30u});
            sources.insert(source);
        }
        UNIT_ASSERT(sources.contains(1) && sources.contains(2));
        const auto cookie = Controller->AllocateMessageCookie(4);
        Controller->OnMessageSent(4, cookie);
        UNIT_ASSERT(Controller->GetPendingFlushShards().empty());
        UNIT_ASSERT(Controller->OnMessageAcknowledged(4, cookie).IsShardEmpty);

        UNIT_ASSERT_VALUES_EQUAL(Controller->GetMessageMetadata(3)->Cookie, independentCookie);
        const auto ack = Controller->OnMessageAcknowledged(3, independentCookie);
        UNIT_ASSERT(!ack.IsShardEmpty);
        UNIT_ASSERT(!ack.HasNextData);
        UNIT_ASSERT(Controller->GetPendingFlushShards().empty());
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{3});
        UNIT_ASSERT(Controller->OnMessageAcknowledged(3, send(3, {}, 2, 61)).IsShardEmpty);
    }

    Y_UNIT_TEST_F(OverlappingFlushesPackTheRemainingOperationsTogether, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 60; // Two one-row operations.
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, std::nullopt}});
        for (ui64 key : {1, 2, 3}) {
            WriteRound(key, key, key);
        }
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
        UNIT_ASSERT_VALUES_EQUAL(Capture(1)->Record.OperationsSize(), 2);
        const auto first = Controller->AllocateMessageCookie(1);
        Controller->OnMessageSent(1, first);

        WriteRound(4, 4, 4);
        UNIT_ASSERT(Controller->StartFlush(/*limitPayload=*/true).empty());
        UNIT_ASSERT(Controller->OnMessageAcknowledged(1, first).HasNextData);
        auto tail = Capture(1);
        UNIT_ASSERT_VALUES_EQUAL(tail->Record.OperationsSize(), 2);
        Check(*tail, 0, {}, 3, {3});
        Check(*tail, 1, {}, 4, {4});
        const auto cookie = Controller->AllocateMessageCookie(1);
        Controller->OnMessageSent(1, cookie);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(1, cookie).IsShardEmpty);
    }

    Y_UNIT_TEST_F(SplitPacksSelectedOperationsByFragmentSize, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 60;
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, std::nullopt}});
        for (ui64 key : {10, 20, 30, 40}) {
            WriteRound(key, key, key);
        }
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
        UNIT_ASSERT_VALUES_EQUAL(Capture(1)->Record.OperationsSize(), 2);
        Controller->OnMessageSent(1, Controller->AllocateMessageCookie(1));
        SetPartitions({{2, 15}, {3, std::nullopt}});
        Reroute();
        auto send = [&](ui64 shard, ui64 firstWsn, ui64 lastWsn) {
            auto ev = Capture(shard);
            UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), lastWsn - firstWsn + 1);
            for (ui64 wsn = firstWsn; wsn <= lastWsn; ++wsn) {
                TVector<ui64> keys;
                const ui64 key = wsn * 10;
                if ((key < 15 ? 2u : 3u) == shard) {
                    keys.push_back(key);
                }
                Check(*ev, wsn - firstWsn, {1}, wsn, keys);
            }
            const auto cookie = Controller->AllocateMessageCookie(shard);
            Controller->OnMessageSent(shard, cookie);
            return Controller->OnMessageAcknowledged(shard, cookie);
        };
        // A row takes 30 bytes and an empty fragment 6. The left shard fits 30+6+6+6,
        // while the right shard sends 6+30 followed by 30+30.
        UNIT_ASSERT(send(2, 1, 4).IsShardEmpty);
        UNIT_ASSERT(send(3, 1, 2).HasNextData);
        UNIT_ASSERT(send(3, 3, 4).IsShardEmpty);
    }

    Y_UNIT_TEST_F(MergeKeepsUnselectedTailsForNextFlush, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 36; // 30 bytes for the row and 6 for its empty sibling.
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, std::nullopt}});
        WriteRound(10, 10, 1);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
        UNIT_ASSERT_VALUES_EQUAL(Capture(1)->Record.OperationsSize(), 1);
        Controller->OnMessageSent(1, Controller->AllocateMessageCookie(1));
        WriteRound(20, 20, 2);

        SetPartitions({{2, 15}, {3, std::nullopt}});
        Reroute();
        for (ui64 child : {2, 3}) {
            auto meta = Controller->PrepareMessageMetadata(child);
            UNIT_ASSERT_VALUES_EQUAL(meta.OperationsCount, 1);
            Controller->OnMessageSent(child, Controller->AllocateMessageCookie(child));
        }
        SetPartitions({{4, std::nullopt}});
        Reroute();
        auto merged = Capture(4);
        UNIT_ASSERT_VALUES_EQUAL(merged->Record.OperationsSize(), 2);
        THashSet<ui64> branches;
        for (size_t i = 0; i < 2; ++i) {
            const auto child = merged->Record.GetOperations(i).GetAncestors(1);
            UNIT_ASSERT(branches.insert(child).second);
            Check(*merged, i, {1, child}, 1, child == 2 ? TVector<ui64>{10} : TVector<ui64>{});
        }
        UNIT_ASSERT(branches.contains(2) && branches.contains(3));
        const auto cookie = Controller->AllocateMessageCookie(4);
        Controller->OnMessageSent(4, cookie);
        const auto ack = Controller->OnMessageAcknowledged(4, cookie);
        UNIT_ASSERT(!ack.HasNextData);
        UNIT_ASSERT(!ack.IsShardEmpty);
        UNIT_ASSERT(Controller->GetPendingFlushShards().empty());
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{4});
        auto tail = Capture(4);
        UNIT_ASSERT_VALUES_EQUAL(tail->Record.OperationsSize(), 2);
        for (size_t i = 0; i < 2; ++i) {
            const auto child = tail->Record.GetOperations(i).GetAncestors(1);
            UNIT_ASSERT_VALUES_EQUAL(branches.erase(child), 1);
            Check(*tail, i, {1, child}, 2, child == 3 ? TVector<ui64>{20} : TVector<ui64>{});
        }
        const auto tailCookie = Controller->AllocateMessageCookie(4);
        Controller->OnMessageSent(4, tailCookie);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(4, tailCookie).IsShardEmpty);
    }

    Y_UNIT_TEST_F(MergeSplitsReplayOperationsAtPayloadLimit, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 30;
        settings.EnableWriteSeqNum = true;
        settings.WriterIndex = 7;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, std::nullopt}});
        WriteRound(10, 10, 1);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
        Capture(1);
        Controller->OnMessageSent(1, Controller->AllocateMessageCookie(1));

        SetPartitions({{2, 15}, {3, std::nullopt}});
        Reroute();
        for (ui64 child : {2, 3}) {
            Capture(child);
            Controller->OnMessageSent(child, Controller->AllocateMessageCookie(child));
        }
        // Both replies were lost. The merged shard needs a 30-byte operation for
        // the branch containing the row and a 6-byte operation for its empty sibling.
        SetPartitions({{4, std::nullopt}});
        Reroute();
        THashSet<ui64> branches;
        for (size_t message = 0; message < 2; ++message) {
            auto ev = Capture(4);
            UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), 1);
            const auto& op = ev->Record.GetOperations(0);
            const ui64 child = op.GetAncestors(1);
            UNIT_ASSERT(branches.insert(child).second);
            Check(*ev, 0, {1, child}, 1, child == 2 ? TVector<ui64>{10} : TVector<ui64>{});
            NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(*ev);
            UNIT_ASSERT_VALUES_EQUAL(reader.GetDataFromPayload(op.GetPayloadIndex()).size(), child == 2 ? 30 : 6);
            const auto cookie = Controller->AllocateMessageCookie(4);
            Controller->OnMessageSent(4, cookie);
            // An overlapping flush cannot send the next operation before this reply.
            UNIT_ASSERT(Controller->StartFlush(/*limitPayload=*/true).empty());
            const auto ack = Controller->OnMessageAcknowledged(4, cookie);
            UNIT_ASSERT_VALUES_EQUAL(ack.HasNextData, message == 0);
        }
        UNIT_ASSERT(branches.contains(2) && branches.contains(3));
        UNIT_ASSERT(Controller->IsEmpty());
    }

    Y_UNIT_TEST_F(IndivisibleRowExceedsPayloadLimit, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        // One row with two Uint64 cells needs 6 + 2 * (4 + 8) = 30 bytes in CELLVEC.
        settings.DataShardMaxWritePayloadBytes = 29;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{1, std::nullopt}});
        WriteRound(1, 1, 1);
        UNIT_ASSERT_EXCEPTION_CONTAINS(Controller->StartFlush(/*limitPayload=*/true), TDataShardRowTooLarge,
            "Serialized operation requires 30 bytes, exceeding DataShardMaxWritePayloadBytes of 29");
    }

    Y_UNIT_TEST_F(MultiRowOperationExceedsPayloadLimit, TAncestorsControllerFixture) {
        TShardedWriteControllerSettings settings;
        settings.DataShardMaxWritePayloadBytes = 53;
        Controller = CreateShardedWriteController(settings, Alloc);
        SetPartitions({{TestShardId, std::nullopt}});

        // Each row fits alone (6 + 24 bytes). Together they share one header (6 + 2 * 24 bytes).
        WriteRows({{1, 10}, {2, 20}}, 1);
        UNIT_ASSERT_EXCEPTION_CONTAINS(Controller->StartFlush(/*limitPayload=*/true), TDataShardRowTooLarge,
            "Serialized operation requires 54 bytes, exceeding DataShardMaxWritePayloadBytes of 53");
    }

    Y_UNIT_TEST(DefaultMapKeepsInputPositionsWithoutALookupMatch) {
        const TVector<NKikimrKqp::TKqpColumnMetadataProto> input{
            MakeColumn("key", 1, NScheme::NTypeIds::Uint64),
            MakeColumn("d", 2, NScheme::NTypeIds::Uint64),
            MakeColumn("p", 3, NScheme::NTypeIds::Uint64),
        };
        const TVector<NKikimrKqp::TKqpColumnMetadataProto> lookup{input[2], input[1]};
        UNIT_ASSERT_VALUES_EQUAL(BuildDefaultMap({"key"}, input, lookup), (std::vector<ui32>{0, 0, 0}));
        UNIT_ASSERT_VALUES_EQUAL(BuildDefaultMap({"d"}, input, lookup), (std::vector<ui32>{0, 4, 0}));
    }

    Y_UNIT_TEST_F(ReroutePreservesOversizedRow, TAncestorsControllerFixture) {
        const TString value(9 * 1024 * 1024, 'x');
        for (const bool enableWriteSeqNum : {false, true}) {
            TShardedWriteControllerSettings settings;
            settings.EnableWriteSeqNum = enableWriteSeqNum;
            settings.Inconsistent = !enableWriteSeqNum;
            settings.WriterIndex = 7;
            Controller = CreateShardedWriteController(settings, Alloc);
            SetPartitions({{1, std::nullopt}});

            TVector<NKikimrKqp::TKqpColumnMetadataProto> keyColumns{
                MakeColumn("key", 1, NScheme::NTypeIds::Uint64)};
            TVector<NKikimrKqp::TKqpColumnMetadataProto> inputColumns{
                keyColumns.front(), MakeColumn("value", 2, NScheme::NTypeIds::String)};
            Controller->Open(0, TTableId(1, 2),
                NKikimrDataEvents::TEvWrite::TOperation::OPERATION_UPSERT,
                std::move(keyColumns), std::move(inputColumns), 0, std::nullopt);

            auto batcher = CreateRowsBatcher(2, Alloc);
            batcher->AddCell(TCell::Make(ui64(10)));
            batcher->AddCell(TCell(value.data(), value.size()));
            batcher->AddRow();
            Controller->Write(0, batcher->Flush());
            Controller->Close(0);
            Controller->FlushBuffers();

            auto initial = Capture(1);
            UNIT_ASSERT_VALUES_EQUAL(initial->Record.OperationsSize(), 1);
            NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> initialReader(*initial);
            const auto originalSize = initialReader.GetDataFromPayload(
                initial->Record.GetOperations(0).GetPayloadIndex()).size();
            UNIT_ASSERT(originalSize > 8 * 1024 * 1024);

            SetPartitions({{2, 50}, {3, std::nullopt}});
            Reroute();
            auto rerouted = Capture(2);
            UNIT_ASSERT_VALUES_EQUAL(rerouted->Record.OperationsSize(), 1);
            NEvWrite::TPayloadReader<NEvents::TDataEvents::TEvWrite> reader(*rerouted);
            const auto payload = reader.GetDataFromPayload(rerouted->Record.GetOperations(0).GetPayloadIndex());
            UNIT_ASSERT_VALUES_EQUAL(payload.size(), originalSize);
            TSerializedCellMatrix matrix;
            UNIT_ASSERT(TSerializedCellMatrix::TryParse(payload, matrix));
            UNIT_ASSERT_VALUES_EQUAL(matrix.GetRowCount(), 1);
            UNIT_ASSERT_VALUES_EQUAL(matrix.GetCell(0, 0).AsValue<ui64>(), 10);
            UNIT_ASSERT_C(matrix.GetCell(0, 1).AsBuf() == value, "Reroute changed the oversized value");
        }
    }

    Y_UNIT_TEST_F(RetryAndUnsentReroutesPreserveAncestors, TAncestorsControllerFixture) {
        WriteRound(10, 100, 0);
        UNIT_ASSERT(!Controller->HasInFlightBatches());
        auto initial = Capture(1);
        Check(*initial, 0, {}, 1, {10});
        UNIT_ASSERT(Controller->HasInFlightBatches());
        auto retry = Capture(1);
        Check(*retry, 0, {}, 1, {10});

        SetPartitions({{2, std::nullopt}});
        Reroute();
        UNIT_ASSERT(Controller->HasInFlightBatches());
        // Nothing is sent to 2, but it must still appear in the routing history.
        SetPartitions({{3, std::nullopt}});
        Reroute();
        auto rerouted = Capture(3);
        UNIT_ASSERT_VALUES_EQUAL(rerouted->Record.OperationsSize(), 1);
        Check(*rerouted, 0, {1, 2}, 1, {10});
        Check(*Capture(3), 0, {1, 2}, 1, {10});

        Controller->OnMessageAcknowledged(3, Controller->GetMessageMetadata(3)->Cookie);
        UNIT_ASSERT(!Controller->HasInFlightBatches());
        WriteRound(20, 200, 1);
        // Rerouted WSNs never allocate positions in the destination's current chain.
        Check(*Capture(3), 0, {}, 1, {20});
    }

    Y_UNIT_TEST_F(SplitMergeSplitKeepsBranchRangesAndEmptyFragments, TAncestorsControllerFixture) {
        WriteRound(10, 100, 0);
        SetPartitions({{2, 50}, {3, std::nullopt}});
        Reroute();
        Check(*Capture(2), 0, {1}, 1, {10});
        Check(*Capture(3), 0, {1}, 1, {});

        SetPartitions({{4, std::nullopt}});
        Reroute();
        auto merged = Capture(4);
        UNIT_ASSERT_VALUES_EQUAL(merged->Record.OperationsSize(), 2);
        // Source iteration order is unspecified; independent branches stay separate.
        for (size_t i = 0; i < 2; ++i) {
            const auto source = merged->Record.GetOperations(i).GetAncestors(1);
            UNIT_ASSERT(source == 2 || source == 3);
            Check(*merged, i, {1, source}, 1, source == 2 ? TVector<ui64>{10} : TVector<ui64>{});
        }
        UNIT_ASSERT(merged->Record.GetOperations(0).GetAncestors(1)
            != merged->Record.GetOperations(1).GetAncestors(1));

        SetPartitions({{5, 25}, {6, std::nullopt}});
        Reroute();
        auto left = Capture(5);
        UNIT_ASSERT_VALUES_EQUAL(left->Record.OperationsSize(), 1);
        Check(*left, 0, {1, 2, 4}, 1, {10});
        auto right = Capture(6);
        UNIT_ASSERT_VALUES_EQUAL(right->Record.OperationsSize(), 2);
        for (size_t i = 0; i < 2; ++i) {
            const auto source = right->Record.GetOperations(i).GetAncestors(1);
            Check(*right, i, {1, source, 4}, 1, {});
        }

        // Touching exclusive boundaries do not expand either branch across 50.
        SetPartitions({{5, 25}, {7, 50}, {8, std::nullopt}});
        Reroute();
        auto middle = Capture(7);
        UNIT_ASSERT_VALUES_EQUAL(middle->Record.OperationsSize(), 1);
        Check(*middle, 0, {1, 2, 4, 6}, 1, {});
        auto upper = Capture(8);
        UNIT_ASSERT_VALUES_EQUAL(upper->Record.OperationsSize(), 1);
        Check(*upper, 0, {1, 3, 4, 6}, 1, {});
    }

    Y_UNIT_TEST_F(ReroutePreservesSourceFifoAcrossOwners, TAncestorsControllerFixture) {
        WriteRound(10, 100, 0);
        SetPartitions({{2, std::nullopt}});
        Reroute();
        WriteRound(20, 200, 1);
        WriteRound(30, 300, 2);
        SetPartitions({{3, std::nullopt}});
        Reroute();
        auto ev = Capture(3);
        UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), 3);
        Check(*ev, 0, {1, 2}, 1, {10});
        Check(*ev, 1, {2}, 1, {20});
        Check(*ev, 2, {2}, 2, {30});
    }

    Y_UNIT_TEST_F(FirstReroutedRequestIncludesCompleteTail, TAncestorsControllerFixture) {
        WriteRound(10, 100, 0);
        Controller->PrepareMessageMetadata(1);
        Controller->OnMessageSent(1, Controller->AllocateMessageCookie(1));
        // These batches are queued behind an already prepared/in-flight request.
        WriteRound(20, 200, 1);
        WriteRound(30, 300, 2);
        Controller->Close();
        SetPartitions({{2, std::nullopt}});
        Reroute();
        auto ev = Capture(2);
        UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), 3);
        Check(*ev, 0, {1}, 1, {10});
        Check(*ev, 1, {1}, 2, {20});
        Check(*ev, 2, {1}, 3, {30});
        UNIT_ASSERT(Controller->GetMessageMetadata(2)->IsFinal);
        UNIT_ASSERT(!Controller->HasShard(1));
    }

    Y_UNIT_TEST_F(IncomingAncestorsPrecedePendingCurrent, TAncestorsControllerFixture) {
        WriteRound(10, 100, 0);
        SetPartitions({{2, std::nullopt}});
        WriteRound(20, 200, 1);
        auto current = Capture(2);
        Check(*current, 0, {}, 1, {20});
        const auto oldMetadata = *Controller->GetMessageMetadata(2);
        Controller->OnMessageSent(2, oldMetadata.Cookie);

        Reroute();
        UNIT_ASSERT(IsSupersededWriteResult(oldMetadata.Cookie, Controller->GetMessageMetadata(2)));
        UNIT_ASSERT(Controller->HasInFlightBatches());
        auto ev = Capture(2);
        UNIT_ASSERT_VALUES_EQUAL(ev->Record.OperationsSize(), 2);
        Check(*ev, 0, {1}, 1, {10});
        Check(*ev, 1, {}, 1, {20});
        Controller->OnMessageAcknowledged(2, Controller->GetMessageMetadata(2)->Cookie);
        UNIT_ASSERT(!Controller->HasInFlightBatches());
    }

    Y_UNIT_TEST_F(PartitioningChangeFlushesUsingSourceRange, TAncestorsControllerFixture) {
        WriteRound(10, 100, 0, false);
        SetPartitions({{2, 50}, {3, std::nullopt}});
        Reroute();

        // The same open token must route its next row using the new partitioning.
        auto batcher = CreateRowsBatcher(2, Alloc);
        batcher->AddCell(TCell::Make(ui64(60)));
        batcher->AddCell(TCell::Make(ui64(600)));
        batcher->AddRow();
        Controller->Write(0, batcher->Flush());
        Controller->Close(0);
        Controller->FlushBuffers();

        Check(*Capture(2), 0, {1}, 1, {10});
        auto shard3 = Capture(3);
        UNIT_ASSERT_VALUES_EQUAL(shard3->Record.OperationsSize(), 2);
        Check(*shard3, 0, {1}, 1, {});
        Check(*shard3, 1, {}, 1, {60});
        Controller->OnMessageAcknowledged(2, Controller->GetMessageMetadata(2)->Cookie);
        UNIT_ASSERT(Controller->HasInFlightBatches());
        Controller->OnMessageAcknowledged(3, Controller->GetMessageMetadata(3)->Cookie);
        UNIT_ASSERT(!Controller->HasInFlightBatches());
    }

    Y_UNIT_TEST(ReturningResumesOneRowAtATime) {
        auto alloc = std::make_shared<NMiniKQL::TScopedAlloc>(__LOCATION__);
        auto batcher = CreateRowsBatcher(1, alloc);
        std::queue<IDataBatchPtr> batches;
        for (ui64 value = 0; value < 6; ++value) {
            batcher->AddCell(TCell::Make(value));
            batcher->AddRow();
            if (value % 3 == 2) {
                batches.push(batcher->Flush());
            }
        }

        TReturningRowsCursor cursor;
        for (ui64 expected = 0; expected < 6; ++expected) {
            UNIT_ASSERT(!batches.empty());
            TVector<ui64> attempted;
            auto acceptOne = [&](TConstArrayRef<TCell> row) {
                attempted.push_back(row[0].AsValue<ui64>());
                return attempted.size() == 1;
            };
            // A ready notification allows one row, even when draining continues into the next batch.
            while (!batches.empty() && cursor.Consume(batches.front(), acceptOne)) {
                batches.pop();
            }
            TVector<ui64> expectedAttempts{expected};
            if (expected < 5) {
                expectedAttempts.push_back(expected + 1);
            }
            UNIT_ASSERT_VALUES_EQUAL(attempted, expectedAttempts);
        }
        UNIT_ASSERT(batches.empty());
    }

    Y_UNIT_TEST(SupersededWriteResultFilter) {
        // A result echoing the cookie of the shard's last sent message is processed.
        UNIT_ASSERT(!IsSupersededWriteResult(7, MetadataWithCookie(7)));
        // A result of a superseded message (a resend went out with a fresh cookie,
        // or the message was already acknowledged) is dropped.
        UNIT_ASSERT(IsSupersededWriteResult(6, MetadataWithCookie(7)));
        // A result for a shard unknown to the controller is dropped.
        UNIT_ASSERT(IsSupersededWriteResult(7, std::nullopt));
    }

    Y_UNIT_TEST_F(AccountedMemoryFollowsTokensThroughFlushAndAck, TShardedWriteControllerFixture) {
        constexpr ui64 count = 128;
        constexpr i64 rowBytes = 2 * sizeof(TCell); // WriteRound stores two inline Uint64 cells.
        for (ui64 token = 0; token < count; ++token) {
            WriteRound(token, token, token, /*flush=*/false);
            UNIT_ASSERT_VALUES_EQUAL(Controller->GetMemory(), rowBytes * static_cast<i64>(token + 1));
        }
        for (ui64 token = 0; token < count; ++token) {
            Controller->FlushBuffer(token);
            Controller->Close(token);
            UNIT_ASSERT_VALUES_EQUAL(Controller->GetMemory(), rowBytes * static_cast<i64>(count));
        }
        Controller->PrepareMessageMetadata(TestShardId);
        const auto cookie = Controller->AllocateMessageCookie(TestShardId);
        Controller->OnMessageSent(TestShardId, cookie);
        const auto ack = Controller->OnMessageAcknowledged(TestShardId, cookie);
        UNIT_ASSERT_VALUES_EQUAL(ack.DataSize, rowBytes * count);
        UNIT_ASSERT_VALUES_EQUAL(Controller->GetMemory(), 0);
        Controller->CleanupClosedTokens();
        UNIT_ASSERT_VALUES_EQUAL(Controller->GetMemory(), 0);
    }

    Y_UNIT_TEST_F(ResolveDefersOnlyFailedShard, TAncestorsControllerFixture) {
        SetPartitions({{1, 50}, {2, std::nullopt}});
        WriteRound(10, 100, 0);
        Check(*Capture(1), 0, {}, 1, {10});
        const auto originalCookie = Controller->AllocateMessageCookie(1);
        Controller->OnMessageSent(1, originalCookie);
        Controller->DeferRetryUntilResolve(1);
        Controller->ResetRetries(1, originalCookie);
        const auto deferred = Controller->PrepareMessageMetadata(1);
        UNIT_ASSERT(deferred.WaitingForResolve);
        UNIT_ASSERT_VALUES_EQUAL(deferred.Cookie, originalCookie);
        UNIT_ASSERT_VALUES_EQUAL(deferred.SendAttempts, 1);
        UNIT_ASSERT(Controller->StartFlush(/*limitPayload=*/true).empty());

        WriteRound(20, 200, 1);
        WriteRound(60, 600, 2);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{2});
        Check(*Capture(2), 0, {}, 1, {60});
        const auto secondShardCookie = Controller->AllocateMessageCookie(2);
        Controller->OnMessageSent(2, secondShardCookie);
        UNIT_ASSERT(Controller->OnMessageAcknowledged(2, secondShardCookie).IsShardEmpty);

        UNIT_ASSERT(!Controller->OnMessageAcknowledged(1, originalCookie).IsShardEmpty);
        UNIT_ASSERT(Controller->StartFlush(/*limitPayload=*/true).empty());
        const auto waiting = Controller->PrepareMessageMetadata(1);
        UNIT_ASSERT(waiting.WaitingForResolve);
        UNIT_ASSERT_VALUES_EQUAL(waiting.OperationsCount, 0);

        SetPartitions({{1, 50}, {2, std::nullopt}});
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{1});
        Check(*Capture(1), 0, {}, 2, {20});
    }

    Y_UNIT_TEST_F(LastAckAcrossShards, TShardedWriteControllerFixture) {
        auto partitions = MakeSingleShardPartitions();
        partitions.front().Range->EndKeyPrefix = TSerializedCellVec(TVector<TCell>{TCell::Make<ui64>(10)});
        partitions.emplace_back(TestShardId + 1).Range.ConstructInPlace();
        Controller->OnPartitioningChanged(std::make_shared<TPartitioning>(std::move(partitions)));
        WriteRound(1, 11, 0);
        WriteRound(20, 22, 1);
        auto send = [&](ui64 id) {
            Controller->PrepareMessageMetadata(id);
            const auto cookie = Controller->AllocateMessageCookie(id);
            Controller->OnMessageSent(id, cookie);
            return cookie;
        };
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true).size(), 2);
        const auto first = send(TestShardId);
        UNIT_ASSERT_VALUES_EQUAL(Controller->StartFlush(/*limitPayload=*/true), TVector<ui64>{TestShardId + 1});
        const auto second = send(TestShardId + 1);
        UNIT_ASSERT(Controller->StartFlush(/*limitPayload=*/true).empty());
        const auto beforeAck = Controller->GetMemory();
        auto ack = Controller->OnMessageAcknowledged(TestShardId + 1, second);
        UNIT_ASSERT(ack.IsShardEmpty);
        UNIT_ASSERT(!ack.AllShardQueuesEmpty);
        UNIT_ASSERT_VALUES_EQUAL(Controller->GetMemory(), beforeAck - static_cast<i64>(ack.DataSize));
        ack = Controller->OnMessageAcknowledged(TestShardId, first);
        UNIT_ASSERT(ack.AllShardQueuesEmpty);
        UNIT_ASSERT_VALUES_EQUAL(Controller->GetMemory(), 0);
    }

    Y_UNIT_TEST_F(FreshCookieForEachMessage, TShardedWriteControllerFixture) {
        WriteRound(1, 11, 0);

        // Before the first send the shard holds a not-yet-used marker cookie; every
        // outbound message, the first attempt or a resend, mints its own fresh cookie.
        // The send-path lookup builds the pending batches into flight.
        const auto firstMetadata = Controller->PrepareMessageMetadata(TestShardId);
        UNIT_ASSERT_VALUES_EQUAL(firstMetadata.OperationsCount, 1);

        const ui64 firstCookie = Controller->AllocateMessageCookie(TestShardId);
        Controller->OnMessageSent(TestShardId, firstCookie);

        // A resend mints a distinct fresh cookie.
        const ui64 resendCookie = Controller->AllocateMessageCookie(TestShardId);
        UNIT_ASSERT(resendCookie != firstCookie);
        Controller->OnMessageSent(TestShardId, resendCookie);

        // Only the result echoing the last minted cookie may acknowledge the
        // round: a stale cookie (e.g. the result of the original attempt after
        // a resend) is a superseded result - the write actor filters it out
        // with IsSupersededWriteResult before it ever reaches the controller,
        // and OnMessageAcknowledged treats it as a bug.
        const auto acknowledged = Controller->OnMessageAcknowledged(TestShardId, resendCookie);
        UNIT_ASSERT(acknowledged.IsShardEmpty);
        UNIT_ASSERT(!Controller->GetMessageMetadata(TestShardId));

        // A second round mints a fresh cookie again; belated duplicates of the
        // first round's messages carry stale cookies and are filtered out by
        // the write actor with IsSupersededWriteResult before they reach the
        // controller.
        WriteRound(2, 22, 1);
        const auto secondMetadata = Controller->PrepareMessageMetadata(TestShardId);
        const ui64 secondCookie = Controller->AllocateMessageCookie(TestShardId);
        UNIT_ASSERT(secondCookie != firstCookie && secondCookie != resendCookie);
        Controller->OnMessageSent(TestShardId, secondCookie);

        UNIT_ASSERT(IsSupersededWriteResult(firstCookie, secondMetadata));
        UNIT_ASSERT(IsSupersededWriteResult(resendCookie, Controller->GetMessageMetadata(TestShardId)));

        const auto currentMetadata = Controller->GetMessageMetadata(TestShardId);
        UNIT_ASSERT(currentMetadata);
        UNIT_ASSERT_VALUES_EQUAL(currentMetadata->Cookie, secondCookie);

        // The result of the second round is acknowledged.
        const auto secondAck = Controller->OnMessageAcknowledged(TestShardId, secondCookie);
        UNIT_ASSERT(secondAck.IsShardEmpty);
        UNIT_ASSERT(!Controller->GetMessageMetadata(TestShardId));
    }

    Y_UNIT_TEST_F(ReadOnlyLookupsDoNotAlterShardSet, TShardedWriteControllerFixture) {
        WriteRound(1, 11, 0);

        Controller->PrepareMessageMetadata(TestShardId);
        const ui64 cookie = Controller->AllocateMessageCookie(TestShardId);
        Controller->OnMessageSent(TestShardId, cookie);
        UNIT_ASSERT(Controller->GetMessageMetadata(TestShardId));

        // Acknowledge the round: the shard stays registered (needed for the
        // external-prepare exclusion) but is empty, and a read-only metadata
        // lookup for it returns nothing without removing or altering the entry.
        const auto acknowledged = Controller->OnMessageAcknowledged(TestShardId, cookie);
        UNIT_ASSERT(acknowledged.IsShardEmpty);
        UNIT_ASSERT(!Controller->GetMessageMetadata(TestShardId));

        // Lookups for shards unknown to the controller must not create entries
        // (the write actor drops results of such shards before any lookup, and
        // direct metadata lookups for them are asserted in the controller), so
        // the unknown shard stays unknown and does not leak into the shard set.
        UNIT_ASSERT(!Controller->HasShard(UnknownShardId));

        const auto shardIds = Controller->GetShardsIds();
        UNIT_ASSERT_VALUES_EQUAL(shardIds.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(shardIds[0], TestShardId);
        UNIT_ASSERT_VALUES_EQUAL(Controller->GetShardsCount(), 1);
    }
}
