#pragma once

#include "events.h"

#include <ydb/core/tablet_flat/flat_database.h>
#include <ydb/core/tablet_flat/flat_part_laid.h>
#include <ydb/core/tablet_flat/flat_page_frames.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NFake::NS3PartTest {

inline constexpr ui32 TableId = 101;
enum class EAction { Create, WriteHot, WriteCold, ReadHot, ReadCold, Read };

class TPartTx final : public NTabletFlatExecutor::ITransaction {
    static constexpr ui32 Key = 1, Time = 2, Value = 3, Marker = 4;
    static constexpr ui32 HotChannel = 2, ColdChannel = 3, ColdTier = 42;
    static constexpr ui64 ColdFirst = 4, End = 7;

public:
    TPartTx(EAction action, const TActorId& replyTo, bool keyIndexInDescriptor, bool groupIndexesInDescriptor)
        : Action(action)
        , ReplyTo(replyTo)
        , KeyIndexInDescriptor(keyIndexInDescriptor)
        , GroupIndexesInDescriptor(groupIndexesInDescriptor)
    { }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        auto& db = txc.DB;
        switch (Action) {
            case EAction::Create:
                Create(db);
                return true;
            case EAction::WriteHot:
                Write(db, 1, ColdFirst);
                return true;
            case EAction::WriteCold:
                Write(db, ColdFirst, End);
                return true;
            case EAction::ReadHot:
                return ReadKeys(db, 1, ColdFirst);
            case EAction::ReadCold:
                return ReadKeys(db, ColdFirst, End);
            case EAction::Read:
                CheckParts(db);
                return Scan(db);
        }
        Y_ABORT();
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(ReplyTo, new TEvents::TEvWakeup);
    }

private:
    void Create(NTable::TDatabase& db) const {
        auto compaction = NLocalDb::CreateDefaultUserTablePolicy();
        compaction->Generations.back().TierId = ColdTier;
        // Force multiple data pages and an actual B-tree index in each column group.
        compaction->MinDataPageSize = 1;
        NTable::TTieringPolicy cooling{
            .ColumnTag = Time,
            .Unit = NKikimrSchemeOp::TTTLSettings::UNIT_SECONDS,
            .Rules = {{.TierId = ColdTier, .Ranges = {{.To = NTable::TTierAbsoluteBound{10'000'000}}}}},
        };
        db.Alter()
            .AddTable("s3-part", TableId)
            .AddColumn(TableId, "key", Key, NScheme::NTypeIds::Uint64, false, false)
            .AddColumn(TableId, "timestamp", Time, NScheme::NTypeIds::Uint64, false, false)
            .AddColumn(TableId, "value", Value, NScheme::NTypeIds::String, false, false)
            .AddColumn(TableId, "marker", Marker, NScheme::NTypeIds::Uint64, false, false)
            .AddColumnToKey(TableId, Key)
            .SetRoom(TableId, 0, HotChannel, {HotChannel}, HotChannel)
            .AddFamily(TableId, 1, 0)
            .AddColumnToFamily(TableId, Marker, 1)
            .SetRoom(TableId, ColdTier, ColdChannel, {ColdChannel}, ColdChannel)
            .AddFamily(TableId, ColdTier, ColdTier, /* isNamedTier */ true)
            .SetFamilyBlobs(TableId, 0, 64, 512)
            .SetFamilyBlobs(TableId, ColdTier, 64, 512)
            .SetFamilyIndexPlacement(TableId, ColdTier, KeyIndexInDescriptor, GroupIndexesInDescriptor)
            .SetCompactionPolicy(TableId, *compaction)
            .SetTieringPolicy(TableId, cooling);
    }

    static TString Payload(ui64 key) {
        // One inline, one outer and one external value in each output part.
        constexpr size_t sizes[] = {16, 128, 1024};
        return TString(sizes[(key - 1) % 3], 'A' + key);
    }

    static void Write(NTable::TDatabase& db, ui64 begin, ui64 end) {
        for (ui64 key = begin; key != end; ++key) {
            const TString data = Payload(key);
            const auto time = NScheme::TUint64::TInstance(key < ColdFirst ? 60 : 1);
            const auto marker = NScheme::TUint64::TInstance(key * 10);
            const auto value = NScheme::TString::TInstance(data);
            db.Update(TableId, NTable::ERowOp::Upsert, {NScheme::TUint64::TInstance(key)}, {
                {Time, NTable::ECellOp::Set, time},
                {Value, NTable::ECellOp::Set, value},
                {Marker, NTable::ECellOp::Set, marker},
            });
        }
    }

    static void CheckRow(ui64 key, const NTable::TRowState& row) {
        UNIT_ASSERT_VALUES_EQUAL(row.Get(0).AsValue<ui64>(), key);
        UNIT_ASSERT_VALUES_EQUAL(row.Get(1).AsBuf(), Payload(key));
        UNIT_ASSERT_VALUES_EQUAL(row.Get(2).AsValue<ui64>(), key * 10);
    }

    static bool ReadKeys(NTable::TDatabase& db, ui64 begin, ui64 end) {
        for (ui64 key = begin; key != end; ++key) {
            NTable::TRowState row;
            const auto ready = db.Select(TableId, {NScheme::TUint64::TInstance(key)}, {Key, Value, Marker}, row);
            if (ready == NTable::EReady::Page) {
                return false;
            }
            UNIT_ASSERT(ready == NTable::EReady::Data);
            CheckRow(key, row);
        }
        return true;
    }

    static bool Scan(NTable::TDatabase& db) {
        const TVector<NTable::TTag> tags{Key, Value, Marker};
        auto it = db.IterateRange(TableId, {}, tags);
        ui64 key = 1;
        NTable::EReady ready;
        while ((ready = it->Next(NTable::ENext::All)) == NTable::EReady::Data) {
            CheckRow(key++, it->Row());
        }
        if (ready == NTable::EReady::Page) {
            return false;
        }
        UNIT_ASSERT(ready == NTable::EReady::Gone);
        UNIT_ASSERT_VALUES_EQUAL(key, End);
        return true;
    }

    void CheckParts(const NTable::TDatabase& db) const {
        const auto parts = db.GetTableParts(TableId);
        UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
        size_t coldParts = 0;
        for (const auto& part : parts) {
            const ui32 channel = part->GetDataChannel({});
            UNIT_ASSERT(channel == HotChannel || channel == ColdChannel);
            coldParts += channel == ColdChannel;
            UNIT_ASSERT_VALUES_EQUAL(part->GroupsCount, 2);
            UNIT_ASSERT(part->IndexPages.GetBTree({}).LevelCount() > 0);
            UNIT_ASSERT(part->IndexPages.GetBTree(NTable::NPage::TGroupId(1)).LevelCount() > 0);
            UNIT_ASSERT_VALUES_EQUAL(part->GetSlotChannel(part->DescriptorSlot()), HotChannel);
            UNIT_ASSERT_VALUES_EQUAL(part->GetDataChannel(NTable::NPage::TGroupId(1)), channel);
            UNIT_ASSERT_VALUES_EQUAL(part->GetIndexChannel({}), KeyIndexInDescriptor ? HotChannel : channel);
            UNIT_ASSERT_VALUES_EQUAL(part->GetIndexChannel(NTable::NPage::TGroupId(1)),
                GroupIndexesInDescriptor ? HotChannel : channel);
            UNIT_ASSERT(part->Small && part->Large);
            UNIT_ASSERT_VALUES_EQUAL(part->Small->Stats().Items, 1);
            UNIT_ASSERT_VALUES_EQUAL(part->Large->Stats().Items, 1);
            UNIT_ASSERT_VALUES_EQUAL(part->GetPageChannel(NTable::ELargeObj::Outer, 0), channel);
            UNIT_ASSERT_VALUES_EQUAL(part->GetPageChannel(NTable::ELargeObj::Extern, 0), channel);
        }
        UNIT_ASSERT_VALUES_EQUAL(coldParts, 1);
    }

    const EAction Action;
    const TActorId ReplyTo;
    const bool KeyIndexInDescriptor;
    const bool GroupIndexesInDescriptor;
};

inline TEvExecute* MakeRequest(EAction action, const TActorId& replyTo,
        bool keyIndexInDescriptor = true, bool groupIndexesInDescriptor = true) {
    return new TEvExecute(new TPartTx(action, replyTo, keyIndexInDescriptor, groupIndexesInDescriptor));
}

}
