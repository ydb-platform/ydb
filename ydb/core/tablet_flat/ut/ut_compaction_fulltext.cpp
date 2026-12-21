#include <ydb/core/tablet_flat/test/libs/table/test_part.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>
#include <ydb/core/tablet_flat/test/libs/table/test_envs.h>
#include <ydb/core/tablet_flat/test/libs/table/wrap_part.h>
#include <ydb/core/tablet_flat/test/libs/rows/cook.h>

#include <ydb/core/tablet_flat/flat_ops_compact.h>
#include <ydb/core/tablet_flat/flat_part_iter.h>
#include <ydb/core/tablet_flat/flat_scan_feed.h>

#include <ydb/core/base/fulltext.h>
#include <ydb/core/base/table_index.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace NTable {

using namespace NTest;

namespace {

    // Column tags for fulltext index table
    constexpr ui32 TagToken = 1;
    constexpr ui32 TagGen = 2;
    constexpr ui32 TagMaxId = 3;
    constexpr ui32 TagAdded = 4;
    constexpr ui32 TagSegment = 5;
    constexpr ui32 TagPrefix = 6;

    // Build a delta-encoded segment from a sorted list of doc IDs
    TString MakeSegment(const TVector<ui64>& docIds, bool withFreq = false, bool sign = false) {
        NFulltext::TDeltaWriter writer;
        writer.Reset(withFreq, sign);
        for (ui64 id : docIds) {
            writer.Add(id, 1);
        }
        auto buf = writer.GetBuf();
        return TString((const char*)buf.data(), buf.size());
    }

    // Read doc IDs back from a delta-encoded segment
    TVector<ui64> ReadSegment(TStringBuf data, bool withFreq = false, bool sign = false) {
        NFulltext::TDeltaReader reader(
            TConstArrayRef<ui8>((const ui8*)data.data(), data.size()), withFreq, sign);
        TVector<ui64> result;
        ui64 docId;
        ui32 freq;
        while (reader.Read(docId, freq)) {
            result.push_back(docId);
        }
        return result;
    }

    NTest::TLayoutCook MakeFulltextLayout() {
        NTest::TLayoutCook lay;
        lay
            .Col(0, TagToken,   NScheme::NTypeIds::String)
            .Col(0, TagGen,     NScheme::NTypeIds::Uint64)
            .Col(0, TagMaxId,   NScheme::NTypeIds::Uint64)
            .Col(0, TagAdded,   NScheme::NTypeIds::Bool)
            .Col(0, TagSegment, NScheme::NTypeIds::String)
            .Key({ TagToken, TagGen, TagMaxId });
        return lay;
    }

    NTest::TLayoutCook MakePrefixedFulltextLayout() {
        NTest::TLayoutCook lay;
        lay
            .Col(0, TagPrefix,  NScheme::NTypeIds::String)
            .Col(0, TagToken,   NScheme::NTypeIds::String)
            .Col(0, TagGen,     NScheme::NTypeIds::Uint64)
            .Col(0, TagMaxId,   NScheme::NTypeIds::Uint64)
            .Col(0, TagAdded,   NScheme::NTypeIds::Bool)
            .Col(0, TagSegment, NScheme::NTypeIds::String)
            .Key({ TagPrefix, TagToken, TagGen, TagMaxId });
        return lay;
    }

    // Test compaction helper that routes through TFulltextCompact
    class TFulltextCompaction : protected IVersionScan {
        class TMyScan : public TFeed {
        public:
            TMyScan(IScan *scan, const TSubset &subset, IPages *env)
                : TFeed(scan, subset)
                , Env(env)
            {
                Conf.NoErased = false;
            }

            IPages* MakeEnv() override { return Env; }

            TPartView LoadPart(const TIntrusiveConstPtr<TColdPart>&) override {
                Y_ABORT("not supported");
            }

            IPages * const Env = nullptr;
        };

    public:
        TFulltextCompaction(bool isFinal, ui32 maxSegment = 10000)
            : IsFinal_(isFinal)
            , MaxSegment_(maxSegment)
            , Env(new NTest::TTestEnv)
        {}

        TPartEggs Do(const TPartEggs &eggs, TRowVersion minVer) {
            return Do(eggs.Scheme, { &eggs }, minVer);
        }

        TPartEggs Do(TIntrusiveConstPtr<TRowScheme> scheme, TVector<const TPartEggs*> eggs, TRowVersion minVer) {
            TVector<TPartView> partView;
            for (auto &one : eggs) {
                for (const auto &part : one->Parts) {
                    Y_ENSURE(part->Slices, "Missing part slices");
                    partView.push_back({ part, nullptr, part->Slices });
                }
            }
            return Do(TSubset(TEpoch::Zero(), std::move(scheme), std::move(partView)), minVer);
        }

        TPartEggs Do(const TSubset &subset, TRowVersion minVer) {
            auto logo = TLogoBlobID(0, 0, ++Serial, 0, 0, 0);
            auto *scheme = new TPartScheme(subset.Scheme->Cols);

            NPage::TConf conf;
            conf.MaxRows = subset.MaxRows();
            conf.MinRowVersion = minVer;
            conf.Final = IsFinal_;

            NTest::TWriterBundle blocks(scheme->Groups.size(), logo);

            Tags = subset.Scheme->Tags();
            Writer = new TPartWriter(scheme, Tags, blocks, conf, subset.Epoch());

            // Set up TCompactCfg for fulltext
            auto params = MakeHolder<TCompactionParams>();
            params->IsFinal = IsFinal_;
            CompactCfg = MakeHolder<NTabletFlatExecutor::TCompactCfg>(std::move(params));
            CompactCfg->Outputs.emplace_back();
            CompactCfg->IsFulltextCompact = true;
            CompactCfg->FulltextAddedTag = TagAdded;
            CompactCfg->FulltextSegmentTag = TagSegment;
            CompactCfg->FulltextMaxSegment = MaxSegment_;
            CompactCfg->FulltextKeySize = 8;
            CompactCfg->FulltextWithRelevance = false;
            CompactCfg->FulltextKeySigned = false;
            CompactCfg->Outputs.front().Layout.MinRowVersion = minVer;

            FtState = NTabletFlatExecutor::TFulltextCompact::Init(
                CompactCfg.Get(), subset.Scheme, Writer);
            Y_ENSURE(FtState, "TFulltextCompact::Init failed");

            TMyScan scanner(this, subset, Env.Get());

            while (true) {
                const auto ready = scanner.Process();
                if (ready == EReady::Data) {
                    // continue
                } else if (ready == EReady::Gone) {
                    FtState->FlushFulltextToken();
                    auto eggs = blocks.Flush(subset.Scheme, Writer->Finish());
                    return eggs;
                } else {
                    Y_ABORT("Unexpected scan result %d", (int)ready);
                }
            }
        }

    private:
        TInitialState Prepare(IDriver*, TIntrusiveConstPtr<TScheme>) override {
            Y_ABORT("Not used in test env");
        }

        EScan Seek(TLead &lead, ui64 seq) override {
            Y_ENSURE(seq < 2, "Too many Seek() calls");
            lead.To(Tags, { }, ESeek::Lower);
            return seq == 0 ? EScan::Feed : EScan::Final;
        }

        EScan BeginKey(TArrayRef<const TCell> key) override {
            FtState->BeginKey(key);
            return EScan::Feed;
        }

        EScan BeginDeltas() override {
            return EScan::Feed;
        }

        EScan Feed(const TRow &row, ui64 txId, ui32 savepointSeqNum) override {
            const NTabletFlatExecutor::TCompactDeltaKey key(txId, savepointSeqNum);
            auto res = Deltas.try_emplace(key, row);
            if (res.second) {
                DeltasOrder.emplace_back(key);
            } else if (!res.first->second.IsFinalized()) {
                res.first->second.Merge(row);
            }
            return EScan::Feed;
        }

        EScan Feed(ELockMode mode, ui64 txId) override {
            if (!IsLocked) {
                FtState->SetLock(mode, txId);
                IsLocked = true;
            }
            return EScan::Feed;
        }

        EScan EndDeltas() override {
            FtState->SaveDeltas(Deltas, DeltasOrder);
            return EScan::Feed;
        }

        EScan Feed(const TRow &row, TRowVersion &rowVersion) override {
            FtState->SaveVersion(row, rowVersion);
            return EScan::Feed;
        }

        EScan EndKey() override {
            FtState->EndKey();
            IsLocked = false;
            return EScan::Feed;
        }

        TAutoPtr<IDestructable> Finish(EStatus) override {
            Y_ABORT("Not used in test env");
        }

        void Describe(IOutputStream &out) const override {
            out << "FulltextCompact{test}";
        }

        bool IsFinal_;
        ui32 MaxSegment_;
        ui32 Serial = 0;
        TAutoPtr<IPages> Env;
        TVector<ui32> Tags;
        TIntrusivePtr<TPartWriter> Writer;
        THolder<NTabletFlatExecutor::TCompactCfg> CompactCfg;
        std::unique_ptr<NTabletFlatExecutor::TFulltextCompact> FtState;
        THashMap<NTabletFlatExecutor::TCompactDeltaKey, TRow> Deltas;
        TSmallVec<NTabletFlatExecutor::TCompactDeltaKey> DeltasOrder;
        bool IsLocked = false;
    };

    // Struct to hold a decoded fulltext row
    struct TFtRow {
        ERowOp RowOp = ERowOp::Upsert;
        TString Prefix;
        TString Token;
        ui64 Gen = 0;
        ui64 MaxId = 0;
        bool Added = true;
        TVector<ui64> DocIds;
    };

    // Read all fulltext rows from compacted output
    TVector<TFtRow> ReadFulltextRows(const TPartEggs& eggs) {
        TVector<TFtRow> rows;
        if (eggs.Parts.empty()) {
            return rows;
        }

        NTest::TWrapPart wrap(eggs);
        NTest::TTestEnv env;
        wrap.Make(&env);

        auto ready = wrap.Seek(TArrayRef<const TCell>(), ESeek::Lower);
        while (ready == EReady::Data) {
            const auto& state = wrap.Apply();
            TFtRow row;
            row.RowOp = state.GetRowState();

            // Key columns are set via KeyPins during RollUp
            // Read from state by position
            auto& scheme = *eggs.Scheme;
            for (const auto& col : scheme.Cols) {
                const auto& cell = state.Get(col.Pos);
                if (col.Tag == TagToken && !cell.IsNull()) {
                    row.Token = TString(cell.Data(), cell.Size());
                } else if (col.Tag == TagPrefix && !cell.IsNull()) {
                    row.Prefix = TString(cell.Data(), cell.Size());
                } else if (col.Tag == TagGen && !cell.IsNull()) {
                    row.Gen = cell.AsValue<ui64>();
                } else if (col.Tag == TagMaxId && !cell.IsNull()) {
                    row.MaxId = cell.AsValue<ui64>();
                } else if (col.Tag == TagAdded && !cell.IsNull()) {
                    row.Added = *reinterpret_cast<const bool*>(cell.Data());
                } else if (col.Tag == TagSegment && !cell.IsNull()) {
                    row.DocIds = ReadSegment(TStringBuf(cell.Data(), cell.Size()));
                }
            }
            rows.push_back(std::move(row));
            ready = wrap.Next();
        }
        return rows;
    }

    i64 DocumentBalance(const TVector<TFtRow>& rows, ui64 docId, TStringBuf prefix = {}) {
        i64 balance = 0;
        for (const auto& row : rows) {
            if (row.RowOp != ERowOp::Upsert || row.Prefix != prefix) {
                continue;
            }
            for (ui64 id : row.DocIds) {
                if (id == docId) {
                    balance += row.Added ? 1 : -1;
                }
            }
        }
        return balance;
    }

} // anonymous namespace

Y_UNIT_TEST_SUITE(TFulltextCompaction) {

    Y_UNIT_TEST(ReplayUncommittedSavepointDeltas) {
        auto lay = MakeFulltextLayout();
        const auto older = MakeSegment({1, 3});
        const auto newer = MakeSegment({2, 3});
        constexpr ui64 txId = 123;
        auto part = TPartCook(lay, { false, 4096 })
            .Delta(txId, 2).AddN(TString("hello"), 100_u64, 3_u64, true, newer)
            .Delta(txId, 1).AddN(TString("hello"), 100_u64, 3_u64, true, older)
            .Finish();

        auto result = TFulltextCompaction(true).Do(part, TRowVersion::Min());
        TTestEnv env;
        TPartIter it(result.Lone().Get(), {TagSegment}, result.Scheme->Keys, &env);
        auto checkDelta = [&](ui32 seqNum, const TString& segment) {
            UNIT_ASSERT(it.IsDelta());
            UNIT_ASSERT_VALUES_EQUAL(it.GetDeltaTxId(), txId);
            UNIT_ASSERT_VALUES_EQUAL(it.GetDeltaSavepointSeqNum(), seqNum);
            TRowState row(1);
            it.ApplyDelta(row);
            UNIT_ASSERT_VALUES_EQUAL(row.Get(0).AsBuf(), segment);
        };
        UNIT_ASSERT_VALUES_EQUAL(it.Seek(0), EReady::Data);
        checkDelta(2, newer);
        UNIT_ASSERT_VALUES_EQUAL(it.SkipDelta(), EReady::Data);
        checkDelta(1, older);
        UNIT_ASSERT_VALUES_EQUAL(it.SkipDelta(), EReady::Gone);
    }

    Y_UNIT_TEST(NonFinalAddedOnly) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 15});
        auto seg2 = MakeSegment({10, 11, 20});
        auto seg3 = MakeSegment({100, 200});
        auto seg4 = MakeSegment({300, 400});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({50, 1}).AddN(TString("hello"), 100_u64, 15_u64, true, seg1)
            .Ver({100, 1}).AddN(TString("hello"), 101_u64, 20_u64, true, seg2)
            // erased key - should be skipped because it's mergeable
            // (it just means some bad guy added and removed a delta segment)
            .Ver({100, 1}).AddOpN(ERowOp::Erase, TString("hello"), 102_u64, 20_u64)
            .Ver({80, 1}).AddN(TString("world"), 200_u64, 200_u64, true, seg3)
            .Ver({90, 1}).AddN(TString("world"), 201_u64, 400_u64, true, seg4)
            .Finish();

        auto result = TFulltextCompaction(false /* non-final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);

        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 100); // max
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 10, 11, 15, 20}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "world");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, 200);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 400);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{100, 200, 300, 400}));
    }

    Y_UNIT_TEST(NonFinalPrefixed) {
        auto lay = MakePrefixedFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 15});
        auto seg2 = MakeSegment({10, 11, 20});
        auto seg3 = MakeSegment({100, 200});
        auto seg4 = MakeSegment({300, 400});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({50, 1}).AddN(TString("hello"), 100_u64, 15_u64, true, seg1, TString("user1"))
            .Ver({100, 1}).AddN(TString("hello"), 101_u64, 20_u64, true, seg2, TString("user1"))
            .Ver({80, 1}).AddN(TString("hello"), 200_u64, 200_u64, true, seg3, TString("user2"))
            .Ver({90, 1}).AddN(TString("hello"), 201_u64, 400_u64, true, seg4, TString("user2"))
            .Finish();

        auto result = TFulltextCompaction(false /* non-final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);

        UNIT_ASSERT_VALUES_EQUAL(rows[0].Prefix, "user1");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 100); // min
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 10, 11, 15, 20}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Prefix, "user2");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, 200);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 400);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{100, 200, 300, 400}));
    }

    Y_UNIT_TEST(NonMergeable) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 15});
        auto seg2 = MakeSegment({10, 11, 20});
        auto seg3 = MakeSegment({2, 4, 50});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            // non-mergeable erase
            .Ver({101, 1}).AddOpN(ERowOp::Erase, TString("hello"), Max<ui64>()-3, 20_u64)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>()-2, 15_u64, true, seg1)
            // non-mergeable delete
            .Ver({101, 1}).AddN(TString("hello"), Max<ui64>()-1, 20_u64, false, seg2)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 50_u64, true, seg3)
            .Finish();

        auto result = TFulltextCompaction(false).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);

        // non-mergeable erase preserved
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Erase);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, Max<ui64>()-3);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 20);
        UNIT_ASSERT(rows[0].DocIds.empty());

        // mergeable rows merged into a single insert
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, Max<ui64>()-2);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 50);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{1, 2, 4, 5, 15, 50}));

        // non-mergeable delete preserved
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[2].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Gen, Max<ui64>()-1);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Added, false);
        UNIT_ASSERT(rows[2].DocIds == (TVector<ui64>{10, 11, 20}));
    }

    Y_UNIT_TEST(NonMergeableBetweenAddDel) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 15});
        auto seg2 = MakeSegment({10, 11, 20});
        auto seg3 = MakeSegment({2, 4, 50});
        auto seg4 = MakeSegment({21, 30});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>()-3, 15_u64, false, seg1)
            .Ver({101, 1}).AddN(TString("hello"), Max<ui64>()-2, 20_u64, true, seg2)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>()-1, 50_u64, true, seg3)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 30_u64, true, seg4)
            .Finish();

        auto result = TFulltextCompaction(false).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);

        // deletes first
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, Max<ui64>()-3);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 15);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, false);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 15}));

        // preserved row
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, Max<ui64>()-2);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{10, 11, 20}));

        // merged additions
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[2].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Gen, Max<ui64>()-1);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].MaxId, 50);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Added, true);
        UNIT_ASSERT(rows[2].DocIds == (TVector<ui64>{2, 4, 21, 30, 50}));
    }

    Y_UNIT_TEST(NonMergeableMaxGenAbortsMerge) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 15});
        auto seg2 = MakeSegment({10, 11, 20});
        auto seg3 = MakeSegment({2, 4, 50});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>()-2, 15_u64, true, seg1)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>()-1, 20_u64, true, seg2)
            // non-mergeable manual table modification
            .Ver({101, 1}).AddN(TString("hello"), Max<ui64>(), 50_u64, true, seg3)
            .Finish();

        auto result = TFulltextCompaction(false).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        // all rows preserved - manual modification aborts compaction
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);

        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, Max<ui64>()-2);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 15);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 15}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, Max<ui64>()-1);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{10, 11, 20}));

        UNIT_ASSERT_VALUES_EQUAL(rows[2].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[2].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Gen, Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(rows[2].MaxId, 50);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Added, true);
        UNIT_ASSERT(rows[2].DocIds == (TVector<ui64>{2, 4, 50}));
    }

    Y_UNIT_TEST(ErasedMaxGenAbortsMerge) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 15});
        auto seg2 = MakeSegment({2, 4, 50});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>()-2, 15_u64, true, seg1)
            // mergeable manual table modification but with an erase
            .Ver({100, 1}).AddOpN(ERowOp::Erase, TString("hello"), Max<ui64>(), 20_u64)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 50_u64, true, seg2)
            .Finish();

        auto result = TFulltextCompaction(false).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        // all rows preserved - erased gen==max rows at non-final level abort compaction
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);

        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, Max<ui64>()-2);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 15);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 15}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Erase);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 20);
        UNIT_ASSERT(rows[1].DocIds.empty());

        UNIT_ASSERT_VALUES_EQUAL(rows[2].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[2].RowOp, ERowOp::Upsert);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Gen, Max<ui64>());
        UNIT_ASSERT_VALUES_EQUAL(rows[2].MaxId, 50);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Added, true);
        UNIT_ASSERT(rows[2].DocIds == (TVector<ui64>{2, 4, 50}));
    }

    Y_UNIT_TEST(NonFinalWithDeletes) {
        auto lay = MakeFulltextLayout();

        auto segAdded1 = MakeSegment({1, 5, 10, 100});
        auto segAdded2 = MakeSegment({101, 150, 200});
        auto segRemoved1 = MakeSegment({5, 50});
        auto segRemoved2 = MakeSegment({10, 150});

        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 100_u64, true, segAdded1)
            .Ver({50, 1}).AddN(TString("hello"), 20_u64, 50_u64, false, segRemoved1)
            .Ver({80, 1}).AddN(TString("hello"), 40_u64, 150_u64, false, segRemoved2)
            // Assume the user is a bad guy and inserted a segment with gen=max manually
            .Ver({60, 1}).AddN(TString("hello"), Max<ui64>(), 200_u64, true, segAdded2)
            .Finish();

        auto result = TFulltextCompaction(false /* non-final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        // Should produce exactly 2 rows: merged added + merged removed
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);

        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 10);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 50);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, false);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{50}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 200);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{1, 100, 101, 200}));
    }

    Y_UNIT_TEST(FinalWithDeletes) {
        auto lay = MakeFulltextLayout();

        auto segAdded1 = MakeSegment({1, 5, 10, 100});
        auto segAdded2 = MakeSegment({101, 150, 200});
        auto segRemoved1 = MakeSegment({5, 50});
        auto segRemoved2 = MakeSegment({10, 150});

        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 100_u64, true, segAdded1)
            .Ver({50, 1}).AddN(TString("hello"), 20_u64, 50_u64, false, segRemoved1)
            .Ver({60, 1}).AddN(TString("hello"), 30_u64, 200_u64, true, segAdded2)
            .Ver({80, 1}).AddN(TString("hello"), 40_u64, 150_u64, false, segRemoved2)
            .Ver({90, 1}).AddOpN(ERowOp::Erase, TString("hello"), Max<ui64>(), 20_u64)
            .Finish();

        auto result = TFulltextCompaction(true /* final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 200);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 100, 101, 200}));
    }

    Y_UNIT_TEST(NonFinalRepeatedDeletes) {
        auto lay = MakeFulltextLayout();
        auto segment = MakeSegment({51});
        auto base = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(1))
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 51_u64, true, segment)
            .Finish();
        auto deltas = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(2))
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 51_u64, false, segment)
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 51_u64, true, segment)
            .Ver({100, 1}).AddN(TString("hello"), 30_u64, 51_u64, false, segment)
            .Finish();

        // The base insert is outside this compaction. Both deletes must retain their weight.
        auto partial = TFulltextCompaction(false).Do(deltas, {100, 1});
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(ReadFulltextRows(partial), 51), -1);

        auto direct = TFulltextCompaction(true).Do(lay.RowScheme(), { &base, &deltas }, {100, 1});
        UNIT_ASSERT(ReadFulltextRows(direct).empty());
        auto staged = TFulltextCompaction(true).Do(lay.RowScheme(), { &base, &partial }, {100, 1});
        UNIT_ASSERT_C(ReadFulltextRows(staged).empty(), "Partial compaction resurrected a deleted document");
    }

    Y_UNIT_TEST(NonFinalReAdd) {
        auto lay = MakeFulltextLayout();

        auto segAdded1 = MakeSegment({1, 5, 10});
        auto segAdded2 = MakeSegment({10});
        auto segRemoved1 = MakeSegment({10, 20});

        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 100_u64, true, segAdded1)
            .Ver({50, 1}).AddN(TString("hello"), 20_u64, 50_u64, false, segRemoved1)
            .Ver({60, 1}).AddN(TString("hello"), 30_u64, 200_u64, true, segAdded2)
            .Finish();

        auto result = TFulltextCompaction(false /* final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, false);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{20}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 10);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{1, 5, 10}));
    }

    Y_UNIT_TEST(NonFinalMultipleSameSignCopies) {
        auto lay = MakeFulltextLayout();
        auto segment = MakeSegment({10});

        // Two added copies of the same document: folding them into one segment would let a single
        // later removal cancel a live document, so the token must be replayed as-is.
        auto adds = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 10_u64, true, segment)
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 10_u64, true, segment)
            .Finish();
        auto addResult = TFulltextCompaction(false /* non-final */).Do(adds, {100, 1});
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(ReadFulltextRows(addResult), 10), 2);

        // Same for two removed copies: collapsing them into one delete marker would lose one
        // removal and could resurrect the document on the final level.
        auto removes = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 10_u64, false, segment)
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 10_u64, false, segment)
            .Finish();
        auto removeResult = TFulltextCompaction(false /* non-final */).Do(removes, {100, 1});
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(ReadFulltextRows(removeResult), 10), -2);
    }

    Y_UNIT_TEST(NonFinalAbortPreservesResetPostings) {
        auto lay = MakeFulltextLayout();
        for (bool added : {true, false}) {
            auto part = NTest::TPartCook(lay, { false, 4096 })
                .Ver({100, 1}).AddOpN(ERowOp::Reset, TString("hello"), 10_u64, 10_u64, added, MakeSegment({7, 10}))
                .Ver({100, 1}).AddN(TString("hello"), 20_u64, 10_u64, added, MakeSegment({10}))
                .Finish();

            // Doc 7 fills an output segment before the two copies of doc 10 force replay.
            auto result = TFulltextCompaction(false /* non-final */, 1 /* maxSegment */).Do(part, {100, 1});
            auto rows = ReadFulltextRows(result);

            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 10);
            UNIT_ASSERT_VALUES_EQUAL(rows[0].RowOp, ERowOp::Reset);
            UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, added);
            UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{7, 10}));
            UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, 20);
            UNIT_ASSERT_VALUES_EQUAL(rows[1].RowOp, ERowOp::Upsert);
            UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, added);
            UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{10}));
        }
    }

    Y_UNIT_TEST(NonFinalAbortDoesNotLeakPrefetchedPosting) {
        auto lay = MakeFulltextLayout();

        // Token "hello" has two added copies of doc 10, so its merge aborts as soon as Read()
        // returns +2 for doc 10. By then doc 20 from the same segment is already prefetched into
        // the merger's look-ahead slot.
        auto hello1 = MakeSegment({10, 20});
        auto hello2 = MakeSegment({10});
        auto world = MakeSegment({30});

        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 20_u64, true, hello1)
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 10_u64, true, hello2)
            // Token "world" is newer than the compaction snapshot, so it is replayed instead of
            // merged and its merger has no readers of its own.
            .Ver({101, 1}).AddN(TString("world"), 300_u64, 30_u64, true, world)
            .Finish();

        auto result = TFulltextCompaction(false /* non-final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        auto tokenBalance = [&](TStringBuf token, ui64 docId) {
            i64 balance = 0;
            for (const auto& row : rows) {
                if (row.RowOp != ERowOp::Upsert || row.Token != token) {
                    continue;
                }
                for (ui64 id : row.DocIds) {
                    if (id == docId) {
                        balance += row.Added ? 1 : -1;
                    }
                }
            }
            return balance;
        };

        // Both copies of doc 10 and the single copy of doc 20 survive in "hello" as-is.
        UNIT_ASSERT_VALUES_EQUAL(tokenBalance("hello", 10), 2);
        UNIT_ASSERT_VALUES_EQUAL(tokenBalance("hello", 20), 1);

        // The aborted "hello" merge must not leak its prefetched doc 20 into "world".
        UNIT_ASSERT_VALUES_EQUAL_C(tokenBalance("world", 20), 0,
            "Prefetched posting leaked from token 'hello' into token 'world'");
        UNIT_ASSERT_VALUES_EQUAL(tokenBalance("world", 30), 1);
    }

    Y_UNIT_TEST(NonFinalPrefixedRepeatedDeltas) {
        auto lay = MakePrefixedFulltextLayout();
        auto segment = MakeSegment({51});
        auto base = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(1))
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 51_u64, true, segment, TString("user1"))
            .Finish();
        auto deltas = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(2))
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 51_u64, false, segment, TString("user1"))
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 51_u64, true, segment, TString("user1"))
            .Ver({100, 1}).AddN(TString("hello"), 30_u64, 51_u64, false, segment, TString("user1"))
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 51_u64, true, segment, TString("user2"))
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 52_u64, true, MakeSegment({52}), TString("user2"))
            .Finish();

        auto partial = TFulltextCompaction(false).Do(deltas, {100, 1});
        auto partialRows = ReadFulltextRows(partial);
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(partialRows, 51, "user1"), -1);
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(partialRows, 51, "user2"), 1);
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(partialRows, 52, "user2"), 1);
        // The independent prefix still merges its disjoint additions normally.
        UNIT_ASSERT_VALUES_EQUAL(partialRows.back().Prefix, "user2");
        UNIT_ASSERT(partialRows.back().DocIds == (TVector<ui64>{51, 52}));

        auto direct = TFulltextCompaction(true).Do(lay.RowScheme(), { &base, &deltas }, {100, 1});
        auto staged = TFulltextCompaction(true).Do(lay.RowScheme(), { &base, &partial }, {100, 1});
        for (const auto* result : { &direct, &staged }) {
            auto rows = ReadFulltextRows(*result);
            UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(rows[0].Prefix, "user2");
            UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
            UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{51, 52}));
        }
    }

    Y_UNIT_TEST(NonFinalMultipleParts) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5, 10});
        auto seg2 = MakeSegment({11, 20, 30});

        auto part1 = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(1))
            .Ver({50, 1}).AddN(TString("hello"), 100_u64, 10_u64, true, seg1)
            .Finish();

        auto part2 = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(2))
            .Ver({100, 1}).AddN(TString("hello"), 101_u64, 30_u64, true, seg2)
            .Finish();

        auto result = TFulltextCompaction(false).Do(lay.RowScheme(), { &part1, &part2 }, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 30);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 10, 11, 20, 30}));
    }

    Y_UNIT_TEST(NonFinalGenSwapWhenNeeded) {
        auto lay = MakeFulltextLayout();

        auto segAdded = MakeSegment({10, 20});
        auto segRemoved = MakeSegment({1, 5});

        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 30_u64, 20_u64, true, segAdded)
            .Ver({100, 1}).AddN(TString("hello"), 50_u64, 20_u64, false, segRemoved)
            .Finish();

        auto result = TFulltextCompaction(false).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 2);

        // Removed should have smaller gen
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 30);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, false);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, 50);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{10, 20}));
    }

    Y_UNIT_TEST(NonFinalKeepsBaseLayoutWithRemovedDelta) {
        auto lay = MakeFulltextLayout();

        // The token's base segments are split across parts: max_id 10 and 30 are in the first one, so
        // only max_id 20 lives in the second one. A removed delta arrives before the second part is
        // compacted (like a table being restored from a backup in batches). Merging the first part
        // alone would resplit the gen==max range and intersect max_id 20 of the untouched segment.
        auto seg1 = MakeSegment({1, 5, 10});
        auto seg2 = MakeSegment({21, 30});
        auto segRemoved = MakeSegment({5});
        auto part1 = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(1))
            .Ver({100, 1}).AddN(TString("hello"), 25_u64, 30_u64, false, segRemoved)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 10_u64, true, seg1)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 30_u64, true, seg2)
            .Finish();
        auto seg3 = MakeSegment({11, 20});
        auto part2 = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(2))
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 20_u64, true, seg3)
            .Finish();

        auto partial = TFulltextCompaction(false /* non-final */).Do(part1, {100, 1});
        auto partialRows = ReadFulltextRows(partial);

        // Only gen==max keys would be merged, so the layout must be preserved as is
        UNIT_ASSERT_VALUES_EQUAL(partialRows.size(), 3);

        UNIT_ASSERT_VALUES_EQUAL(partialRows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(partialRows[0].Gen, 25);
        UNIT_ASSERT_VALUES_EQUAL(partialRows[0].Added, false);
        UNIT_ASSERT(partialRows[0].DocIds == (TVector<ui64>{5}));

        UNIT_ASSERT_VALUES_EQUAL(partialRows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(partialRows[1].Gen, UINT64_MAX);
        UNIT_ASSERT_VALUES_EQUAL(partialRows[1].MaxId, 10);
        UNIT_ASSERT_VALUES_EQUAL(partialRows[1].Added, true);
        UNIT_ASSERT(partialRows[1].DocIds == (TVector<ui64>{1, 5, 10}));

        UNIT_ASSERT_VALUES_EQUAL(partialRows[2].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(partialRows[2].Gen, UINT64_MAX);
        UNIT_ASSERT_VALUES_EQUAL(partialRows[2].MaxId, 30);
        UNIT_ASSERT_VALUES_EQUAL(partialRows[2].Added, true);
        UNIT_ASSERT(partialRows[2].DocIds == (TVector<ui64>{21, 30}));

        // The final compaction over both parts must not trip on an intersecting max_id range
        auto finalEggs = TFulltextCompaction(true /* final */).Do(lay.RowScheme(), { &partial, &part2 }, {100, 1});
        auto finalRows = ReadFulltextRows(finalEggs);

        UNIT_ASSERT_VALUES_EQUAL(finalRows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].Gen, UINT64_MAX);
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].MaxId, 30);
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].Added, true);
        UNIT_ASSERT(finalRows[0].DocIds == (TVector<ui64>{1, 10, 11, 20, 21, 30}));
    }

    Y_UNIT_TEST(NonFinalKeepsBaseLayoutWithNonMergeableDelta) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5});
        auto seg2 = MakeSegment({21, 30});
        auto segDelta = MakeSegment({10, 20});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            // non-mergeable update, so only gen==max keys are left for the merge
            .Ver({101, 1}).AddN(TString("hello"), 40_u64, 20_u64, true, segDelta)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 5_u64, true, seg1)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 30_u64, true, seg2)
            .Finish();

        auto result = TFulltextCompaction(false /* non-final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        // Base segments keep their layout, the non-mergeable delta is preserved as well
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 3);

        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 40);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{10, 20}));

        UNIT_ASSERT_VALUES_EQUAL(rows[1].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Gen, UINT64_MAX);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].MaxId, 5);
        UNIT_ASSERT_VALUES_EQUAL(rows[1].Added, true);
        UNIT_ASSERT(rows[1].DocIds == (TVector<ui64>{1, 5}));

        UNIT_ASSERT_VALUES_EQUAL(rows[2].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Gen, UINT64_MAX);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].MaxId, 30);
        UNIT_ASSERT_VALUES_EQUAL(rows[2].Added, true);
        UNIT_ASSERT(rows[2].DocIds == (TVector<ui64>{21, 30}));
    }

    Y_UNIT_TEST(NonFinalMergesBaseWithAddedDelta) {
        auto lay = MakeFulltextLayout();

        auto seg1 = MakeSegment({1, 5});
        auto seg2 = MakeSegment({11, 20});
        auto part = NTest::TPartCook(lay, { false, 4096 })
            .Ver({100, 1}).AddN(TString("hello"), 30_u64, 20_u64, true, seg2)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 10_u64, true, seg1)
            .Finish();

        auto result = TFulltextCompaction(false /* non-final */).Do(part, {100, 1});
        auto rows = ReadFulltextRows(result);

        // A mergeable added delta lowers the output gen, so the merge is still performed
        UNIT_ASSERT_VALUES_EQUAL(rows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Gen, 30);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].MaxId, 20);
        UNIT_ASSERT_VALUES_EQUAL(rows[0].Added, true);
        UNIT_ASSERT(rows[0].DocIds == (TVector<ui64>{1, 5, 11, 20}));
    }

    Y_UNIT_TEST(KeepEraseMarkersDuringImportKeepsBaseLayout) {
        auto lay = MakeFulltextLayout();

        // As if the index data is restored from a backup in batches with KeepEraseMarkers set on the
        // impl table, so every compaction is non-final. The base segment and the first batch of deltas
        // arrive while the table is still incomplete. With a final compaction here the base segment
        // would be re-split at FulltextMaxSegment and a second base segment (max_id = the delta's last
        // doc id) would appear, which later intersects the base segments that arrive afterwards.
        auto segBase = MakeSegment({10, 20, 30, 40});
        auto segRemoved = MakeSegment({20});
        auto segAdded = MakeSegment({1000, 2000, 3000});
        auto part1 = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(1))
            .Ver({100, 1}).AddN(TString("hello"), 20_u64, 3000_u64, true, segAdded)
            .Ver({100, 1}).AddN(TString("hello"), 30_u64, 40_u64, false, segRemoved)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 40_u64, true, segBase)
            .Finish();

        // MaxSegment = 3 mimics the production 10000-document split
        auto duringImport = TFulltextCompaction(false /* non-final, KeepEraseMarkers */, 3).Do(part1, {100, 1});
        auto duringImportRows = ReadFulltextRows(duringImport);

        // No base segments are produced: everything is folded into deltas
        UNIT_ASSERT_VALUES_EQUAL(duringImportRows.size(), 2);
        for (const auto& row : duringImportRows) {
            UNIT_ASSERT_VALUES_EQUAL(row.Token, "hello");
            UNIT_ASSERT_VALUES_EQUAL(row.RowOp, ERowOp::Upsert);
            UNIT_ASSERT_VALUES_EQUAL(row.Added, true);
            UNIT_ASSERT(row.Gen != UINT64_MAX);
            UNIT_ASSERT_VALUES_EQUAL(row.Gen, 30);
        }

        UNIT_ASSERT_VALUES_EQUAL(duringImportRows[0].MaxId, 40);
        UNIT_ASSERT(duringImportRows[0].DocIds == (TVector<ui64>{10, 30, 40}));

        UNIT_ASSERT_VALUES_EQUAL(duringImportRows[1].MaxId, 3000);
        UNIT_ASSERT(duringImportRows[1].DocIds == (TVector<ui64>{1000, 2000, 3000}));

        // The rest of the import arrives: one more base segment, which lands between 40 and 3000 by key
        auto segLate = MakeSegment({1200, 1300, 1500});
        auto segDelta = MakeSegment({40});
        auto part2 = NTest::TPartCook(lay, { false, 4096 }, {}, TEpoch::FromIndex(2))
            .Ver({100, 1}).AddN(TString("hello"), 10_u64, 40_u64, true, segDelta)
            .Ver({100, 1}).AddN(TString("hello"), Max<ui64>(), 1500_u64, true, segLate)
            .Finish();

        // After the import (KeepEraseMarkers is reset) a final compaction produces one consistent segment
        auto finalEggs = TFulltextCompaction(true /* final */).Do(lay.RowScheme(), { &duringImport, &part2 }, {100, 1});
        auto finalRows = ReadFulltextRows(finalEggs);

        UNIT_ASSERT_VALUES_EQUAL(finalRows.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].Token, "hello");
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].Gen, UINT64_MAX);
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].MaxId, 3000);
        UNIT_ASSERT_VALUES_EQUAL(finalRows[0].Added, true);
        UNIT_ASSERT(finalRows[0].DocIds == (TVector<ui64>{10, 30, 40, 1000, 1200, 1300, 1500, 2000, 3000}));

        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(finalRows, 20), 0);
        UNIT_ASSERT_VALUES_EQUAL(DocumentBalance(finalRows, 40), 1);
    }

}

} // namespace NTable
} // namespace NKikimr
