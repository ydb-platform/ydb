#include "fulltext.h"
#include "fulltext_query.h"
#include "fulltext_regex.h"
#include "superlemmer.h"
#include "table_index.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/resource/resource.h>
#include <library/cpp/testing/unittest/registar.h>
#include <re2/re2.h>
#include <util/charset/utf8.h>
#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/is_in.h>
#include <util/generic/xrange.h>

namespace NKikimr::NFulltext {

    namespace {

        TVector<TString> BuildLikeSearchTerms(TStringBuf query, const Ydb::Table::FulltextIndexSettings::Analyzers& settings,
            std::optional<char> escape)
        {
            return BuildStringMatchTerms(query, "LIKE", escape, settings);
        }

        TString EscapeLikePattern(TStringBuf text, char escape, bool startsWithAny = false, bool endsWithAny = false) {
            TString result;
            if (startsWithAny) {
                result.push_back('%');
            }
            for (const char c : text) {
                if (c == escape || c == '%' || c == '_') {
                    result.push_back(escape);
                }
                result.push_back(c);
            }
            if (endsWithAny) {
                result.push_back('%');
            }
            return result;
        }

        struct TDeltaItem {
            ui64 DocId;
            i64 Freq;
        };

        struct TGeneration {
            bool Added;
            TVector<TDeltaItem> Items;
            ui64 Gen = Max<ui64>();
        };

        TVector<ui8> Encode(const TVector<TDeltaItem>& items, bool withFreq = true) {
            TDeltaWriter writer;
            writer.Reset(withFreq, false);
            for (const auto& item : items) {
                writer.Add(item.DocId, item.Freq);
            }
            return TVector<ui8>(writer.GetBuf().begin(), writer.GetBuf().end());
        }

        TVector<TDeltaItem> MergeImpl(const TVector<TGeneration>& generations, bool withFreq, bool positiveOnly) {
            TVector<TVector<ui8>> encoded;
            encoded.reserve(generations.size());

            TMultiDeltaReader reader;
            reader.SetIdempotent(true);
            reader.Reset(withFreq, false);
            for (const auto& generation : generations) {
                encoded.push_back(Encode(generation.Items, withFreq));
                reader.Add(generation.Added, generation.Gen, encoded.back());
            }
            reader.Start();

            TVector<TDeltaItem> result;
            ui64 docId = 0;
            if (positiveOnly) {
                ui32 freq = 0;
                while (reader.ReadPositive(docId, freq)) {
                    result.push_back({docId, freq});
                }
            } else {
                i64 freq = 0;
                while (reader.Read(docId, freq)) {
                    result.push_back({docId, freq});
                }
            }
            return result;
        }

        // Signed merge: negatives are nets canceled by deletes, not postings.
        TVector<TDeltaItem> Merge(const TVector<TGeneration>& generations, bool withFreq = true) {
            return MergeImpl(generations, withFreq, false);
        }

        // The path used by compaction and KQP: only positive frequencies become postings.
        TVector<TDeltaItem> MergePositive(const TVector<TGeneration>& generations, bool withFreq = true) {
            return MergeImpl(generations, withFreq, true);
        }

        TVector<TDeltaItem> RoundTrip(const TVector<TDeltaItem>& items, bool withFreq, bool sign = false) {
            TDeltaWriter writer;
            writer.Reset(withFreq, sign);
            for (const auto& item : items) {
                writer.Add(item.DocId, item.Freq);
            }

            UNIT_ASSERT_VALUES_EQUAL(writer.GetCount(), items.size());
            UNIT_ASSERT_VALUES_EQUAL(writer.GetMaxId(), items.empty() ? 0 : items.back().DocId);

            TDeltaReader reader(writer.GetBuf(), withFreq, sign);
            TVector<TDeltaItem> result;
            ui64 docId = 0;
            ui32 freq = 0;
            while (reader.Read(docId, freq)) {
                result.push_back({docId, freq});
            }
            return result;
        }

        void AssertDeltaItemsEqual(const TVector<TDeltaItem>& actual, const TVector<TDeltaItem>& expected) {
            UNIT_ASSERT_VALUES_EQUAL(actual.size(), expected.size());
            for (size_t i = 0; i < expected.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL_C(actual[i].DocId, expected[i].DocId, "item " << i);
                UNIT_ASSERT_VALUES_EQUAL_C(actual[i].Freq, expected[i].Freq, "item " << i);
            }
        }

        struct TSuperLemmerCallState {
            TString Languages;
            ui32 Calls = 0;
        } SuperLemmerCallState;

        bool IsTestSuperLemmerLanguageSupported(const TString& language) {
            return language == "english" || language == "russian";
        }

        void ApplyTestSuperLemmer(const TString& languages, TString&) {
            SuperLemmerCallState.Languages = languages;
            ++SuperLemmerCallState.Calls;
        }

    } // anonymous namespace

    Y_UNIT_TEST_SUITE(NFulltext) {

        // The compact rowid-mode doc-id layout: __ydb_row_id carries a dense seq in its low bits and a
        // bit-reversed spread bucket in its high bits. RowIdFromSeq must be a bijection (SeqFromRowId is its
        // left inverse) and consecutive seq values must spread across distinct high-bit buckets.
        Y_UNIT_TEST(RowIdSeqRoundTrip) {
            using namespace NKikimr::NTableIndex::NFulltext;

            // Round-trip across a range, around the bucket-cycle boundary, and for large/high-bit seq values.
            for (ui64 seq : xrange<ui64>(0, 5000)) {
                UNIT_ASSERT_VALUES_EQUAL(SeqFromRowId(RowIdFromSeq(seq)), seq);
            }
            for (ui64 seq : {ui64(0), ui64(1), ui64((1ull << RowIdSpreadBits) - 1), ui64(1ull << RowIdSpreadBits),
                             ui64(123456789), RowIdSeqMask - 1, RowIdSeqMask}) {
                ui64 rowId = RowIdFromSeq(seq);
                UNIT_ASSERT_VALUES_EQUAL_C(SeqFromRowId(rowId), seq, "seq=" << seq << " rowId=" << rowId);
                // seq lives strictly in the low (64 - RowIdSpreadBits) bits.
                UNIT_ASSERT_VALUES_EQUAL(seq & ~RowIdSeqMask, 0u);
            }

            // Injectivity + spread: a run of consecutive seq must map to distinct row ids, and the high-bit
            // bucket must take many different values (not a monotonic tail) over a full bucket cycle.
            THashSet<ui64> rowIds;
            THashSet<ui64> buckets;
            const ui64 cycle = 1ull << RowIdSpreadBits;
            for (ui64 seq : xrange<ui64>(0, cycle)) {
                ui64 rowId = RowIdFromSeq(seq);
                UNIT_ASSERT(rowIds.insert(rowId).second);
                buckets.insert(rowId >> (64 - RowIdSpreadBits));
            }
            // bit-reversal of the low RowIdSpreadBits is itself a bijection over [0, cycle), so every bucket appears.
            UNIT_ASSERT_VALUES_EQUAL(buckets.size(), cycle);
        }

        Y_UNIT_TEST(MultiDeltaReader1) {
            TDeltaWriter wr;
            wr.Reset(false, false);
            for (ui64 i = 1; i <= 100; i++) {
                wr.Add(i, 1);
            }
            TDeltaWriter wr2;
            for (ui64 i = 5; i <= 25; i += 2) {
                wr2.Add(i, 1);
            }
            TMultiDeltaReader rdr;
            rdr.Reset(false, false);
            rdr.Add(true, 0, wr.GetBuf());
            rdr.Add(false, 0, wr2.GetBuf());
            rdr.Start();
            ui64 docId;
            i64 freq;
            for (ui64 i = 1; i <= 100; i++) {
                if (i >= 5 && i <= 25 && !((i - 5) % 2)) {
                    continue;
                }
                UNIT_ASSERT(rdr.Read(docId, freq));
                UNIT_ASSERT_VALUES_EQUAL(docId, i);
                UNIT_ASSERT_VALUES_EQUAL(freq, 1);
            }
            UNIT_ASSERT(!rdr.Read(docId, freq));
        }

        Y_UNIT_TEST(DeltaCodecEmptyAndSingle) {
            AssertDeltaItemsEqual(RoundTrip({}, false), {});
            AssertDeltaItemsEqual(RoundTrip({{0, 1}}, false), {{0, 1}});
            AssertDeltaItemsEqual(RoundTrip({{Max<ui64>(), 1}}, false), {{Max<ui64>(), 1}});

            // Frequency one is implicit in relevance segments, while larger values are stored explicitly.
            AssertDeltaItemsEqual(RoundTrip({{0, 1}}, true), {{0, 1}});
            AssertDeltaItemsEqual(RoundTrip({{Max<ui64>(), Max<ui32>()}}, true),
                                  {{Max<ui64>(), Max<ui32>()}});
        }

        Y_UNIT_TEST(DeltaCodecVarintBoundaries) {
            // Exercise one-byte/multi-byte transitions for regular delta varints (7 payload bits).
            const TVector<TDeltaItem> plain = {
                {0, 1},
                {127, 1},
                {255, 1},   // delta 128
                {16638, 1}, // delta 16383
                {33022, 1}, // delta 16384
                {Max<ui64>(), 1},
            };
            AssertDeltaItemsEqual(RoundTrip(plain, false), plain);

            // Relevance doc-id varints reserve a flag bit, so their first transition is 63 -> 64.
            // Frequencies independently cross the regular 127 -> 128 transition.
            const TVector<TDeltaItem> relevance = {
                {0, 1},
                {63, 2},
                {127, 127},           // delta 64
                {8254, 128},          // delta 8127
                {16446, Max<ui32>()}, // delta 8192
                {Max<ui64>(), 1},
            };
            AssertDeltaItemsEqual(RoundTrip(relevance, true), relevance);
        }

        Y_UNIT_TEST(DeltaCodecSignedExtremes) {
            const TVector<TDeltaItem> items = {
                {static_cast<ui64>(Min<i64>()), 1},
                {static_cast<ui64>(-1), 2},
                {0, 127},
                {static_cast<ui64>(Max<i64>()), Max<ui32>()},
            };
            AssertDeltaItemsEqual(RoundTrip(items, true, true), items);
        }

        Y_UNIT_TEST(DeltaCodecManyAndRandomizedRoundTrip) {
            TVector<TDeltaItem> many;
            many.reserve(10000);
            for (ui64 i = 0; i < 10000; ++i) {
                many.push_back({i * i + i, 1 + static_cast<ui32>(i % 257)});
            }
            AssertDeltaItemsEqual(RoundTrip(many, true), many);

            // Fixed-seed xorshift64 property test. Generate strictly increasing ids with deltas spanning
            // every varint width normally encountered by compact posting segments.
            ui64 random = 0x9e3779b97f4a7c15ULL;
            auto nextRandom = [&]() {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                return random;
            };

            for (ui32 iteration = 0; iteration < 100; ++iteration) {
                TVector<TDeltaItem> items;
                ui64 docId = nextRandom() & 0xFFFF;
                const size_t count = 1 + nextRandom() % 500;
                items.reserve(count);
                for (size_t i = 0; i < count; ++i) {
                    const ui32 shift = nextRandom() % 28;
                    const ui64 delta = 1 + (nextRandom() & ((1ULL << shift) - 1));
                    if (Max<ui64>() - docId < delta) {
                        break;
                    }
                    docId += delta;
                    const ui32 freq = 1 + static_cast<ui32>(nextRandom() % 100000);
                    items.push_back({docId, freq});
                }
                AssertDeltaItemsEqual(RoundTrip(items, true), items);
                AssertDeltaItemsEqual(RoundTrip(items, false), [&] {
                    TVector<TDeltaItem> result = items;
                    for (auto& item : result) {
                        item.Freq = 1;
                    }
                    return result;
                }());
            }
        }

        Y_UNIT_TEST(MultiDeltaReaderGenerationMerge) {
            auto encode = [](std::initializer_list<TDeltaItem> items) {
                TDeltaWriter writer;
                writer.Reset(true, false);
                for (const auto& item : items) {
                    writer.Add(item.DocId, item.Freq);
                }
                return TVector<ui8>(writer.GetBuf().begin(), writer.GetBuf().end());
            };

            const auto base = encode({{1, 2}, {2, 1}, {4, 5}, {8, 1}});
            const auto deleted = encode({{1, 1}, {2, 1}, {4, 7}, {6, 1}});
            const auto added = encode({{1, 3}, {3, 1}, {4, 2}, {6, 2}});

            TMultiDeltaReader reader;
            reader.SetIdempotent(true);
            reader.Reset(true, false);
            reader.Add(true, Max<ui64>(), base);
            reader.Add(false, Max<ui64>(), deleted);
            reader.Add(true, Max<ui64>(), added);
            reader.Start();

            TVector<TDeltaItem> actual;
            ui64 docId = 0;
            i64 freq = 0;
            while (reader.Read(docId, freq)) {
                actual.push_back({docId, freq});
            }

            // Frequencies from add generations are summed, deletes are subtracted, and non-positive
            // totals disappear. A delete of an absent id is canceled if a later generation adds it.
            const TVector<TDeltaItem> expected = {{1, 4}, {3, 1}, {6, 1}, {8, 1}};
            AssertDeltaItemsEqual(actual, expected);
        }

        Y_UNIT_TEST(MultiDeltaReaderIdempotent) {
            auto encode = [](std::initializer_list<TDeltaItem> items) {
                TDeltaWriter writer;
                writer.Reset(true, false);
                for (const auto& item : items) {
                    writer.Add(item.DocId, item.Freq);
                }
                return TVector<ui8>(writer.GetBuf().begin(), writer.GetBuf().end());
            };

            // Like in replication:
            // Base includes already compacted added1, then receives the same segment from CDC
            const auto base = encode({{1, 2}, {2, 1}, {3, 1}, {4, 5}});
            const auto added1 = encode({{1, 2}, {3, 1}, {4, 5}});

            TMultiDeltaReader reader;
            reader.Reset(true, false);
            reader.Add(true, NTableIndex::NFulltext::NewBuildGen, base);
            reader.Add(true, NTableIndex::NFulltext::NewBuildGen-1, added1);
            reader.Start();

            TVector<TDeltaItem> actual;
            ui64 docId = 0;
            i64 freq = 0;
            while (reader.Read(docId, freq)) {
                actual.push_back({docId, freq});
            }

            const TVector<TDeltaItem> expected = {{1, 2}, {2, 1}, {3, 1}, {4, 5}};
            AssertDeltaItemsEqual(actual, expected);
        }

        Y_UNIT_TEST(MultiDeltaReaderLegacyEraseOrder) {
            auto encode = [](std::initializer_list<TDeltaItem> items) {
                TDeltaWriter writer;
                writer.Reset(true, false);
                for (const auto& item : items) {
                    writer.Add(item.DocId, item.Freq);
                }
                return TVector<ui8>(writer.GetBuf().begin(), writer.GetBuf().end());
            };

            // Before the write order fix the remove could be newer than the paired add. Legacy indexes
            // are still merged by sum, so such a pair (and the build row) telescopes to +1.
            TMultiDeltaReader reader;
            reader.SetIdempotent(true);
            reader.Reset(true, false);
            reader.Add(true, Max<ui64>(), encode({{1, 1}}));
            reader.Add(false, Max<ui64>() - 2, encode({{1, 1}}));
            reader.Add(true, Max<ui64>() - 1, encode({{1, 1}}));
            reader.Start();

            TVector<TDeltaItem> actual;
            ui64 docId = 0;
            i64 freq = 0;
            while (reader.Read(docId, freq)) {
                actual.push_back({docId, freq});
            }
            AssertDeltaItemsEqual(actual, {{1, 1}});
        }

        Y_UNIT_TEST(MultiDeltaReaderManyGenerationsDifferentialAndIdempotent) {
            // Treat a simple posting map as the legacy/reference representation and compare it with compact
            // add/delete segments over many generations. The fixed seed makes failures exactly reproducible.
            TVector<TGeneration> generations;
            TMap<ui64, i64> reference;
            ui64 random = 0xd1b54a32d192ed03ULL;
            auto nextRandom = [&]() {
                random ^= random << 13;
                random ^= random >> 7;
                random ^= random << 17;
                return random;
            };

            for (ui32 gen = 0; gen < 250; ++gen) {
                TGeneration generation{.Added = (nextRandom() % 3) != 0};
                // Legacy indexes allocate generations from Max downwards and are merged by sum.
                generation.Gen = Max<ui64>() - gen;
                TMap<ui64, ui32> uniqueItems;
                for (ui32 i = 0, count = 1 + nextRandom() % 40; i < count; ++i) {
                    // Mix a dense head with a sparse tail. Repeated ids occur across generations, while
                    // every individual segment remains strictly sorted as required by TDeltaWriter.
                    const ui64 docId = (nextRandom() & 1)
                        ? nextRandom() % 128
                        : (nextRandom() % 128) * (1ULL << (nextRandom() % 40));
                    uniqueItems[docId] = 1 + nextRandom() % 31;
                }
                for (const auto& [docId, freq] : uniqueItems) {
                    generation.Items.push_back({docId, freq});
                    reference[docId] += generation.Added ? static_cast<i64>(freq) : -static_cast<i64>(freq);
                }
                generations.push_back(std::move(generation));
            }

            TVector<TDeltaItem> expected;
            for (const auto& [docId, freq] : reference) {
                if (freq != 0) {
                    expected.push_back({docId, freq});
                }
            }
            const auto compacted = Merge(generations);
            AssertDeltaItemsEqual(compacted, expected);

            // Compaction writes only positive frequencies, so the canonical segment drops the
            // negative nets that the signed merge reports.
            TVector<TDeltaItem> canonical;
            for (const auto& item : compacted) {
                if (item.Freq > 0) {
                    canonical.push_back(item);
                }
            }
            AssertDeltaItemsEqual(MergePositive(generations), canonical);

            // Compacting the canonical single add segment again is byte-for-byte and logically idempotent.
            const auto compactedAgain = Merge({TGeneration{.Added = true, .Items = canonical}});
            AssertDeltaItemsEqual(compactedAgain, canonical);
            UNIT_ASSERT(Encode(compactedAgain) == Encode(canonical));
        }

        Y_UNIT_TEST(MultiDeltaReaderAddDeleteAddFrequencyExtremes) {
            const ui32 maxFreq = Max<i32>();
            const TVector<TGeneration> generations = {
                {true, {{0, maxFreq}, {1, 7}, {64, 100}, {Max<ui64>(), 3}}},
                {false, {{0, maxFreq}, {1, 7}, {64, 40}, {Max<ui64>(), 3}}},
                {true, {{0, maxFreq}, {1, 9}, {64, 2}, {Max<ui64>(), 1}}},
                {false, {{1, 4}, {64, 62}}},
                {true, {{1, 1}, {64, 5}}},
            };
            const TVector<TDeltaItem> expected = {
                {0, maxFreq},
                {1, 6},
                {64, 5},
                {Max<ui64>(), 1},
            };
            AssertDeltaItemsEqual(Merge(generations), expected);
        }

        Y_UNIT_TEST(DeltaReaderMaxIdBoundaryDoesNotConsume) {
            const auto encoded = Encode({{5, 1}, {10, 2}, {Max<ui64>(), 3}});
            TDeltaReader reader(encoded, true, false);
            reader.SetMaxId(7);

            ui64 docId = 0;
            ui32 freq = 0;
            UNIT_ASSERT(reader.Read(docId, freq));
            UNIT_ASSERT_VALUES_EQUAL(docId, 5);
            UNIT_ASSERT_VALUES_EQUAL(freq, 1);
            UNIT_ASSERT(!reader.Read(docId, freq));

            // Read() restores its cursor when MaxId rejects an otherwise valid item.
            reader.SetMaxId(10);
            UNIT_ASSERT(reader.Read(docId, freq));
            UNIT_ASSERT_VALUES_EQUAL(docId, 10);
            UNIT_ASSERT_VALUES_EQUAL(freq, 2);
            UNIT_ASSERT(!reader.Read(docId, freq));
            reader.SetMaxId(Max<ui64>());
            UNIT_ASSERT(reader.Read(docId, freq));
            UNIT_ASSERT_VALUES_EQUAL(docId, Max<ui64>());
            UNIT_ASSERT_VALUES_EQUAL(freq, 3);
            UNIT_ASSERT(!reader.Read(docId, freq));
        }

        Y_UNIT_TEST(DeltaReaderRejectsMalformedSegments) {
            ui64 docId = 0;
            ui32 freq = 0;

            const TVector<ui8> truncated = {0x80};
            TDeltaReader truncatedReader(truncated, false, false);
            UNIT_ASSERT_EXCEPTION_CONTAINS(truncatedReader.Read(docId, freq), yexception, "truncated varint");

            const TVector<ui8> overlong(10, 0x80);
            TDeltaReader overlongReader(overlong, false, false);
            UNIT_ASSERT_EXCEPTION(overlongReader.Read(docId, freq), yexception);

            const TVector<ui8> nonCanonical = {0x80, 0x00};
            TDeltaReader nonCanonicalReader(nonCanonical, false, false);
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                nonCanonicalReader.Read(docId, freq), yexception, "non-canonical varint");

            TVector<ui8> overflowingFlagged = {0x80};
            overflowingFlagged.insert(overflowingFlagged.end(), 8, 0x80);
            overflowingFlagged.push_back(0x04); // tail=2^58 cannot be shifted left by the reserved six bits
            TDeltaReader flaggedReader(overflowingFlagged, true, false);
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                flaggedReader.Read(docId, freq), yexception, "overflowing flagged varint");

            const TVector<ui8> overflowingFrequency = {0x41, 0x80, 0x80, 0x80, 0x80, 0x10};
            TDeltaReader frequencyReader(overflowingFrequency, true, false);
            UNIT_ASSERT_EXCEPTION_CONTAINS(frequencyReader.Read(docId, freq), yexception, "overflowing frequency");

            TVector<ui8> overflowingDocId = Encode({{Max<ui64>(), 1}}, false);
            overflowingDocId.push_back(1);
            TDeltaReader docIdReader(overflowingDocId, false, false);
            UNIT_ASSERT(docIdReader.Read(docId, freq));
            UNIT_ASSERT_VALUES_EQUAL(docId, Max<ui64>());
            UNIT_ASSERT_EXCEPTION_CONTAINS(docIdReader.Read(docId, freq), yexception, "overflowing document id");

            const TVector<ui8> explicitZeroFrequency = {0x41, 0x00};
            TDeltaReader zeroFrequencyReader(explicitZeroFrequency, true, false);
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                zeroFrequencyReader.Read(docId, freq), yexception, "non-canonical frequency");
        }

        Y_UNIT_TEST(MultiDeltaReaderRejectsFrequencyOverflow) {
            const ui32 maxFreq = Max<ui32>();
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                MergePositive({
                    {true, {{1, maxFreq}}},
                    {true, {{1, 1}}},
                }),
                yexception,
                "exceeds ui32");
            // The signed merge keeps the i64 sum; the ui32 boundary is enforced on conversion
            // to a posting frequency.
            AssertDeltaItemsEqual(Merge({{true, {{1, maxFreq}}}, {true, {{1, 1}}}}),
                {{1, static_cast<i64>(maxFreq) + 1}});
        }

        Y_UNIT_TEST(MultiDeltaReader2) {
            TDeltaReader r1(TConstArrayRef<ui8>((const ui8*)"2\x0A", 2), false, false);
            r1.SetMaxId(203);
            TMultiDeltaReader rdr;
            rdr.Reset(false, false);
            rdr.Add(true, 0, &r1);
            rdr.Add(false, 0, TConstArrayRef<ui8>((const ui8*)"dd", 2));
            rdr.Add(true, 0, TConstArrayRef<ui8>((const ui8*)"\x0A\x0A\x0A", 3));
            rdr.Add(true, 0, TConstArrayRef<ui8>((const ui8*)"dd\x01\x02", 4));
            rdr.Start();
            ui64 docId;
            i64 freq;
            auto check = [&](ui64 expectedDoc) {
                UNIT_ASSERT(rdr.Read(docId, freq));
                Cerr << "Read: " << docId << " == " << expectedDoc << "\n";
                UNIT_ASSERT_VALUES_EQUAL(docId, expectedDoc);
                UNIT_ASSERT_VALUES_EQUAL(freq, 1);
            };
            check(10);
            check(20);
            check(30);
            check(50);
            check(60);
            check(201);
            check(203);
            UNIT_ASSERT(!rdr.Read(docId, freq));
        }

        Y_UNIT_TEST(SignedDelta) {
            TDeltaWriter wr;
            wr.Reset(false, true);
            wr.Add(-1, 1);
            UNIT_ASSERT_VALUES_EQUAL(wr.GetBuf().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(wr.GetBuf()[0], 1);
            wr.Reset(true, true);
            for (i64 i = -50; i <= 50; i++) {
                wr.Add(i, 1 + ((i + 50) % 3));
            }
            TDeltaWriter wr2;
            wr2.Reset(true, true);
            for (i64 i = -25; i <= 25; i += 2) {
                wr2.Add(i, 1 + ((i + 50) % 3));
            }
            TMultiDeltaReader rdr;
            rdr.Reset(true, true);
            rdr.Add(true, 0, wr.GetBuf());
            rdr.Add(false, 0, wr2.GetBuf());
            rdr.Start();
            ui64 docId;
            i64 freq;
            for (i64 i = -50; i <= 50; i++) {
                if (i >= -25 && i <= 25 && !((i + 25) % 2)) {
                    continue;
                }
                UNIT_ASSERT(rdr.Read(docId, freq));
                Cerr << "Read: " << (i64)docId << " " << freq << "\n";
                UNIT_ASSERT_VALUES_EQUAL((i64)docId, i);
                UNIT_ASSERT_VALUES_EQUAL(freq, 1 + ((i + 50) % 3));
            }
            UNIT_ASSERT(!rdr.Read(docId, freq));
        }

        Y_UNIT_TEST(ValidateColumnsMatches) {
            TString error;

            Ydb::Table::FulltextIndexSettings settings;
            settings.add_columns()->set_column("column1");
            settings.add_columns()->set_column("column2");

            UNIT_ASSERT(!ValidateColumnsMatches(TVector<TString>{"column2"}, settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "indexed columns [ column1 column2 ] should be the suffix of index columns [ column2 ]");

            UNIT_ASSERT(!ValidateColumnsMatches(TVector<TString>{"column2", "column1"}, settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "indexed columns [ column1 column2 ] should be the suffix of index columns [ column2 column1 ]");

            UNIT_ASSERT(ValidateColumnsMatches(TVector<TString>{"column1", "column2"}, settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            // prefix columns are allowed before the indexed (text) suffix
            Ydb::Table::FulltextIndexSettings single;
            single.add_columns()->set_column("text");
            UNIT_ASSERT(ValidateColumnsMatches(TVector<TString>{"user_id", "text"}, single, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "");
            UNIT_ASSERT(ValidateColumnsMatches(TVector<TString>{"a", "b", "text"}, single, error));
            UNIT_ASSERT(!ValidateColumnsMatches(TVector<TString>{"user_id", "other"}, single, error));
        }

        Y_UNIT_TEST(ValidateSettings) {
            Ydb::Table::FulltextIndexSettings settings;
            TString error;

            UNIT_ASSERT(!ValidateSettings(settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "columns should be set");

            auto columnSettings = settings.add_columns();
            UNIT_ASSERT(!ValidateSettings(settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "column name should be set");

            columnSettings->set_column("text");
            UNIT_ASSERT(!ValidateSettings(settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "column analyzers should be set");

            auto columnAnalyzers = columnSettings->mutable_analyzers();
            UNIT_ASSERT(!ValidateSettings(settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "tokenizer should be set");

            columnAnalyzers->set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_use_filter_length(false);
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_use_filter_length(true);
            UNIT_ASSERT(!ValidateSettings(settings, error));
            UNIT_ASSERT_VALUES_EQUAL(error, "either filter_length_min or filter_length_max should be set with use_filter_length");

            columnAnalyzers->set_filter_length_min(5);
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_filter_length_max(6);
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_filter_length_max(3);
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "Invalid filter_length_min: should be less than or equal to filter_length_max");

            columnAnalyzers->set_filter_length_min(-5);
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "Invalid filter_length_min: -5 should be between 1 and 1000");

            columnAnalyzers->set_filter_length_min(3);
            columnAnalyzers->set_filter_length_max(3000);
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "Invalid filter_length_max: 3000 should be between 1 and 1000");

            columnAnalyzers->set_use_filter_snowball(true);
            columnAnalyzers->clear_language();
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "language required when use_filter_snowball is set");

            columnAnalyzers->set_language("klingon");
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "language is not supported by snowball");

            columnAnalyzers->set_filter_length_max(6);
            columnAnalyzers->set_language("english, russian,english");
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_language("english,klingon");
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "language is not supported by snowball");

            columnAnalyzers->set_language("english,,russian");
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_language("english,german");
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "language is not supported by snowball");

            columnAnalyzers->set_language("armenian,english,greek,russian,tamil,yiddish");
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");

            columnAnalyzers->set_language("english");
            for (bool edge : {false, true}) {
                columnAnalyzers->set_use_filter_ngram(!edge);
                columnAnalyzers->set_use_filter_edge_ngram(edge);
                UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "cannot set use_filter_snowball with use_filter_ngram or use_filter_edge_ngram at the same time");
            }

            columnSettings = settings.add_columns();
            columnSettings->set_column("text2");
            UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "columns should have a single value");
        }

        Y_UNIT_TEST(ValidateSuperLemmerSettings) {
            const auto makeSettings = [] {
                Ydb::Table::FulltextIndexSettings settings;
                auto* column = settings.add_columns();
                column->set_column("text");
                auto* analyzers = column->mutable_analyzers();
                analyzers->set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
                analyzers->set_use_filter_superlemmer(true);
                return settings;
            };

            TString error;

            {
                auto settings = makeSettings();
                UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "language required when use_filter_superlemmer is set");
            }

            {
                auto settings = makeSettings();
                settings.mutable_columns()->at(0).mutable_analyzers()->set_language("klingon");
                UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "language is not supported by superlemmer");
            }

            {
                auto settings = makeSettings();
                auto* analyzers = settings.mutable_columns()->at(0).mutable_analyzers();
                analyzers->set_language("russian");
                analyzers->set_use_filter_snowball(true);
                UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "cannot set use_filter_snowball and use_filter_superlemmer at the same time");
            }

            for (bool edge : {false, true}) {
                auto settings = makeSettings();
                auto* analyzers = settings.mutable_columns()->at(0).mutable_analyzers();
                analyzers->set_language("russian");
                if (edge) {
                    analyzers->set_use_filter_edge_ngram(true);
                } else {
                    analyzers->set_use_filter_ngram(true);
                }
                UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "cannot set use_filter_superlemmer with use_filter_ngram or use_filter_edge_ngram at the same time");
            }

            {
                auto settings = makeSettings();
                settings.mutable_columns()->at(0).mutable_analyzers()->set_language("russian, english");
                UNIT_ASSERT_C(ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "");
            }

            {
                auto settings = makeSettings();
                settings.mutable_columns()->at(0).mutable_analyzers()->set_language("russian,klingon");
                UNIT_ASSERT_C(!ValidateSettings(settings, error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "language is not supported by superlemmer");
            }
        }

        Y_UNIT_TEST(FillSetting) {
            TString error;
            Ydb::Table::FulltextIndexSettings settings;
            settings.add_columns()->set_column("text");
            UNIT_ASSERT_VALUES_EQUAL(settings.columns().size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(settings.columns().at(0).column(), "text");

            UNIT_ASSERT_C(FillSetting(settings, "tokenizer", "standard", error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
            UNIT_ASSERT_EQUAL(settings.columns().at(0).analyzers().tokenizer(), Ydb::Table::FulltextIndexSettings::STANDARD);

            UNIT_ASSERT_C(FillSetting(settings, "use_filter_lowercase", "true", error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
            UNIT_ASSERT_VALUES_EQUAL(settings.columns().at(0).analyzers().use_filter_lowercase(), true);

            UNIT_ASSERT_C(FillSetting(settings, "use_filter_length", "true", error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
            UNIT_ASSERT_VALUES_EQUAL(settings.columns().at(0).analyzers().use_filter_length(), true);

            UNIT_ASSERT_C(FillSetting(settings, "filter_length_min", "4", error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
            UNIT_ASSERT_VALUES_EQUAL(settings.columns().at(0).analyzers().filter_length_min(), 4);

            UNIT_ASSERT_C(FillSetting(settings, "filter_length_max", "5", error), error);
            UNIT_ASSERT_VALUES_EQUAL(error, "");
            UNIT_ASSERT_VALUES_EQUAL(settings.columns().at(0).analyzers().filter_length_max(), 5);
        }

        Y_UNIT_TEST(FillAnalyzer) {
            TString error;
            Ydb::Table::FulltextIndexSettings settings;
            settings.add_columns()->set_column("text");

            UNIT_ASSERT_C(FillSetting(settings, "analyzer", "standard", error), error);
            auto* analyzers = settings.mutable_columns(0)->mutable_analyzers();
            UNIT_ASSERT_EQUAL(analyzers->tokenizer(), Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT(analyzers->use_filter_lowercase());
            UNIT_ASSERT(analyzers->use_filter_stopwords());
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);

            analyzers->Clear();
            UNIT_ASSERT_C(FillSetting(settings, "analyzer", "snowball", error), error);
            UNIT_ASSERT_C(FillSetting(settings, "language", "russian", error), error);
            UNIT_ASSERT_EQUAL(analyzers->tokenizer(), Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT(analyzers->use_filter_lowercase());
            UNIT_ASSERT(analyzers->use_filter_stopwords());
            UNIT_ASSERT(analyzers->use_filter_snowball());
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);

            analyzers->Clear();
            UNIT_ASSERT_C(FillSetting(settings, "analyzer", "keyword", error), error);
            UNIT_ASSERT_EQUAL(analyzers->tokenizer(), Ydb::Table::FulltextIndexSettings::KEYWORD);
            UNIT_ASSERT_C(ValidateSettings(settings, error), error);

            UNIT_ASSERT(!FillSetting(settings, "analyzer", "unknown", error));
            UNIT_ASSERT_VALUES_EQUAL(error, "Invalid analyzer: unknown");
        }

        Y_UNIT_TEST(FillSettingInvalid) {
            {
                Ydb::Table::FulltextIndexSettings settings;
                settings.add_columns()->set_column("text");

                TString error;
                UNIT_ASSERT_C(!FillSetting(settings, "asdf", "qwer", error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "Unknown index setting: asdf");
            }

            {
                Ydb::Table::FulltextIndexSettings settings;
                settings.add_columns()->set_column("text");

                TString error;
                UNIT_ASSERT_C(!FillSetting(settings, "layout", "flat", error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "Unknown index setting: layout");
            }

            {
                Ydb::Table::FulltextIndexSettings settings;
                settings.add_columns()->set_column("text");

                TString error;
                UNIT_ASSERT_C(!FillSetting(settings, "use_filter_lowercase", "asdf", error), error);
                UNIT_ASSERT_VALUES_EQUAL(error, "Invalid use_filter_lowercase: asdf");
            }
        }

        Y_UNIT_TEST(Analyze) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            TString text = "apple WaLLet  spaced-dog_cat 0123,456@";

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"apple", "WaLLet", "spaced-dog_cat", "0123,456@"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"apple", "WaLLet", "spaced", "dog_cat", "0123,456"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::ALPHANUMERIC);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"apple", "WaLLet", "spaced", "dog", "cat", "0123", "456"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{text}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_lowercase(true);

            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"apple", "wallet", "spaced-dog_cat", "0123,456@"}));
        }

        Y_UNIT_TEST(AnalyzeRu) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            TString text = "Привет, это test123 и слово Ёлка   ёль!";

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"Привет,", "это", "test123", "и", "слово", "Ёлка", "ёль!"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"Привет", "это", "test123", "и", "слово", "Ёлка", "ёль"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{text}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            analyzers.set_use_filter_lowercase(true);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"привет", "это", "test123", "и", "слово", "ёлка", "ёль"}));
        }

        Y_UNIT_TEST(AnalyzeFilterStopwords) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            analyzers.set_use_filter_lowercase(true);
            analyzers.set_use_filter_stopwords(true);

            UNIT_ASSERT_VALUES_EQUAL(
                Analyze("The quick brown fox is in the garden", analyzers),
                (TVector<TString>{"quick", "brown", "fox", "garden"}));

            analyzers.set_language("russian");
            UNIT_ASSERT_VALUES_EQUAL(
                Analyze("Это быстрый лис и он в саду", analyzers),
                (TVector<TString>{"быстрый", "лис", "саду"}));

            analyzers.set_language("english,russian");
            UNIT_ASSERT_VALUES_EQUAL(
                Analyze("The quick fox и быстрый лис", analyzers),
                (TVector<TString>{"quick", "fox", "быстрый", "лис"}));
        }

        Y_UNIT_TEST(AnalyzeInvalid) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;

            TVector<TString> texts = {
                "\xC2\x41",         // Invalid continuation byte
                "\xC0\x81",         // Overlong encoding
                "\x80",             // Lone continuation byte
                "\xF4\x90\x80\x80", // Outside Unicode range
                "\xE3\x81",         // Truncated (incomplete)
            };

            for (auto i : xrange(texts.size())) {
                TString testCase = TStringBuilder() << "case #" << i;
                auto& text = texts[i];

                analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
                UNIT_ASSERT_VALUES_EQUAL_C(Analyze(text, analyzers), (TVector<TString>{}), testCase);

                analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
                UNIT_ASSERT_VALUES_EQUAL_C(Analyze(text, analyzers), (TVector<TString>{}), testCase);

                analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
                UNIT_ASSERT_VALUES_EQUAL_C(Analyze(text, analyzers), (TVector<TString>{}), testCase);

                analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
                analyzers.set_use_filter_lowercase(true);
                UNIT_ASSERT_VALUES_EQUAL_C(Analyze(text, analyzers), (TVector<TString>{}), testCase);
            }
        }

        Y_UNIT_TEST(AnalyzeFilterLength) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            TString text = "cat eats mice every day";

            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"cat", "eats", "mice", "every", "day"}));

            analyzers.set_use_filter_length(true);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"cat", "eats", "mice", "every", "day"}));

            analyzers.set_filter_length_min(4);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"eats", "mice", "every"}));

            analyzers.set_filter_length_max(4);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"eats", "mice"}));

            analyzers.clear_filter_length_min();
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"cat", "eats", "mice", "day"}));
        }

        Y_UNIT_TEST(AnalyzeFilterLengthRu) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            TString text = "кот ест мышей каждый день";

            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"кот", "ест", "мышей", "каждый", "день"}));

            analyzers.set_use_filter_length(true);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"кот", "ест", "мышей", "каждый", "день"}));

            analyzers.set_filter_length_min(4);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"мышей", "каждый", "день"}));

            analyzers.set_filter_length_max(4);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"день"}));

            analyzers.clear_filter_length_min();
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"кот", "ест", "день"}));
        }

        Y_UNIT_TEST(AnalyzeFilterNgram) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            TString text = "это текст";

            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"это", "текст"}));

            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(2);
            analyzers.set_filter_ngram_max_length(3);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"эт", "это", "то", "те", "тек", "ек", "екс", "кс", "кст", "ст"}));

            analyzers.set_filter_ngram_min_length(4);
            analyzers.set_filter_ngram_max_length(10);
            UNIT_ASSERT_VALUES_EQUAL(Analyze("слово", analyzers), (TVector<TString>{"слов", "слово", "лово"}));

            analyzers.set_filter_ngram_min_length(10);
            analyzers.set_filter_ngram_max_length(10);
            UNIT_ASSERT_VALUES_EQUAL(Analyze("слово", analyzers), (TVector<TString>{}));

            analyzers.set_use_filter_ngram(false);
            analyzers.set_use_filter_edge_ngram(true);
            analyzers.set_filter_ngram_min_length(2);
            analyzers.set_filter_ngram_max_length(3);
            UNIT_ASSERT_VALUES_EQUAL(Analyze(text, analyzers), (TVector<TString>{"эт", "это", "те", "тек"}));
        }

        Y_UNIT_TEST(AnalyzeFilterSnowball) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            const TString russianText = "машины ездят по дорогам исправно";

            UNIT_ASSERT_VALUES_EQUAL(Analyze(russianText, analyzers), (TVector<TString>{"машины", "ездят", "по", "дорогам", "исправно"}));

            analyzers.set_use_filter_snowball(true);
            analyzers.set_language("russian");
            UNIT_ASSERT_VALUES_EQUAL(Analyze(russianText, analyzers), (TVector<TString>{"машин", "езд", "по", "дорог", "исправн"}));

            const TString englishText = "cars are driving properly on the roads";
            analyzers.set_language("english");
            UNIT_ASSERT_VALUES_EQUAL(Analyze(englishText, analyzers), (TVector<TString>{"car", "are", "drive", "proper", "on", "the", "road"}));

            analyzers.set_language("russian,english");
            UNIT_ASSERT_VALUES_EQUAL(
                Analyze("cars driving машины дорогам ελληνικά 123", analyzers),
                (TVector<TString>{"car", "drive", "машин", "дорог", "ελληνικά", "123"}));

            const TVector<TString> languages = {"armenian", "english", "greek", "russian", "tamil", "yiddish"};
            const TVector<TString> words = {"մեքենաներ", "cars", "αυτοκίνητα", "машины", "மரங்கள்", "הײַזער"};
            TVector<TString> expected;
            for (size_t i = 0; i < languages.size(); ++i) {
                analyzers.set_language(languages[i]);
                const auto stemmed = Analyze(words[i], analyzers);
                UNIT_ASSERT_VALUES_EQUAL(stemmed.size(), 1);
                expected.push_back(stemmed.front());
            }

            analyzers.set_language("armenian,english,greek,russian,tamil,yiddish");
            UNIT_ASSERT_VALUES_EQUAL(Analyze("մեքենաներ cars αυτοκίνητα машины மரங்கள் הײַזער", analyzers), expected);

            analyzers.set_language("klingon");
            UNIT_ASSERT_EXCEPTION(Analyze(englishText, analyzers), yexception);

            analyzers.clear_language();
            UNIT_ASSERT_EXCEPTION(Analyze(englishText, analyzers), yexception);
        }

        Y_UNIT_TEST(AnalyzeFilterSuperLemmerUsesLanguageMaskOnce) {
            RegisterSuperLemmer(IsTestSuperLemmerLanguageSupported, ApplyTestSuperLemmer);
            SuperLemmerCallState = {};

            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_superlemmer(true);
            analyzers.set_language("english, russian,english");

            Analyze("cars машины", analyzers);

            UNIT_ASSERT_VALUES_EQUAL(SuperLemmerCallState.Calls, 2);
            UNIT_ASSERT_VALUES_EQUAL(SuperLemmerCallState.Languages, "english, russian,english");
            RegisterSuperLemmer(nullptr, nullptr);
        }

        Y_UNIT_TEST(BuildNgramsUtf8) {
            {
                TVector<TString> ngrams;
                BuildNgrams("abc023", 3, 3, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"abc", "bc0", "c02", "023"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("◌̧◌̇◌̣", 3, 3, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"◌̧◌", "\u0327◌̇", "◌̇◌", "\u0307◌̣"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("﷽‎؈ۻ", 2, 2, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"﷽‎", "‎؈", "؈ۻ"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("异体字異體字", 3, 3, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"异体字", "体字異", "字異體", "異體字"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("ä̸̱b̴̪͛", 3, 3, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"a\u0338\u0308", "\u0338\u0308\u0331", "\u0308\u0331b", "\u0331b\u0334", "b\u0334\u035B", "\u0334\u035B\u032A"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("😢🐶🐕🐈", 2, 2, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"😢🐶", "🐶🐕", "🐕🐈"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("4️⃣🐕‍🦺🐈‍⬛", 3, 3, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"4️⃣", "\uFE0F\u20E3🐕", "\u20E3🐕\u200D", "🐕‍🦺", "\u200D\U0001F9BA🐈", "\U0001F9BA🐈\u200D", "🐈‍⬛"}));
            }

            {
                TVector<TString> ngrams;
                BuildNgrams("👨‍👩‍👧‍👦🇦🇨", 2, 2, false, ngrams);
                UNIT_ASSERT_VALUES_EQUAL(ngrams, (TVector<TString>{"👨\u200D", "\u200D👩", "👩\u200D", "\u200D👧", "👧\u200D", "\u200D👦", "👦🇦", "🇦🇨"}));
            }
        }

        Y_UNIT_TEST(BuildSearchTermsLikeEscape) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_lowercase(true);
            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(3);
            analyzers.set_filter_ngram_max_length(3);

            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab!_cd", analyzers, '!'),
                                     (TVector<TString>{"ab_", "b_c", "_cd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%ab!%cd%", analyzers, '!'),
                                     (TVector<TString>{"ab%", "b%c", "%cd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab!!cd", analyzers, '!'),
                                     (TVector<TString>{"ab!", "b!c", "!cd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab!Xcd", analyzers, '!'),
                                     (TVector<TString>{"abx", "bxc", "xcd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab?_cd", analyzers, '?'),
                                     (TVector<TString>{"ab_", "b_c", "_cd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("Ма!_Ша", analyzers, '!'),
                                     (TVector<TString>{"ма_", "а_ш", "_ша"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab!!!%cd", analyzers, '!'),
                                     (TVector<TString>{"ab!", "b!%", "!%c", "%cd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!", analyzers, '!'),
                                     (TVector<TString>{"abc"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!%def", analyzers, '!'),
                                     (TVector<TString>{"abc", "def"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab!_cd", analyzers, '!'),
                                     (TVector<TString>{"ab_", "b_c", "_cd"}));

            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%!_abc%", analyzers, '!'),
                                     (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%\u0301!_abc%", analyzers, '!'),
                                     (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%カタカナ%", analyzers, std::nullopt),
                                     (TVector<TString>{"タカナ"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%가나다라%", analyzers, std::nullopt),
                                     (TVector<TString>{"나다라"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%カ_タabc%", analyzers, std::nullopt),
                                     (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%カ\u3000タ%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%#\u200Dカタカナ%", analyzers, std::nullopt),
                                     (TVector<TString>{"タカナ"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%カ\u200Dタ\u200Dカタカナ%", analyzers, std::nullopt),
                                     (TVector<TString>{"タカナ"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%foo's%", analyzers, std::nullopt),
                                     (TVector<TString>{"foo", "oo'", "o's"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%א'ב'%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%א\"ב%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%\"א\"ב def%", analyzers, std::nullopt),
                                     (TVector<TString>{"def"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_stopwords(true);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%the% cats", analyzers, '!'),
                                     (TVector<TString>{"cat", "ats"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("the cats", analyzers, '!'),
                                     (TVector<TString>{"cat", "ats"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("foo !_%the cats", analyzers, '!'),
                                     (TVector<TString>{"foo", "cat", "ats"}));

            analyzers.set_use_filter_stopwords(false);
            analyzers.set_use_filter_ngram(false);
            analyzers.set_use_filter_edge_ngram(true);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("!%Abc%", analyzers, '!'),
                                     (TVector<TString>{"%ab"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("!_Abc%", analyzers, '!'),
                                     (TVector<TString>{"_ab"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("!!Abc%", analyzers, '!'),
                                     (TVector<TString>{"!ab"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ab%longword", analyzers, '!'),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("% ab!c% def", analyzers, '!'),
                                     (TVector<TString>{"abc", "def"}));
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT_VALUES_EQUAL(Analyze("_\u3000abc", analyzers),
                                     (TVector<TString>{"_\u3000a"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%\u3000abc", analyzers, '!'),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%\u3000abc def", analyzers, '!'),
                                     (TVector<TString>{"def"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("% abc", analyzers, '!'),
                                     (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%abc", analyzers, '!'),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%x.abc", analyzers, '!'),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%12.345", analyzers, '!'),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%.ab!c def", analyzers, '!'),
                                     (TVector<TString>{"def"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("a%#abc!%def", analyzers, '!'),
                                     (TVector<TString>{"def"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("a%#abc!_def", analyzers, '!'),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("a%\u200D!%def ghi", analyzers, '!'),
                                     (TVector<TString>{"ghi"}));

            analyzers.set_use_filter_edge_ngram(false);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("ABC!_def", analyzers, '!'),
                                     (TVector<TString>{"abc_def"}));
        }

        Y_UNIT_TEST(BuildSearchTermsLikeWithoutNgrams) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            analyzers.set_use_filter_lowercase(true);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%abc def", analyzers, std::nullopt),
                                     (TVector<TString>{"def"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc def%", analyzers, std::nullopt),
                                     (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%abc def%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            analyzers.set_use_filter_snowball(true);
            analyzers.set_language("english");
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%cars driving", analyzers, std::nullopt),
                                     (TVector<TString>{"drive"}));

            analyzers.set_use_filter_snowball(false);
            analyzers.clear_language();
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%abc", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("", analyzers, std::nullopt),
                                     (TVector<TString>{""}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!%def", analyzers, '!'),
                                     (TVector<TString>{"abc%def"}));
        }

        Y_UNIT_TEST(BuildSearchTermsLikeFilteredTokens) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(3);
            analyzers.set_filter_ngram_max_length(3);
            analyzers.set_use_filter_stopwords(true);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%her%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%learn%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%her% food", analyzers, std::nullopt),
                                     (TVector<TString>{"foo", "ood"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("foo there", analyzers, std::nullopt),
                                     (TVector<TString>{"foo"}));

            analyzers.set_use_filter_stopwords(false);
            analyzers.set_use_filter_length(true);
            analyzers.set_filter_length_min(4);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("cat food", analyzers, std::nullopt),
                                     (TVector<TString>{"foo", "ood"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("cat%", analyzers, std::nullopt),
                                     (TVector<TString>{}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("cat% food", analyzers, std::nullopt),
                                     (TVector<TString>{"foo", "ood"}));
            analyzers.clear_filter_length_min();
            analyzers.set_filter_length_max(4);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("cats other", analyzers, std::nullopt),
                                     (TVector<TString>{"cat", "ats"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("%oth% cats", analyzers, std::nullopt),
                                     (TVector<TString>{"cat", "ats"}));
        }

        Y_UNIT_TEST(BuildSearchTermsLikeSyntax) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(3);
            analyzers.set_filter_ngram_max_length(3);
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!", analyzers, '!'),
                                     (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!!", analyzers, '!'),
                                     (TVector<TString>{"abc", "bc!"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!!!", analyzers, '!'),
                                     (TVector<TString>{"abc", "bc!"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildLikeSearchTerms("abc!", analyzers, std::nullopt),
                                     (TVector<TString>{"abc", "bc!"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("ab_cd", "EXACT", std::nullopt, analyzers),
                                     (TVector<TString>{"ab_", "b_c", "_cd"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("ab_cd", "LIKE", std::nullopt, analyzers),
                                     (TVector<TString>{}));
        }

        Y_UNIT_TEST(BuildStringMatchTermsLegacyEscape) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
            analyzers.set_use_filter_lowercase(true);
            const TString nul("abc\0def", 7);
            const TString backslash = "abc\\def";
            for (const auto* mode : {"LIKE", "ILIKE"}) {
                for (const char escape : {'x', '0'}) {
                    UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(nul, mode, escape, analyzers), (TVector<TString>{}));
                }
                for (const auto* pattern : {"abc!\\!def", "abc!\\%def", "abc!\\_def", "abc!\\"}) {
                    UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(pattern, mode, '!', analyzers), (TVector<TString>{}));
                }
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(backslash, mode, '!', analyzers), (TVector<TString>{backslash}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(backslash, mode, std::nullopt, analyzers), (TVector<TString>{backslash}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(nul, mode, '!', analyzers), (TVector<TString>{nul}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(nul, mode, std::nullopt, analyzers), (TVector<TString>{nul}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(TString("abc!\0def", 8), mode, '!', analyzers), (TVector<TString>{nul}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(nul, mode, '\0', analyzers), (TVector<TString>{nul}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(backslash, mode, '\\', analyzers), (TVector<TString>{backslash}));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("abc\\\\def", mode, '\\', analyzers), (TVector<TString>{"abc\\\\def"}));
            }

            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(3);
            analyzers.set_filter_ngram_max_length(3);
            for (const auto* mode : {"LIKE", "ILIKE"}) {
                for (const char escape : {'%', '_'}) {
                    const TString pattern = TString("abc") + escape + "def";
                    const auto terms = BuildStringMatchTerms(pattern, mode, escape, analyzers);
                    // Cross-wildcard grams could exclude the matching row abcXdef.
                    UNIT_ASSERT_VALUES_EQUAL(terms, (TVector<TString>{"abc", "def"}));
                }
            }
            for (const auto* mode : {"EXACT", "STARTS_WITH", "ENDS_WITH", "CONTAINS"}) {
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("abc!\\!def", mode, '!', analyzers), Analyze("abc!\\!def", analyzers));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(nul, mode, 'x', analyzers), Analyze(nul, analyzers));
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(nul, mode, '0', analyzers), Analyze(nul, analyzers));
                for (const char escape : {'\0', '%', '_', '\\'}) {
                    const TString literal = TString("abc") + escape + "def";
                    UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(literal, mode, escape, analyzers), Analyze(literal, analyzers));
                }
            }
        }

        Y_UNIT_TEST(BuildStringMatchTermsLowercase) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_lowercase(true);
            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(3);
            analyzers.set_filter_ngram_max_length(3);
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("%ΛΟΓΟΣ%", "ILIKE", std::nullopt, analyzers),
                                     (TVector<TString>{"λογ", "ογο", "γοσ"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("%STONE%", "ILIKE", std::nullopt, analyzers),
                                     (TVector<TString>{"sto", "ton", "one"}));
            // RE2-only fold equivalents keep distinct lowercase index terms.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("λογος", analyzers), (TVector<TString>{"λογ", "ογο", "γος"}));
            UNIT_ASSERT_VALUES_EQUAL(Analyze("ſtone", analyzers), (TVector<TString>{"ſto", "ton", "one"}));

            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("%ДОСТОЕВСКИЙ%", "ILIKE", std::nullopt, analyzers),
                                     (TVector<TString>{"дос", "ост", "сто", "тое", "оев", "евс", "вск", "ски", "кий"}));
            analyzers.set_use_filter_ngram(false);
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("Достоевский Толстой", "ILIKE", std::nullopt, analyzers),
                                     (TVector<TString>{"достоевский", "толстой"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("Новости спорта", "ILIKE", std::nullopt, analyzers),
                                     (TVector<TString>{"новости", "спорта"}));
        }

        Y_UNIT_TEST(BuildSearchTermsLikeBoundaryContexts) {
            TVector<TString> literals = {"_abc", "\u0301_abc", "\u200D_abc", "abc_", "abc_\u0301",
                                         "カ_abc", "abc_カ", "カ_タabc", "カ\u3000タ", "カタカナ", "가나다라", "กขคง",
                                         "カ\u200D가나다", "カ\u200D\u200Dタ\u3000ナ", "#\u200Dカタカナ", "🙂\u200Dカタカナ",
                                         "א\"ב", "\"א\"ב", "א\"ב def", "カ\"א\"ב", "カ\"א\"ב def", "א'ב'", "א'ב' def", "foo's"};
            const TVector<TString> symbols = {"a", "1", "א", "カ", "_", "\"", "'", ".", "\u200D", "\u0301", "\u3000"};
            for (const auto& first : symbols) {
                for (const auto& second : symbols) {
                    literals.push_back(first + second);
                    literals.push_back(first + second + "b");
                }
            }
            for (const auto tokenizer : {Ydb::Table::FulltextIndexSettings::STANDARD, Ydb::Table::FulltextIndexSettings::WHITESPACE,
                                         Ydb::Table::FulltextIndexSettings::ALPHANUMERIC, Ydb::Table::FulltextIndexSettings::KEYWORD}) {
                for (ui32 gram : {1u, 2u, 3u}) {
                    for (ui32 mode : {0u, 1u, 2u}) {
                        if (mode == 0 && gram != 1) {
                            continue;
                        }
                        for (ui32 filter : {0u, 1u, 2u, 3u}) {
                            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
                            analyzers.set_tokenizer(tokenizer);
                            analyzers.set_use_filter_ngram(mode == 1);
                            analyzers.set_use_filter_edge_ngram(mode == 2);
                            analyzers.set_use_filter_stopwords(filter == 1);
                            analyzers.set_use_filter_length(filter >= 2);
                            if (filter == 2) {
                                analyzers.set_filter_length_min(4);
                            } else if (filter == 3) {
                                analyzers.set_filter_length_max(4);
                            }
                            if (mode != 0) {
                                analyzers.set_filter_ngram_min_length(gram);
                                analyzers.set_filter_ngram_max_length(gram);
                            }
                            for (const auto& literal : literals) {
                                THashMap<TString, THashSet<TString>> indexedByDocument;
                                for (bool anchoredStart : {false, true}) {
                                    for (bool anchoredEnd : {false, true}) {
                                        const TString pattern = (anchoredStart ? "" : "%") + EscapeLikePattern(literal, '!') + (anchoredEnd ? "" : "%");
                                        const auto terms = BuildLikeSearchTerms(pattern, analyzers, '!');
                                        const char* matchMode = anchoredStart
                                            ? (anchoredEnd ? "EXACT" : "STARTS_WITH")
                                            : (anchoredEnd ? "ENDS_WITH" : "CONTAINS");
                                        const auto literalTerms = BuildStringMatchTerms(literal, matchMode, std::nullopt, analyzers);
                                        UNIT_ASSERT_VALUES_EQUAL(literalTerms, terms);
                                        if (terms.empty()) {
                                            continue;
                                        }
                                        for (const TString prefix : {"", "x", "9", "ג", "ג\"", "カ", "、", "x\u200D", "ג\u200D", "a.", "1,"}) {
                                            if (anchoredStart && !prefix.empty()) {
                                                continue;
                                            }
                                            for (const TString suffix : {"", "x", "9", "א", "カ", "、", "_", "'", "\"", "\u0301"}) {
                                                if (anchoredEnd && !suffix.empty()) {
                                                    continue;
                                                }
                                                const TString document = prefix + literal + suffix;
                                                auto [it, inserted] = indexedByDocument.try_emplace(document);
                                                if (inserted) {
                                                    const auto tokens = Analyze(document, analyzers);
                                                    it->second.insert(tokens.begin(), tokens.end());
                                                }
                                                const auto& indexed = it->second;
                                                for (const auto& term : terms) {
                                                    UNIT_ASSERT_C(indexed.contains(term), "tokenizer=" << static_cast<ui32>(tokenizer) << " gram=" << gram << " mode=" << mode << " filter=" << filter
                                                        << " literal=" << literal << " pattern=" << pattern << " term=" << term << " document=" << document);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        Y_UNIT_TEST(RegexAlternationNodeBudgetAndRedundantBranches) {
            Ydb::Table::FulltextIndexSettings::Analyzers settings;
            settings.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            settings.set_use_filter_ngram(true);
            settings.set_filter_ngram_min_length(3);
            settings.set_filter_ngram_max_length(3);
            auto extract = [&](const TString& pattern) { return BuildRegexCandidates(pattern, settings); };

            const TString longArm = "foo" + TString(260, '.');
            for (const TString sibling : {"timeout", "(bar.*end)"}) {
                const auto expected = extract("foo.{260}|" + sibling);
                UNIT_ASSERT(expected.Op == ERegexCandidateOp::Or);
                for (const auto& pattern : {longArm + "|" + sibling, sibling + "|" + longArm}) {
                    const auto candidates = extract(pattern);
                    UNIT_ASSERT(candidates.Op == ERegexCandidateOp::Or);
                    UNIT_ASSERT_VALUES_EQUAL(candidates.UniqueTerms(), expected.UniqueTerms());
                }
            }
            UNIT_ASSERT(extract(longArm + "|x").Op == ERegexCandidateOp::Any);
            // All nodes fit: a large first branch can reach its final literal.
            UNIT_ASSERT(extract(TString(200, '.') + "foo|bar.*end").Op == ERegexCandidateOp::Or);

            const auto simple = extract("gDetailsStr");
            for (const TString pattern : {"gDetailsStr|xgDetailsStr", "xgDetailsStr|gDetailsStr"}) {
                const auto candidates = extract(pattern);
                UNIT_ASSERT(candidates.Op == ERegexCandidateOp::And);
                UNIT_ASSERT_VALUES_EQUAL(candidates.UniqueTerms(), simple.UniqueTerms());
            }
            UNIT_ASSERT(extract("abc|xabc").Op == ERegexCandidateOp::Term);
            const auto shared = extract("abcd|xbcd");
            UNIT_ASSERT(shared.Op == ERegexCandidateOp::Or);
            UNIT_ASSERT(!shared.Matches([](const auto& term) { return term == "bcd"; }));
            const auto nested = extract("bar|foo.*(?:bar|baz)");
            UNIT_ASSERT(nested.Matches([](const auto& gram) { return gram == "foo" || gram == "baz"; }));
        }

        Y_UNIT_TEST(RegexAlternationTermBudget) {
            Ydb::Table::FulltextIndexSettings::Analyzers settings;
            settings.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            settings.set_use_filter_ngram(true);
            settings.set_filter_ngram_min_length(3);
            settings.set_filter_ngram_max_length(3);

            TString digits;
            for (unsigned i = 0; i < 200; ++i) {
                digits.push_back('0' + i / 100);
                digits.push_back('0' + i / 10 % 10);
                digits.push_back('0' + i % 10);
            }
            auto check = [&](const TString& left, const TString& right, const TVector<TString>& matches) {
                const auto forward = BuildRegexCandidates(left + "|" + right, settings);
                const auto reverse = BuildRegexCandidates(right + "|" + left, settings);
                UNIT_ASSERT(forward.Op == ERegexCandidateOp::Or);
                UNIT_ASSERT(reverse.Op == ERegexCandidateOp::Or);
                UNIT_ASSERT_VALUES_EQUAL(forward.UniqueTerms(), reverse.UniqueTerms());
                UNIT_ASSERT_VALUES_EQUAL(forward.UniqueTerms().size(), 256u);
                UNIT_ASSERT(!forward.Matches([](const auto&) { return false; }));
                for (const TString& match : matches) {
                    const auto postings = Analyze(match, settings);
                    const auto hasPosting = [&](const auto& term) { return IsIn(postings, term); };
                    UNIT_ASSERT(forward.Matches(hasPosting));
                    UNIT_ASSERT(reverse.Matches(hasPosting));
                }
            };
            check(digits, "timeout", {digits, "timeout"});
            check(digits + ".*end", "timeout.*(?:http|sock)", {digits + "end", "timeout http", "timeout sock"});
            UNIT_ASSERT(BuildRegexCandidates(digits + "|x", settings).Op == ERegexCandidateOp::Any);
            UNIT_ASSERT(BuildRegexCandidates("x|" + digits, settings).Op == ERegexCandidateOp::Any);

            // Seventeen groups of sixteen alternatives exceed 256 literal leaves.
            // One group on the left and one gram on the right can still drive the OR.
            TString manyGroups, witness;
            for (char first = 'a'; first <= 'q'; ++first) {
                manyGroups += first;
                manyGroups += "[A-P]z.*";
                witness += first;
                witness += "Az";
            }
            for (const auto& pattern : {manyGroups + "|timeout", "timeout|" + manyGroups}) {
                const auto candidates = BuildRegexCandidates(pattern, settings);
                UNIT_ASSERT(candidates.Op == ERegexCandidateOp::Or);
                UNIT_ASSERT(candidates.UniqueTerms().size() <= 256);
                for (const auto& match : {witness, TString("timeout")}) {
                    const auto postings = Analyze(match, settings);
                    UNIT_ASSERT(candidates.Matches([&](const auto& gram) { return IsIn(postings, gram); }));
                }
                UNIT_ASSERT(!candidates.Matches([](const auto&) { return false; }));
            }
        }

        Y_UNIT_TEST(RegexCandidates) {
            using EOp = TRegexCandidates::EOp;
            Ydb::Table::FulltextIndexSettings::Analyzers settings;
            settings.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            settings.set_use_filter_ngram(true);
            settings.set_filter_ngram_min_length(3);
            settings.set_filter_ngram_max_length(3);

            const auto either = BuildRegexCandidates("timeout|refused", settings);
            UNIT_ASSERT(either.Op == EOp::Or);
            for (const TString text : {"timeout", "refused", "timeout refused"}) {
                const auto indexed = Analyze(text, settings);
                UNIT_ASSERT(either.Matches([&](const auto& term) { return IsIn(indexed, term); }));
            }
            UNIT_ASSERT(!either.Matches([](const auto& term) { return term != "tim" && term != "ref"; }));
            const auto factored = BuildRegexCandidates("cat|car", settings);
            UNIT_ASSERT(factored.Op == EOp::Or);
            UNIT_ASSERT(factored.Matches([](const auto& term) { return term == "cat"; }));
            UNIT_ASSERT(factored.Matches([](const auto& term) { return term == "car"; }));
            UNIT_ASSERT(!factored.Matches([](const auto&) { return false; }));
            for (const TString pattern : {"of{2}", "off"}) {
                UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(pattern, "REGEX", {}, settings), (TVector<TString>{"off"}));
            }
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("abx{0}c", "REGEX", {}, settings), (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("(?:abc){1000}", "REGEX", {}, settings), (TVector<TString>{"abc"}));
            for (const TString pattern : {"foo+", "fo{2,4}", "fo{2,}"}) {
                UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates(pattern, settings).UniqueTerms(), (TVector<TString>{"foo"}));
            }
            UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates("o+of", settings).UniqueTerms(), (TVector<TString>{"oof"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates("x(?:ab)+y", settings).UniqueTerms(),
                (TVector<TString>{"aby", "xab"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates("x(?:abc){500,600}y", settings).UniqueTerms(),
                (TVector<TString>{"abc"}));
            for (const TString pattern : {"ab+c", "fo{0,4}o", "x[ab]+y"}) {
                UNIT_ASSERT_C(BuildRegexCandidates(pattern, settings).Op == EOp::Any, pattern);
            }
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms(TString(300, 'a') + "|xyz", "REGEX", {}, settings),
                (TVector<TString>{"aaa", "xyz"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("abcX|abcY", "REGEX", {}, settings),
                (TVector<TString>{"abc", "bcX", "bcY"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("\\xFFabc", "REGEX", {}, settings), (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("abc\\xC3\\xA9def", "REGEX", {}, settings),
                (TVector<TString>{"abc", "def"}));

            for (const TString pattern : {"timeout|x", "(timeout)?", "[", "(?i:fo)", "ab\\xA9c", ""}) {
                UNIT_ASSERT_C(BuildRegexCandidates(pattern, settings).Op == EOp::Any, pattern);
                UNIT_ASSERT(BuildStringMatchTerms(pattern, "REGEX", {}, settings).empty());
            }
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("(timeout|x).*socket", "REGEX", {}, settings),
                (TVector<TString>{"cke", "ket", "ock", "soc"}));

            settings.set_use_filter_lowercase(true);
            UNIT_ASSERT_VALUES_EQUAL(BuildStringMatchTerms("(?i)HTTP", "REGEX", {}, settings), (TVector<TString>{"htt", "ttp"}));
            // The UTF-8 pattern also matches long s, which the lowercase analyzer leaves as ſ.
            const TString foldedPattern = "(?i)SOW猫";
            const auto folded = BuildRegexCandidates(foldedPattern, settings);
            UNIT_ASSERT(folded.Op != EOp::Any);
            const re2::RE2 foldedRe(foldedPattern);
            for (const TString text : {"sOw猫", "ſOW猫"}) {
                UNIT_ASSERT(re2::RE2::PartialMatch({text.data(), text.size()}, foldedRe));
                const auto indexed = Analyze(text, settings);
                UNIT_ASSERT(folded.Matches([&](const auto& term) { return IsIn(indexed, term); }));
            }

            settings.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            UNIT_ASSERT(Analyze("ก๑ab", settings).empty());
            UNIT_ASSERT(BuildRegexCandidates("๑ab", settings).Op == EOp::Any);
            auto checkBoundary = [&](const TString& pattern, const TString& prefix, const TString& absentGram) {
                const TString text = prefix + pattern;
                const re2::RE2 re(pattern);
                UNIT_ASSERT(re2::RE2::PartialMatch({text.data(), text.size()}, re));
                const auto indexed = Analyze(text, settings);
                UNIT_ASSERT(!IsIn(indexed, absentGram));
                auto hasPosting = [&](const auto& term) { return IsIn(indexed, term); };
                UNIT_ASSERT(BuildRegexCandidates(pattern, settings).Matches(hasPosting));
                UNIT_ASSERT(AllOf(BuildStringMatchTerms(pattern, "CONTAINS", {}, settings), hasPosting));
                UNIT_ASSERT(AllOf(BuildStringMatchTerms("%" + pattern + "%", "LIKE", {}, settings), hasPosting));
            };
            // After a connector, U+3000 can continue a token and ZWJ can absorb the first Thai letter.
            checkBoundary("\u3000\u200Dกกก", "_", "กกก");
            // After a Hebrew letter, a double quote can absorb Hebrew punctuation (maqaf, U+05BE).
            settings.set_use_filter_ngram(false);
            settings.set_use_filter_edge_ngram(true);
            checkBoundary("\"\u05BEabc", "א", "abc");
        }

        Y_UNIT_TEST(RegexCandidatesContainEveryMatch) {
            using TSettings = Ydb::Table::FulltextIndexSettings;
            for (const TString pattern : {"cat|car", "foo.*bar|baz", "(foo)?bar", "^cat$", "(?i:cat)|bar",
                    "of{2}", "of{1,2}e", "of{0,2}e", "ab+c", "fo{2,4}", "x(?:ab)+y", "(?:a+|x)bc", "x猫+y",
                    "(?:tile|car)+", " the .* cat ", "猫咪|кошка", "abc\\xC3\\xA9def", "([ab]c){2}", "a[xy][xy][xy][xy][xy]z",
                    "fo-?o", "x[猫a]{2}y", "(?i:a12)3", "1(?i:23a)", "a(?:(?i:b12)|x)3", "foo|xfoo|bar",
                    "z[qx]{2,4}u", "fo-{0,2}o", "(?i)foo", "(?i)ſoo", "(?i)Koo"}) {
                re2::RE2::Options options;
                options.set_encoding(UTF8Detect(pattern) == UTF8 ? re2::RE2::Options::EncodingUTF8 : re2::RE2::Options::EncodingLatin1);
                re2::RE2 re({pattern.data(), pattern.size()}, options);
                UNIT_ASSERT(re.ok());
                for (auto tokenizer : {TSettings::WHITESPACE, TSettings::KEYWORD, TSettings::STANDARD, TSettings::ALPHANUMERIC}) {
                    for (bool edge : {false, true}) {
                        for (bool filter : {false, true}) {
                            TSettings::Analyzers settings;
                            settings.set_tokenizer(tokenizer);
                            settings.set_use_filter_ngram(!edge);
                            settings.set_use_filter_edge_ngram(edge);
                            settings.set_filter_ngram_min_length(2);
                            settings.set_filter_ngram_max_length(3);
                            settings.set_use_filter_lowercase(filter);
                            settings.set_use_filter_stopwords(filter);
                            settings.set_use_filter_length(filter);
                            settings.set_filter_length_min(3);
                            settings.set_filter_length_max(5);
                            const auto candidates = BuildRegexCandidates(pattern, settings);
                            for (const TString text : {"", "cat", "scar", "Cat", "catcar", "foo bar", "foobar", "baz", "bar",
                                    "off", "coffee", "ofe", "oe", "abbc", "foooo", "xababy", "xbc", "x猫猫y",
                                    "tilecar", " the hungry cat ", "一猫咪来", "кошка", "abcédef", "acbcz", "axyxyxz",
                                    "fo-o", "x猫ay", "A123", "123A", "aB123", "ax3", "xfoo",
                                    "zqqxxu", "zqxu", "fo--o", "FOO", "fOo", "sOO", "ſOo", "koo", "KoO"}) {
                                if (re2::RE2::PartialMatch({text.data(), text.size()}, re)) {
                                    const auto indexed = Analyze(text, settings);
                                    UNIT_ASSERT_C(candidates.Matches([&](const auto& term) { return IsIn(indexed, term); }),
                                        pattern << " matched " << text << " with tokenizer " << static_cast<ui32>(tokenizer)
                                            << ", edge " << edge << ", filters " << filter);
                                }
                            }
                        }
                    }
                }
            }
        }

        Y_UNIT_TEST(RegexCaseInvariantRunsAndZeroWidthAssertions) {
            Ydb::Table::FulltextIndexSettings::Analyzers settings;
            settings.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            settings.set_use_filter_ngram(true);
            settings.set_filter_ngram_min_length(3);
            settings.set_filter_ngram_max_length(3);
            for (const TString pattern : {"(?i)12345", "(?i)err12345", "(?i:err)12345"}) {
                UNIT_ASSERT_VALUES_EQUAL_C(BuildRegexCandidates(pattern, settings).UniqueTerms(),
                    (TVector<TString>{"123", "234", "345"}), pattern);
            }
            UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates("(?i)123a456", settings).UniqueTerms(),
                (TVector<TString>{"123", "456"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates("(?i)猫猫猫", settings).UniqueTerms(), (TVector<TString>{"猫猫猫"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildRegexCandidates("(?i)12a34", settings).UniqueTerms(),
                (TVector<TString>{"12A", "12a", "2A3", "2a3", "A34", "a34"}));

            for (const TString pattern : {R"(f\Boo)", R"(f\boo)", "f(?:)oo", R"(f\Aoo)", R"(f\zoo)", "(?m)f^oo", "(?m)f$oo"}) {
                UNIT_ASSERT_VALUES_EQUAL_C(BuildRegexCandidates(pattern, settings).UniqueTerms(), (TVector<TString>{"foo"}), pattern);
            }
            UNIT_ASSERT(re2::RE2::PartialMatch("foo", R"(f\Boo)"));
            UNIT_ASSERT(!re2::RE2::PartialMatch("foo", R"(f\boo)"));
        }

        Y_UNIT_TEST(RegexFiniteRepeatsAndFoldedBoundaries) {
            Ydb::Table::FulltextIndexSettings::Analyzers settings;
            settings.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            settings.set_use_filter_ngram(true);
            settings.set_filter_ngram_min_length(3);
            settings.set_filter_ngram_max_length(3);

            auto check = [&](const TString& pattern, const TVector<TString>& terms, const TVector<TString>& matches) {
                const auto candidates = BuildRegexCandidates(pattern, settings);
                UNIT_ASSERT_VALUES_EQUAL_C(candidates.UniqueTerms(), terms, pattern);
                for (const auto& text : matches) {
                    const auto indexed = Analyze(text, settings);
                    UNIT_ASSERT_C(candidates.Matches([&](const auto& term) { return IsIn(indexed, term); }), pattern << " on " << text);
                }
            };
            check("fo-?o", {"fo-", "foo", "o-o"}, {"foo", "fo-o"});
            check("fo-{0,1}o", {"fo-", "foo", "o-o"}, {"foo", "fo-o"});
            const TVector<TString> triples = {"qqq", "qqx", "qxq", "qxx", "xqq", "xqx", "xxq", "xxx"};
            check("[qx]{3}", triples, triples);
            check("(?i:a12)3", {"123"}, {"a123", "A123"});
            check("1(?i:23a45)6", {"123", "456"}, {"123a456", "123A456"});
            check("((?i:a1)2)3", {"123"}, {"A123"});
            check("(?i:a猫咪)兔", {"猫咪兔"}, {"A猫咪兔"});
            check("a(?i:1b2)c", {"1B2", "1b2", "B2c", "a1B", "a1b", "b2c"}, {"a1B2c", "a1b2c"});
            check("(?:fo-?)?o", {}, {"o", "foo", "fo-o"});
            check("[qx]{5}", {}, {"qxqxq"}); // 32 possible strings exceed the alternative limit.

            const TString longTail(260, 'z');
            // Four two-copy spellings exceed the byte budget. One copy still supplies required grams.
            check("(?:[qx]" + longTail + "){2}", {"qzz", "xzz", "zzz"}, {"q" + longTail + "x" + longTail});

            check("fo-{0,2}o", {"--o", "fo-", "foo", "o--", "o-o"}, {"foo", "fo-o", "fo--o"});
            check("z[qx]{2,4}", {"zqq", "zqx", "zxq", "zxx"}, {"zqq", "zxq", "zxxq", "zqqxx"});
            check("z[qx]{2,4}u", {"qqu", "qxu", "xqu", "xxu", "zqq", "zqx", "zxq", "zxx"},
                {"zqqu", "zxqxu", "zqqxxu"});

            // Expanding the optional arm would leave only 23 bytes for the eight required triples.
            const auto budget = BuildRegexCandidates("alpha(?:abcdefghijk){0,13}|[qw]{3}", settings);
            UNIT_ASSERT(budget.Op == ERegexCandidateOp::Or);
            for (const TString text : {"alpha", "qqq", "qwq", "www"}) {
                const auto indexed = Analyze(text, settings);
                UNIT_ASSERT(budget.Matches([&](const auto& term) { return IsIn(indexed, term); }));
            }

            const TVector<TString> spellings = {"FOO", "FOo", "FoO", "Foo", "fOO", "fOo", "foO", "foo"};
            check("(?i)foo", spellings, spellings);
            for (const auto& prefix : {TVector<TString>{"S", "s", "ſ"}, TVector<TString>{"K", "k", "K"}}) {
                TVector<TString> folded;
                for (const auto& p : prefix) {
                    for (const TString suffix : {"OO", "Oo", "oO", "oo"}) {
                        folded.push_back(p + suffix);
                    }
                }
                check("(?i)" + prefix.back() + "oo", folded, folded);
            }
        }

        Y_UNIT_TEST(BuildSearchTermsLegacyNgramKeywords) {
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::WHITESPACE);
            analyzers.set_use_filter_ngram(true);
            analyzers.set_filter_ngram_min_length(3);
            analyzers.set_filter_ngram_max_length(3);
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTerms("%abc%", analyzers), (TVector<TString>{"abc"}));
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+%abc% def", analyzers),
                                     (TVector<TSearchTerm>{{"abc", true}, {"def", false}}));
        }

        Y_UNIT_TEST(BuildSearchTermsStructured) {
            using T = TSearchTerm;
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);

            // No `+`: every term optional, tokenized like BuildSearchTerms.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("apple banana", analyzers),
                                     (TVector<T>{{"apple", false}, {"banana", false}}));

            // Leading `+` marks a required term; bare terms stay optional.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+apple banana", analyzers),
                                     (TVector<T>{{"apple", true}, {"banana", false}}));

            // Multiple required terms mixed with optional ones.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+apple +banana cherry", analyzers),
                                     (TVector<T>{{"apple", true}, {"banana", true}, {"cherry", false}}));

            // A `+` term that analyzes into several tokens marks all of them required.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+spaced-dog cat", analyzers),
                                     (TVector<T>{{"spaced", true}, {"dog", true}, {"cat", false}}));

            // Bare `+` (no body) is ignored.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+ apple", analyzers),
                                     (TVector<T>{{"apple", false}}));

            // A `+` inside a term (not at term start) is not an operator.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("c++ test", analyzers),
                                     (TVector<T>{{"c", false}, {"test", false}}));

            // Extra whitespace between terms is collapsed.
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+apple   banana", analyzers),
                                     (TVector<T>{{"apple", true}, {"banana", false}}));

            // Analyzer filters apply to the term body after stripping `+`.
            analyzers.set_use_filter_lowercase(true);
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("+Apple banana", analyzers),
                                     (TVector<T>{{"apple", true}, {"banana", false}}));
            analyzers.set_use_filter_lowercase(false);

            // Keyword tokenizer without `+` keeps the whole query as a single token.
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::KEYWORD);
            UNIT_ASSERT_VALUES_EQUAL(BuildSearchTermsStructured("foo bar", analyzers),
                                     (TVector<T>{{"foo bar", false}}));
        }

        Y_UNIT_TEST(MidNumberChainedStandard) {
            // Regression test: after consuming a MidNumber separator + digit, prev was
            // incorrectly set to LETTER instead of DIGIT, so a second separator would not
            // satisfy the (prev == DIGIT || prev == MID_DIGIT) guard and the token was cut short.
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);

            // Two separators: "1,2,3" must be one token.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2,3", analyzers), (TVector<TString>{"1,2,3"}));

            // Mix of MidNumber chars (comma and period).
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2.3", analyzers), (TVector<TString>{"1,2.3"}));

            // Trailing separator does not join — "1," ends at safeEnd before the comma.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2,", analyzers), (TVector<TString>{"1,2"}));

            // Longer chain.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2,3,4,5", analyzers), (TVector<TString>{"1,2,3,4,5"}));

            // Multiple tokens separated by whitespace — each chained number is its own token.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2,3 4,5,6", analyzers), (TVector<TString>{"1,2,3", "4,5,6"}));

            // Mixed: a word token followed by a chained number token.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("price 1,234,567", analyzers), (TVector<TString>{"price", "1,234,567"}));

            // Chained number token followed by a letter token.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2,3 end", analyzers), (TVector<TString>{"1,2,3", "end"}));

            // Punctuation breaks tokens: "1,2.foo" — the period before a letter is MidLetter territory,
            // but here it follows digits so the chain stops at "1,2" and "foo" is separate.
            UNIT_ASSERT_VALUES_EQUAL(Analyze("1,2.foo", analyzers), (TVector<TString>{"1,2", "foo"}));
        }

        Y_UNIT_TEST(WordBreakTest) {
            // Generated from
            // http://www.unicode.org/Public/12.1.0/ucd/auxiliary/WordBreakTest.txt
            // and
            // http://www.unicode.org/Public/12.1.0/ucd/auxiliary/WordBreakProperty.txt
            TString tests = NResource::Find("word_break_test.json");
            NJson::TJsonValue out;
            ReadJsonTree(tests, &out, true);
            Ydb::Table::FulltextIndexSettings::Analyzers analyzers;
            analyzers.set_tokenizer(Ydb::Table::FulltextIndexSettings::STANDARD);
            int ok = 0, failed = 0;
            for (auto& test : out.GetArray()) {
                TString in = test["input"].GetString();
                TVector<TString> expected;
                for (auto& token : test["tokens"].GetArray()) {
                    expected.push_back(token.GetString());
                }
                TVector<TString> out = Analyze(in, analyzers);
                if (out != expected) {
                    Cerr << "Input: " << in << "\nTokens:";
                    for (auto& token : out) {
                        Cerr << " " << token;
                    }
                    Cerr << "\nExpected:";
                    for (auto& token : expected) {
                        Cerr << " " << token;
                    }
                    Cerr << "\n\n";
                    failed++;
                } else {
                    ok++;
                }
            }
            if (failed > 0) {
                Cerr << "Ok " << ok << "/" << (ok + failed) << " tests\n";
            }
            UNIT_ASSERT(!failed);
        }
    } // Y_UNIT_TEST_SUITE(NFulltext)

} // namespace NKikimr::NFulltext
