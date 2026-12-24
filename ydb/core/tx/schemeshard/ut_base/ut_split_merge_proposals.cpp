#include <ydb/core/tx/schemeshard/schemeshard__operation.h> // for TOperation::TPreSerializedMessage
#include <ydb/core/tx/schemeshard/schemeshard__operation_split_merge.h>
#include <ydb/core/tx/schemeshard/schemeshard__pipe_messages.h>

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h> // also brings NKikimrSubDomains::TProcessingParams
#include <ydb/library/actors/core/event_load.h> // for TEventSerializedData
#include <ydb/library/actors/core/event_pb.h> // for TRopeStream

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>

namespace {

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;

using NKikimrTxDataShard::TKeyRangeToTablet;
using NKikimrTxDataShard::TSplitMergeDescription;

// A fabricated split/merge description matching what TSplitMerge::Propose
// fills and TConfigureDestination enriches: every range carries shard idx,
// tablet id and non-trivial key bounds.
struct TFixture {
    TSplitMergeDescription FullDescription;
    TVector<TTabletId> SrcTabletIds;
    TVector<TTabletId> DstTabletIds;

    const TKeyRangeToTablet& SourceRange(TTabletId tabletId) const {
        for (const auto& range : FullDescription.GetSourceRanges()) {
            if (range.GetTabletID() == ui64(tabletId)) {
                return range;
            }
        }
        Y_ABORT("no such source tablet");
    }

    const TKeyRangeToTablet& DestinationRange(TTabletId tabletId) const {
        for (const auto& range : FullDescription.GetDestinationRanges()) {
            if (range.GetTabletID() == ui64(tabletId)) {
                return range;
            }
        }
        Y_ABORT("no such destination tablet");
    }
};

static TString MakeKey(size_t wantedBytes, ui64 seed) {
    TString key = TStringBuilder() << "key-" << seed << "-";
    key.append(TString(wantedBytes - key.size(), 'a' + (seed % 26)));
    return key;
}

// numSources x numDestinations: a merge is many-to-one, a split is
// one-to-many, a one-to-one op is the degenerate case of both shapes.
static TFixture MakeFixture(ui32 numSources, ui32 numDestinations, size_t keyBytes = 100) {
    TFixture f;
    ui64 seed = 0;
    for (ui32 i = 0; i < numSources; ++i) {
        auto* range = f.FullDescription.AddSourceRanges();
        range->SetShardIdx(i);
        range->SetTabletID(1000 + i);
        range->SetKeyRangeBegin(MakeKey(keyBytes, seed++));
        range->SetKeyRangeEnd(MakeKey(keyBytes, seed++));
        f.SrcTabletIds.push_back(TTabletId(1000 + i));
    }
    for (ui32 i = 0; i < numDestinations; ++i) {
        auto* range = f.FullDescription.AddDestinationRanges();
        range->SetShardIdx(numSources + i);
        range->SetTabletID(5000 + i);
        range->SetKeyRangeBegin(MakeKey(keyBytes, seed++));
        range->SetKeyRangeEnd(MakeKey(keyBytes, seed++));
        f.DstTabletIds.push_back(TTabletId(5000 + i));
    }
    return f;
}

// Reference implementation: the pre-optimization TTransferData::ProgressState
// - a full deep copy of the op's description into every src event.
static TString RefMakeSrcEvent(ui64 operationCookie, const TSplitMergeDescription& full, TTabletId) {
    NKikimrTxDataShard::TEvSplit event;
    event.SetOperationCookie(operationCookie);
    event.MutableSplitDescription()->CopyFrom(full);
    return event.SerializeAsString();
}

static TString ChainFragments(const TPipeMessageFragments& fragments) {
    TString wire;
    for (const auto& fragment : fragments.Items) {
        wire.append(TStringBuf(fragment.GetData(), fragment.GetSize()));
    }
    return wire;
}

// Read the wire bytes back from a chunked event form, chunk by chunk.
static TString ReadChunks(TRope::TConstIterator it) {
    TString out;
    for (; it.Valid(); it.AdvanceToNextContiguousBlock()) {
        out.append(it.ContiguousData(), it.ContiguousSize());
    }
    return out;
}

// The staged fragments must decode to the event the datashard needs: the
// operation cookie and the destination ranges of the reference full-copy
// event, and a source list shrunk to the shard's own range (kept for
// TKeyRangeSplit, the CDC key-range consumer). Compared at the parsed-message
// level: the staged bytes are a non-canonical wire form, so canonical
// re-serialization is the equality oracle.
static void AssertSrcEventEquivalent(
    const TPipeMessageFragments& actual,
    const TString& refWire,
    TTabletId srcTabletId,
    const TFixture& fixture)
{
    NKikimrTxDataShard::TEvSplit refEvent;
    UNIT_ASSERT(refEvent.ParseFromString(refWire));

    const TString refCookie = [&] {
        NKikimrTxDataShard::TEvSplit canonical = refEvent;
        canonical.ClearSplitDescription();
        return canonical.SerializeAsString();
    }();
    const TString refDst = [&] {
        TSplitMergeDescription dst;
        dst.MutableDestinationRanges()->CopyFrom(refEvent.GetSplitDescription().GetDestinationRanges());
        return dst.SerializeAsString();
    }();
    const TString refOwnSrc = [&] {
        TSplitMergeDescription src;
        *src.AddSourceRanges() = fixture.SourceRange(srcTabletId);
        return src.SerializeAsString();
    }();

    // A check over one decoded event, reused across the chunked forms below.
    auto checkParsed = [&](const NKikimrTxDataShard::TEvSplit& event) {
        UNIT_ASSERT_VALUES_EQUAL(event.GetOperationCookie(), refEvent.GetOperationCookie());

        NKikimrTxDataShard::TEvSplit canonical = event;
        canonical.ClearSplitDescription();
        UNIT_ASSERT_VALUES_EQUAL(canonical.SerializeAsString(), refCookie);

        TSplitMergeDescription dst;
        dst.MutableDestinationRanges()->CopyFrom(event.GetSplitDescription().GetDestinationRanges());
        UNIT_ASSERT_VALUES_EQUAL(dst.SerializeAsString(), refDst);

        TSplitMergeDescription src;
        src.MutableSourceRanges()->CopyFrom(event.GetSplitDescription().GetSourceRanges());
        UNIT_ASSERT_VALUES_EQUAL(src.SerializeAsString(), refOwnSrc);
    };

    // Plain chain: the fragments back to back in one buffer.
    {
        const TString wire = ChainFragments(actual);
        NKikimrTxDataShard::TEvSplit event;
        UNIT_ASSERT(event.ParseFromString(wire));
        checkParsed(event);
    }

    // Production chunking: materialize the staged fragment list the way
    // TPreSerializedMessage::Materialize() does; the bytes must survive the
    // rope round-trip and decode through the production zero-copy stream.
    {
        TOperation::TPreSerializedMessage msg(
            TEvDataShard::TEvSplit::EventType,
            TPipeMessageFragments(actual),
            TOperationId(TTxId(42), 0)
        );
        auto materialized = msg.Materialize();
        UNIT_ASSERT_VALUES_EQUAL(ReadChunks(materialized->GetBeginIter()), ChainFragments(actual));
        NKikimrTxDataShard::TEvSplit event;
        TRopeStream stream(materialized->GetBeginIter(), materialized->GetSize());
        UNIT_ASSERT(event.ParseFromZeroCopyStream(&stream));
        checkParsed(event);
    }

    // Small-chunk stress: re-chunk the wire into 3-byte pieces.
    {
        const TString wire = ChainFragments(actual);
        TRope rope;
        for (size_t j = 0; j < wire.size(); j += 3) {
            rope.Insert(rope.End(), TRope(TRcBuf(TString(wire.substr(j, 3)))));
        }
        NActors::TEventSerializedData chunked(std::move(rope), NActors::TEventSerializationInfo{});
        UNIT_ASSERT_VALUES_EQUAL(ReadChunks(chunked.GetBeginIter()), wire);
        NKikimrTxDataShard::TEvSplit event;
        TRopeStream stream(chunked.GetBeginIter(), chunked.GetSize());
        UNIT_ASSERT(event.ParseFromZeroCopyStream(&stream));
        checkParsed(event);
    }
}

struct TStagedRound {
    TRcBuf CommonPart;
    TVector<TPipeMessageFragments> SrcMessages;

    size_t TotalWireBytes() const {
        size_t bytes = 0;
        for (const auto& msg : SrcMessages) {
            for (const auto& fragment : msg.Items) {
                bytes += fragment.GetSize();
            }
        }
        return bytes;
    }

    // Gross bytes minus re-counted duplicates, keyed by buffer identity: the
    // shared common part is one buffer and must be counted exactly once -
    // this pins buffer sharing, not merely absence of duplicated content.
    size_t UniqueWireBytes() const {
        THashSet<size_t> seen;
        size_t bytes = 0;
        for (const auto& msg : SrcMessages) {
            for (const auto& fragment : msg.Items) {
                if (seen.insert(reinterpret_cast<size_t>(fragment.GetData())).second) {
                    bytes += fragment.GetSize();
                }
            }
        }
        return bytes;
    }
};

// Mirror of TTransferData::ProgressState's staging: one common part per round,
// one staged message per src shard. Also pins the pipe routing (tablet and
// shard) and the refcount sharing of the common part.
static TStagedRound StageRound(ui64 operationCookie, const TFixture& fixture) {
    auto proposals = NSplitMerge::BuildSrcTEvSplitProposals(
        operationCookie,
        fixture.FullDescription
    );
    UNIT_ASSERT(proposals.size() == fixture.SrcTabletIds.size());

    TStagedRound round;
    round.CommonPart = proposals[0].Fragments.Items[0];
    for (size_t i = 0; i < proposals.size(); ++i) {
        // Routing: the proposal must be bound to the shard its range describes.
        UNIT_ASSERT_VALUES_EQUAL(ui64(proposals[i].TabletId), ui64(fixture.SrcTabletIds[i]));
        // The src proposals carry no shard idx: the bind cookie rides on the
        // tablet id (owner-generation-proof, see the builder header).
        UNIT_ASSERT(!proposals[i].ShardIdx);
        // Sharing: every message references the same common buffer.
        UNIT_ASSERT_C(
            proposals[i].Fragments.Items[0].GetData() == round.CommonPart.GetData(),
            "the common part must be one shared buffer, not a per-message copy"
        );
        round.SrcMessages.push_back(std::move(proposals[i].Fragments));
    }
    return round;
}

// The partition config a dst's CreateTable carries, per fixture variant.
enum class EDstConfig {
    Plain,    // cache config, no per-shard patch: family id 1
    Patched,  // cache config + per-shard patch: family id 1, room 5
    None,     // configless cache: no PartitionConfig at all
};

// A fabricated full CreateTable description - the shape the old full-copy
// form carried: the table-level schema (name, ids, path, one column) plus the
// dst's per-dst fields (ranges, schema version) and the variant's config.
static NKikimrSchemeOp::TTableDescription MakeDstCreateTable(const TKeyRangeToTablet& dstRange, EDstConfig config) {
    NKikimrSchemeOp::TTableDescription descr;
    descr.SetName("dst");
    descr.SetId_Deprecated(10);
    descr.MutablePathId()->SetOwnerId(1);
    descr.MutablePathId()->SetLocalId(10);
    descr.SetPath("/MyRoot/dst");
    auto* column = descr.AddColumns();
    column->SetName("key");
    column->SetId(1);
    column->SetTypeId(NScheme::NTypeIds::Uint64);
    if (config == EDstConfig::Plain) {
        descr.MutablePartitionConfig()->AddColumnFamilies()->SetId(1);
    } else if (config == EDstConfig::Patched) {
        auto* family = descr.MutablePartitionConfig()->AddColumnFamilies();
        family->SetId(1);
        family->SetRoom(5);
    }
    descr.SetPartitionRangeBegin(dstRange.GetKeyRangeBegin());
    descr.SetPartitionRangeEnd(dstRange.GetKeyRangeEnd());
    descr.SetPartitionRangeBeginIsInclusive(true);
    descr.SetPartitionRangeEndIsInclusive(false);
    descr.SetTableSchemaVersion(7);
    return descr;
}

// The fabricated table info whose description cache feeds the builder's
// common-schema fill. `patchedShardIdx` (when set) installs a per-shard
// storage patch: family 1 rewritten to room 5.
static TTableInfo::TPtr MakeDstTableInfo(EDstConfig cacheConfig, const TShardIdx* patchedShardIdx) {
    auto info = MakeIntrusive<TTableInfo>();
    auto& cache = info->TableDescription;
    cache.SetName("dst");
    cache.SetId_Deprecated(10);
    cache.MutablePathId()->SetOwnerId(1);
    cache.MutablePathId()->SetLocalId(10);
    cache.SetPath("/MyRoot/dst");
    auto* column = cache.AddColumns();
    column->SetName("key");
    column->SetId(1);
    column->SetTypeId(NScheme::NTypeIds::Uint64);
    if (cacheConfig != EDstConfig::None) {
        cache.MutablePartitionConfig()->AddColumnFamilies()->SetId(1);
    }
    if (patchedShardIdx) {
        auto& patch = info->PerShardPartitionConfig[*patchedShardIdx];
        auto* family = patch.AddColumnFamilies();
        family->SetId(1);
        family->SetRoom(5);
    }
    return info;
}

// Reference implementation: the pre-optimization TConfigureParts::ProgressState
// - a per-dst event with the envelope, a description holding all source ranges
// plus the dst's own range, and the CreateTable description.
static TString RefMakeDstEvent(
    ui64 operationCookie,
    ui64 schemeshardTabletId,
    ui64 subDomainPathId,
    const TSplitMergeDescription& full,
    const TKeyRangeToTablet& dstRange,
    const NKikimrSchemeOp::TTableDescription& createTable,
    const NKikimrSubDomains::TProcessingParams& processingParams)
{
    NKikimrTxDataShard::TEvInitSplitMergeDestination event;
    event.SetOperationCookie(operationCookie);
    event.SetSchemeshardTabletId(schemeshardTabletId);
    event.SetSubDomainPathId(subDomainPathId);
    event.MutableProcessingParams()->CopyFrom(processingParams);
    auto* desc = event.MutableSplitDescription();
    desc->MutableSourceRanges()->CopyFrom(full.GetSourceRanges());
    *desc->AddDestinationRanges() = dstRange;
    *event.MutableCreateTable() = createTable;
    return event.SerializeAsString();
}

// The dst event carries no non-canonical hazard beyond the split description:
// the staged wire is a non-canonical form (field 3 split across two message
// occurrences), so canonical re-serialization of the parsed message is the
// equality oracle.
static void AssertDstEventEquivalent(const TPipeMessageFragments& actual, const TString& refWire) {
    NKikimrTxDataShard::TEvInitSplitMergeDestination refEvent;
    UNIT_ASSERT(refEvent.ParseFromString(refWire));
    const TString refCanonical = refEvent.SerializeAsString();

    auto checkParsed = [&](const NKikimrTxDataShard::TEvInitSplitMergeDestination& event) {
        NKikimrTxDataShard::TEvInitSplitMergeDestination canonical = event;
        UNIT_ASSERT_VALUES_EQUAL(canonical.SerializeAsString(), refCanonical);
    };

    // Plain chain: the fragments back to back in one buffer.
    {
        NKikimrTxDataShard::TEvInitSplitMergeDestination event;
        UNIT_ASSERT(event.ParseFromString(ChainFragments(actual)));
        checkParsed(event);
    }

    // Production chunking: materialize via TPreSerializedMessage and decode
    // through the zero-copy stream.
    {
        TOperation::TPreSerializedMessage msg(
            TEvDataShard::TEvInitSplitMergeDestination::EventType,
            TPipeMessageFragments(actual),
            TOperationId(TTxId(42), 0)
        );
        auto materialized = msg.Materialize();
        UNIT_ASSERT_VALUES_EQUAL(ReadChunks(materialized->GetBeginIter()), ChainFragments(actual));
        NKikimrTxDataShard::TEvInitSplitMergeDestination event;
        TRopeStream stream(materialized->GetBeginIter(), materialized->GetSize());
        UNIT_ASSERT(event.ParseFromZeroCopyStream(&stream));
        checkParsed(event);
    }

    // Small-chunk stress: re-chunk the wire into 3-byte pieces.
    {
        const TString wire = ChainFragments(actual);
        TRope rope;
        for (size_t j = 0; j < wire.size(); j += 3) {
            rope.Insert(rope.End(), TRope(TRcBuf(TString(wire.substr(j, 3)))));
        }
        NActors::TEventSerializedData chunked(std::move(rope), NActors::TEventSerializationInfo{});
        UNIT_ASSERT_VALUES_EQUAL(ReadChunks(chunked.GetBeginIter()), wire);
        NKikimrTxDataShard::TEvInitSplitMergeDestination event;
        TRopeStream stream(chunked.GetBeginIter(), chunked.GetSize());
        UNIT_ASSERT(event.ParseFromZeroCopyStream(&stream));
        checkParsed(event);
    }
}

Y_UNIT_TEST_SUITE(TSplitMergeSrcProposals) {

    // Whole-message equivalence against the old full-copy events, over the
    // shapes schemeshard can produce: merges (the O(N^2) incident shape),
    // splits and one-to-one ops.
    Y_UNIT_TEST(EquivalenceWithFullCopyReference) {
        const TVector<std::pair<ui32, ui32>> shapes = {
            {2, 1}, // minimal merge
            {4, 1},
            {84, 1}, // the incident sample op
            {256, 1},
            {1, 1}, // one-to-one
            {1, 2}, // minimal split
            {1, 64}, // wide split
        };
        for (auto [numSources, numDestinations] : shapes) {
            const TFixture fixture = MakeFixture(numSources, numDestinations);
            const ui64 operationCookie = 4242;
            const TStagedRound round = StageRound(operationCookie, fixture);

            UNIT_ASSERT_VALUES_EQUAL(round.SrcMessages.size(), numSources);
            for (ui32 i = 0; i < numSources; ++i) {
                AssertSrcEventEquivalent(
                    round.SrcMessages[i],
                    RefMakeSrcEvent(operationCookie, fixture.FullDescription, fixture.SrcTabletIds[i]),
                    fixture.SrcTabletIds[i],
                    fixture
                );
            }
        }
    }

    // The memory claim: for a merge of N sources the staged round's wire bytes
    // must collapse from O(N^2) to O(N), with the shared common part counted
    // once.
    Y_UNIT_TEST(WireBytesCollapseFromQuadraticToLinear) {
        const ui64 operationCookie = 4242;

        for (ui32 numSources : {1u, 16u, 64u, 256u, 1024u}) {
            const TFixture fixture = MakeFixture(numSources, /*numDestinations=*/1);
            const TStagedRound round = StageRound(operationCookie, fixture);

            const size_t commonBytes = round.CommonPart.GetSize();
            UNIT_ASSERT(commonBytes > 0);

            // Per-message bytes are O(1) in N: the shared common part plus the
            // shard's own range delta.
            const size_t totalWireBytes = round.TotalWireBytes();
            UNIT_ASSERT_LE(totalWireBytes, numSources * (commonBytes + 1024));
            UNIT_ASSERT_GT(totalWireBytes, numSources * commonBytes);

            // Unique bytes grow by ~one small delta per source, not by a full
            // description copy per source.
            const size_t uniqueWireBytes = round.UniqueWireBytes();
            UNIT_ASSERT_LE(uniqueWireBytes, commonBytes + numSources * 1024);
            UNIT_ASSERT_GT(uniqueWireBytes, commonBytes + numSources * 32);

            // The old form for comparison: N events x the full description
            // (N+1 ranges each). For every non-trivial merge the staged form
            // must be a small fraction of it (for a single-source op the two
            // forms are near-identical).
            size_t refTotalBytes = 0;
            for (TTabletId srcTabletId : fixture.SrcTabletIds) {
                refTotalBytes += RefMakeSrcEvent(operationCookie, fixture.FullDescription, srcTabletId).size();
            }
            if (numSources >= 16) {
                UNIT_ASSERT_GT(refTotalBytes, uniqueWireBytes);
                UNIT_ASSERT_LT(uniqueWireBytes, refTotalBytes / 4);
            }
        }
    }

    // Whole-message equivalence for the per-dst events against the old
    // full-copy form, over the shapes schemeshard can produce.
    Y_UNIT_TEST(DstEquivalenceWithFullCopyReference) {
        const TVector<std::pair<ui32, ui32>> shapes = {
            {4, 1}, // merge: one dst event
            {1, 1}, // one-to-one
            {1, 2}, // minimal split
            {1, 64}, // wide split
        };
        const ui64 operationCookie = 4242;
        const ui64 schemeshardTabletId = 72075186224047897ull;
        const ui64 subDomainPathId = 7;

        NKikimrSubDomains::TProcessingParams processingParams;
        processingParams.SetHive(777);

        // Table variants: plain cache config; per-shard storage patch on the
        // second dst (only it must receive the patched family); configless
        // cache (no dst may carry a config). The HNSW/children enrichments
        // are skipped (null) - they are covered by the copy-table ut.
        struct TVariant {
            const char* Name;
            EDstConfig CacheConfig;
            bool PatchSecondDst;
        };
        const TVector<TVariant> variants = {
            {"plain cache config", EDstConfig::Plain, false},
            {"per-shard patch on dst[1]", EDstConfig::Plain, true},
            {"configless cache", EDstConfig::None, false},
        };

        for (const auto& variant : variants) {
            for (auto [numSources, numDestinations] : shapes) {
                const TFixture fixture = MakeFixture(numSources, numDestinations);

                TShardIdx patchedShardIdx;
                const TShardIdx* patchedShardIdxPtr = nullptr;
                if (variant.PatchSecondDst && numDestinations > 1) {
                    patchedShardIdx = TShardIdx(schemeshardTabletId, numSources + 1);
                    patchedShardIdxPtr = &patchedShardIdx;
                }
                auto tableInfo = MakeDstTableInfo(variant.CacheConfig, patchedShardIdxPtr);

                auto proposals = NSplitMerge::BuildDstTEvInitSplitMergeDestinationProposals(
                    operationCookie,
                    schemeshardTabletId,
                    subDomainPathId,
                    processingParams,
                    *tableInfo,
                    /*descriptionPatch=*/nullptr,
                    /*childrenTemplate=*/nullptr,
                    /*path=*/TString(),
                    /*name=*/"dst",
                    TPathId(1, 10),
                    /*alterVersion=*/7,
                    fixture.FullDescription
                );
                UNIT_ASSERT(proposals.size() == numDestinations);

                for (ui32 i = 0; i < numDestinations; ++i) {
                    const TTabletId dstTabletId = fixture.DstTabletIds[i];

                    // Routing: the proposal must be bound to the shard its
                    // range describes.
                    UNIT_ASSERT_VALUES_EQUAL(ui64(proposals[i].TabletId), ui64(dstTabletId));
                    UNIT_ASSERT(proposals[i].ShardIdx == TShardIdx(schemeshardTabletId, numSources + i));
                    // Sharing: every message references the same common buffer.
                    UNIT_ASSERT_C(
                        proposals[i].Fragments.Items[0].GetData()
                            == proposals[0].Fragments.Items[0].GetData(),
                        "the common part must be one shared buffer, not a per-message copy"
                    );

                    // The config the old full-copy form carried for this dst:
                    // the per-shard patch applies to its own shard only.
                    const EDstConfig dstConfig = (variant.PatchSecondDst && i == 1)
                        ? EDstConfig::Patched
                        : variant.CacheConfig;
                    const auto fullCreateTable = MakeDstCreateTable(
                        fixture.DestinationRange(dstTabletId),
                        dstConfig
                    );

                    AssertDstEventEquivalent(
                        proposals[i].Fragments,
                        RefMakeDstEvent(
                            operationCookie,
                            schemeshardTabletId,
                            subDomainPathId,
                            fixture.FullDescription,
                            fixture.DestinationRange(dstTabletId),
                            fullCreateTable,
                            processingParams)
                    );
                }
            }
        }
    }

    // The dst staging shares the envelope, the source ranges and the CreateTable
    // schema across the dst events of a round: for a wide split (M dst events)
    // the staged wire must be smaller than the old full-copy form.
    Y_UNIT_TEST(DstWireBytesSharedAcrossDestinations) {
        const ui32 numSources = 1;
        const ui32 numDestinations = 64;
        const ui64 operationCookie = 4242;
        const TFixture fixture = MakeFixture(numSources, numDestinations);

        auto tableInfo = MakeDstTableInfo(EDstConfig::Plain, nullptr);

        auto proposals = NSplitMerge::BuildDstTEvInitSplitMergeDestinationProposals(
            operationCookie,
            /*schemeshardTabletId=*/1,
            /*subDomainPathId=*/1,
            NKikimrSubDomains::TProcessingParams(),
            *tableInfo,
            /*descriptionPatch=*/nullptr,
            /*childrenTemplate=*/nullptr,
            /*path=*/TString(),
            /*name=*/"dst",
            TPathId(1, 10),
            /*alterVersion=*/7,
            fixture.FullDescription
        );
        UNIT_ASSERT(proposals.size() == numDestinations);

        size_t totalStagedBytes = 0;
        size_t refTotalBytes = 0;
        // The shared common part is one refcounted buffer: dedup by buffer
        // identity, so un-sharing (a per-message copy) would fail this test.
        THashSet<size_t> seen;
        for (ui32 i = 0; i < numDestinations; ++i) {
            const TTabletId dstTabletId = fixture.DstTabletIds[i];
            const auto fullCreateTable = MakeDstCreateTable(
                fixture.DestinationRange(dstTabletId),
                EDstConfig::Plain
            );
            for (const auto& fragment : proposals[i].Fragments.Items) {
                if (seen.insert(reinterpret_cast<size_t>(fragment.GetData())).second) {
                    totalStagedBytes += fragment.GetSize();
                }
            }
            refTotalBytes += RefMakeDstEvent(
                operationCookie,
                1,
                1,
                fixture.FullDescription,
                fixture.DestinationRange(dstTabletId),
                fullCreateTable,
                NKikimrSubDomains::TProcessingParams()
            ).size();
        }

        UNIT_ASSERT_LT(totalStagedBytes, refTotalBytes);
    }

}

}
