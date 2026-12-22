#include <ydb/core/tx/schemeshard/schemeshard__operation_split_merge.h>
#include <ydb/core/tx/schemeshard/schemeshard__pipe_messages.h>

#include <ydb/core/mon_alloc/memory_info.h>
#include <ydb/core/mon_alloc/stats.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/library/actors/core/event_load.h>

#include <library/cpp/malloc/api/malloc.h>

#include <benchmark/benchmark.h>

#include <util/stream/output.h>
#include <util/string/builder.h>

#include <algorithm>
#include <chrono>
#include <vector>

using namespace NKikimr;
using namespace NKikimr::NSchemeShard;


namespace {

// Fabricating the incident shape without a live schemeshard.
//
// Incident (v26-3-1-31): a post-restore consolidation wave held ~80 GB in
// local tx, the dominant allocation being the per-src TEvSplit full-copy: a
// merge of N sources materialized N events x (N+1) TKeyRangeToTablet in one
// schemeshard tx - O(N^2) heap at ~200 B per element.
//
// Measured per one TTransferData round (one ProgressState execution over N
// src shards), staged vs old full-copy form:
// (a) building the round: the shared part plus all N staged src messages,
// (b) parked ("steady" - the resident bytes),
// (c) parked after materializing everything (the DoBindMsg form),
// (d) after teardown (sanity, expect ~0),
// plus gross vs unique fragment bytes: the shared common part must be counted
// once, which pins the sharing invariant without involving the allocator.
// For merges the unique bytes must collapse to ~one event's worth of common
// bytes plus one small owned delta per src, regardless of N.

constexpr ui64 OPERATION_COOKIE = 4242;
constexpr ui64 FIRST_SRC_TABLET_ID = 1000;
constexpr size_t KEY_BYTES = 100;
constexpr double MIB = 1024.0 * 1024.0;

static TString MakeKey(ui64 seed) {
    TString key = TStringBuilder() << "key-" << seed << "-";
    key.append(TString(KEY_BYTES - key.size(), 'a' + (seed % 26)));
    return key;
}

// The op's split/merge description as TSplitMerge::Propose fills it and
// TConfigureDestination enriches it: N filled source ranges and one
// destination range, all with tablet ids and non-trivial key bounds.
static NKikimrTxDataShard::TSplitMergeDescription MakeDescription(ui32 numSources) {
    NKikimrTxDataShard::TSplitMergeDescription descr;
    ui64 seed = 0;
    for (ui32 i = 0; i < numSources; ++i) {
        auto* range = descr.AddSourceRanges();
        range->SetShardIdx(i);
        range->SetTabletID(FIRST_SRC_TABLET_ID + i);
        range->SetKeyRangeBegin(MakeKey(seed++));
        range->SetKeyRangeEnd(MakeKey(seed++));
    }
    auto* dst = descr.AddDestinationRanges();
    dst->SetShardIdx(numSources);
    dst->SetTabletID(5'000'000);
    dst->SetKeyRangeBegin(descr.GetSourceRanges(0).GetKeyRangeBegin());
    dst->SetKeyRangeEnd(descr.GetSourceRanges(numSources - 1).GetKeyRangeEnd());
    return descr;
}

struct TRoundStat {
    i64 stage = 0;        // building the round: the shared part plus all N staged src messages
    i64 steady = 0;       // parked bytes: fragments not yet materialized
    i64 materialize = 0;  // parked bytes after materializing everything (DoBindMsg form)
    i64 teardown = 0;     // sanity: after dropping everything (expect ~0)

    ui64 grossFragmentBytes = 0;   // sum of fragment sizes over all messages (shared parts counted per message)
    ui64 uniqueFragmentBytes = 0;  // sum of distinct payload buffer sizes (shared parts counted once)

    i64 stageNs = 0;        // wall time of the staging work (the CPU cost of building the round)
    i64 materializeNs = 0;  // wall time of the DoBindMsg-form materialization (the CPU cost of the sends)
};

// One parked message in both parked forms: the staged fragment list
// (pre-materialization; production: TPreSerializedMessage::Deferred) and the
// composed TEventSerializedData (post-materialization; production: .Data).
struct TParkedMessage {
    TVector<TRcBuf> Fragments;
    TIntrusivePtr<NActors::TEventSerializedData> Data;
};

static void MaterializeInPlace(TParkedMessage& msg) {
    Y_ABORT_UNLESS(!msg.Data);
    Y_ABORT_UNLESS(!msg.Fragments.empty());

    TRope rope;
    for (const auto& fragment : msg.Fragments) {
        if (fragment.GetSize()) {
            rope.Insert(rope.End(), TRope(fragment));
        }
    }

    NActors::TEventSerializationInfo info;
    msg.Data = MakeIntrusive<NActors::TEventSerializedData>(std::move(rope), std::move(info));
    // Production resets the whole Deferred optional, freeing the fragment
    // vector storage - free it here too, or the retained handle capacity
    // pollutes the materialization delta.
    TVector<TRcBuf>().swap(msg.Fragments);
}

static TRoundStat DoStagedRound(const NKikimrTxDataShard::TSplitMergeDescription& descr) {
    TRoundStat stat;
    using TAllocPoint = NKikimr::IAllocState::TState;

    TVector<TParkedMessage> parked;
    parked.reserve(descr.SourceRangesSize());

    const TAllocPoint base = NKikimr::TAllocState::AllocState->Get();

    const auto stageStart = std::chrono::steady_clock::now();

    {
        auto proposals = NSplitMerge::BuildSrcTEvSplitProposals(
            OPERATION_COOKIE,
            descr
        );

        const TAllocPoint afterStage = NKikimr::TAllocState::AllocState->Get();
        stat.stage = i64(afterStage.AllocatedMemory) - i64(base.AllocatedMemory);
        stat.stageNs = i64(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - stageStart).count());

        for (auto& proposal : proposals) {
            TParkedMessage msg;
            msg.Fragments = std::move(proposal.Fragments.Items);
            parked.push_back(std::move(msg));
        }

        // Payload accounting over the staged fragment lists: shared buffers
        // (the common part) are counted once in the unique sum, keyed by
        // pointer identity, not content.
        THashSet<size_t> seen;
        for (const auto& msg : parked) {
            for (const TRcBuf& fragment : msg.Fragments) {
                stat.grossFragmentBytes += fragment.GetSize();
                if (seen.insert(reinterpret_cast<size_t>(fragment.GetData())).second) {
                    stat.uniqueFragmentBytes += fragment.GetSize();
                }
            }
        }
    }

    const TAllocPoint steady = NKikimr::TAllocState::AllocState->Get();
    stat.steady = i64(steady.AllocatedMemory) - i64(base.AllocatedMemory);

    // Production: TSideEffects::DoBindMsg materializes on the send.
    const auto materializeStart = std::chrono::steady_clock::now();
    for (auto& msg : parked) {
        MaterializeInPlace(msg);
    }

    const TAllocPoint afterMaterialize = NKikimr::TAllocState::AllocState->Get();
    stat.materialize = i64(afterMaterialize.AllocatedMemory) - i64(steady.AllocatedMemory);
    stat.materializeNs = i64(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - materializeStart).count());

    TVector<TParkedMessage>().swap(parked);
    const TAllocPoint afterTeardown = NKikimr::TAllocState::AllocState->Get();
    stat.teardown = i64(afterTeardown.AllocatedMemory) - i64(base.AllocatedMemory);

    return stat;
}

// The old form: every src event carries a full deep copy of the description.
// Phase-faithful to the old production flow: ProgressState parked the parsed
// events in `BindedMessages` (no wire yet), and `DoBindMsg` serialized each
// event into its wire form at send time, releasing the parsed holder as the
// wire appeared.
static TRoundStat DoFullCopyRound(const NKikimrTxDataShard::TSplitMergeDescription& descr) {
    TRoundStat stat;
    const auto stageStart = std::chrono::steady_clock::now();
    using TAllocPoint = NKikimr::IAllocState::TState;

    TVector<TParkedMessage> parked;
    parked.reserve(descr.SourceRangesSize());

    TVector<NKikimrTxDataShard::TEvSplit> holders;
    holders.reserve(descr.SourceRangesSize());

    const TAllocPoint base = NKikimr::TAllocState::AllocState->Get();
    {
        // ProgressState: parsed events queued in `BindedMessages`; the wire is
        // not built yet.
        for (ui32 i = 0; i < descr.SourceRangesSize(); ++i) {
            auto& event = holders.emplace_back();
            event.SetOperationCookie(OPERATION_COOKIE);
            event.MutableSplitDescription()->CopyFrom(descr);
        }

        const TAllocPoint afterStage = NKikimr::TAllocState::AllocState->Get();
        stat.stage = i64(afterStage.AllocatedMemory) - i64(base.AllocatedMemory);
        stat.stageNs = i64(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - stageStart).count());
    }

    const TAllocPoint steady = NKikimr::TAllocState::AllocState->Get();
    stat.steady = i64(steady.AllocatedMemory) - i64(base.AllocatedMemory);

    // Production: `DoBindMsg` serialized per message, parked the wire and
    // released the parsed holder — all within one `ApplyOnComplete` pass.
    const auto materializeStart = std::chrono::steady_clock::now();
    parked.resize(holders.size());
    for (size_t i = 0; i < parked.size(); ++i) {
        parked[i].Fragments.push_back(MakePipeMessageFragment(holders[i].SerializeAsString()));

        MaterializeInPlace(parked[i]);
        holders[i] = NKikimrTxDataShard::TEvSplit();
    }

    const TAllocPoint afterMaterialize = NKikimr::TAllocState::AllocState->Get();
    stat.materialize = i64(afterMaterialize.AllocatedMemory) - i64(steady.AllocatedMemory);
    stat.materializeNs = i64(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now() - materializeStart).count());

    // Byte accounting after the timers (the staged form counts untimed too):
    // the wire size is recovered from the materialized messages - the
    // fragments were consumed by MaterializeInPlace, and the old form shares
    // nothing across messages, so unique == gross.
    ui64 wireBytes = 0;
    for (const auto& msg : parked) {
        wireBytes += msg.Data->GetSize();
    }
    stat.grossFragmentBytes = wireBytes;
    stat.uniqueFragmentBytes = wireBytes;

    TVector<TParkedMessage>().swap(parked);
    TVector<NKikimrTxDataShard::TEvSplit>().swap(holders);
    const TAllocPoint afterTeardown = NKikimr::TAllocState::AllocState->Get();
    stat.teardown = i64(afterTeardown.AllocatedMemory) - i64(base.AllocatedMemory);

    return stat;
}

static double Median(TVector<i64>& values) {
    Y_ABORT_UNLESS(!values.empty());
    std::sort(values.begin(), values.end());
    return double(values[values.size() / 2]);
}

static double MedianU(TVector<ui64>& values) {
    Y_ABORT_UNLESS(!values.empty());
    std::sort(values.begin(), values.end());
    return double(values[values.size() / 2]);
}

static void BenchTransferDataSrcRound(::benchmark::State& state) {
    const ui32 numSources = ui32(state.range(0));

    NMalloc::MallocInfo().SetParam("FillMemoryOnAllocation", "false");

    const auto descr = MakeDescription(numSources);

    // Warm-up rounds, discarded.
    DoStagedRound(descr);
    DoFullCopyRound(descr);

    TVector<i64> stage, steady, materialize, teardown;
    TVector<ui64> gross, unique;
    TVector<i64> refStage, refSteady;
    TVector<ui64> refUnique;
    TVector<i64> stageNs, materializeNs, refStageNs, refMaterializeNs;

    for (auto _ : state) {
        Y_UNUSED(_);
        TRoundStat stat = DoStagedRound(descr);

        stage.push_back(stat.stage);
        steady.push_back(stat.steady);
        materialize.push_back(stat.materialize);
        teardown.push_back(stat.teardown);
        gross.push_back(stat.grossFragmentBytes);
        unique.push_back(stat.uniqueFragmentBytes);
        stageNs.push_back(stat.stageNs);
        materializeNs.push_back(stat.materializeNs);

        TRoundStat ref = DoFullCopyRound(descr);
        refStage.push_back(ref.stage);
        refSteady.push_back(ref.steady);
        refUnique.push_back(ref.uniqueFragmentBytes);
        refStageNs.push_back(ref.stageNs);
        refMaterializeNs.push_back(ref.materializeNs);
    }

    Cout << "== transfer-data src round: N=" << numSources << " (merge to 1 dst) ==\n";
    Cout << "  staged fragments:"
         << " stage=" << Median(stage) / MIB << " MiB"
         << " steady(parked)=" << Median(steady) / MIB << " MiB"
         << " materialize=" << Median(materialize) / MIB << " MiB"
         << " teardown=" << Median(teardown) / MIB << " MiB"
         << " gross=" << MedianU(gross) / MIB << " MiB"
         << " unique=" << MedianU(unique) / MIB << " MiB\n";
    Cout << "  per-src slope:"
         << " stage=" << Median(stage) / numSources << " B/src"
         << " steady=" << Median(steady) / numSources << " B/src\n";
    Cout << "  old full-copy form:"
         << " stage=" << Median(refStage) / MIB << " MiB"
         << " steady=" << Median(refSteady) / MIB << " MiB"
         << " unique=" << MedianU(refUnique) / MIB << " MiB\n";
    Cout << "  staged cpu:"
         << " stage=" << Median(stageNs) / 1e3 << " us"
         << " materialize=" << Median(materializeNs) / 1e3 << " us\n";
    Cout << "  old-form cpu:"
         << " stage=" << Median(refStageNs) / 1e3 << " us"
         << " materialize=" << Median(refMaterializeNs) / 1e3 << " us\n";
    Cout.Flush();
}

}

BENCHMARK(BenchTransferDataSrcRound)
    ->ArgNames({"srcs"})
    ->Args({1})
    ->Args({16})
    ->Args({84})    // the incident sample op
    ->Args({256})
    ->Args({1024})
    ->Args({4096}); // approaches the incident peak shape (N ~ 15k)
