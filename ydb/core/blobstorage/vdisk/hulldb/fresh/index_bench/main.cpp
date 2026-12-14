#include <ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>

#include <util/stream/output.h>
#include <util/string/cast.h>

#include <algorithm>
#include <chrono>

namespace NKikimr {
namespace {

using TIndex = TFreshIndex<TKeyLogoBlob, TMemRecLogoBlob>;
using TClock = std::chrono::steady_clock;

constexpr ui32 Tablets = 16;
constexpr ui32 Channels = 4;
constexpr ui32 Streams = Tablets * Channels;
constexpr ui32 Prefill = 131'072;
constexpr ui32 Writes = 65'536;
constexpr ui32 LateInterval = 97;

TVector<TIndex::TIdxKey> MakeTrace(ui32 start, ui32 count, bool lateWrites) {
    TVector<TIndex::TIdxKey> trace;
    trace.reserve(count);
    for (ui32 i = start; i < start + count; ++i) {
        const ui32 stream = i % Streams;
        const ui32 step = lateWrites && (i - start + 1) % LateInterval == 0
            ? 1 + (i - start) / LateInterval % (Prefill / Streams)
            : 1 + i / Streams;
        const TKeyLogoBlob key(TLogoBlobID(1 + stream / Channels, 1, step, stream % Channels, 1, 0));
        trace.emplace_back(i + 1, key, TMemRecLogoBlob());
    }
    return trace;
}

ui64 Nanoseconds(TClock::duration duration) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(duration).count();
}

struct TIndexCounters {
    size_t PageRequests = 0;
    size_t LeafCopies = 0;
    size_t LeafRecordsCopied = 0;
    size_t BackingBytes = 0;
    i64 ChargedBytes = 0;

    static TIndexCounters Read(const TIndex& index, const TVDiskContext& vctx) {
        return {index.GetPageRequests(), index.GetLeafCopies(), index.GetLeafRecordsCopied(),
            index.GetAllocatorBytes(), vctx.FreshIndex.GetCounter()->Val()};
    }

    void AddDelta(const TIndexCounters& start, const TIndexCounters& end) {
        PageRequests += end.PageRequests - start.PageRequests;
        LeafCopies += end.LeafCopies - start.LeafCopies;
        LeafRecordsCopied += end.LeafRecordsCopied - start.LeafRecordsCopied;
        BackingBytes += end.BackingBytes - start.BackingBytes;
        ChargedBytes += end.ChargedBytes - start.ChargedBytes;
    }
};

struct TWriteSamples {
    TVector<ui64> Latencies;
    TIndexCounters Counters;

    void Record(TIndex& index, const TVDiskContext& vctx, const TIndex::TIdxKey* begin, const TIndex::TIdxKey* end) {
        const auto start = TIndexCounters::Read(index, vctx);
        for (auto it = begin; it != end; ++it) {
            const auto time = TClock::now();
            const bool inserted = index.Insert(*it);
            const auto elapsed = Nanoseconds(TClock::now() - time);
            Y_ABORT_UNLESS(inserted);
            Latencies.push_back(elapsed);
        }
        Counters.AddDelta(start, TIndexCounters::Read(index, vctx));
    }

    void Print(const char* phase) {
        std::sort(Latencies.begin(), Latencies.end());
        const auto percentile = [&](size_t perMille) {
            return Latencies[(Latencies.size() * perMille + 999) / 1000 - 1];
        };
        // A non-splitting leaf copy requests exactly one page.
        const auto splitPageRequests = Counters.PageRequests - Counters.LeafCopies;
        Cout << phase << ',' << Latencies.size() << ',' << percentile(500) << ',' << percentile(990)
            << ',' << percentile(999) << ',' << splitPageRequests << ',' << Counters.LeafCopies
            << ',' << Counters.LeafRecordsCopied << ',' << Counters.BackingBytes << ',' << Counters.ChargedBytes;
    }
};

void Benchmark(size_t repeats) {
    TTestContexts contexts;
    const auto vctx = contexts.GetVCtx();
    const auto prefill = MakeTrace(0, Prefill, false);

    Cout << "# tablets=" << Tablets << " channels=" << Channels << " prefill=" << Prefill << " writes=" << Writes
        << " repeats=" << repeats << " late_interval=" << LateInterval << Endl;
    Cout << "backend,trace,held_snapshots,phase,samples,p50_ns,p99_ns,p999_ns,split_rollover_page_requests,leaf_copies,"
        "leaf_records_copied,backing_growth_bytes,charged_growth_bytes,visible_scan_records,scan_ns" << Endl;
    for (const bool lateWrites : {false, true}) {
        const char* trace = lateWrites ? "late" : "increasing";
        const auto writes = MakeTrace(Prefill, Writes, lateWrites);
        for (const bool holdSnapshot : {false, true}) {
            for (const bool enableBTree : {false, true}) {
                TWriteSamples first;
                first.Latencies.reserve(repeats * Streams);
                TWriteSamples subsequent;
                subsequent.Latencies.reserve(repeats * (Writes - Streams));
                const char* backend = nullptr;
                ui64 scanNs = 0;
                size_t visible = 0;
                for (size_t run = 0; run < repeats; ++run) {
                    TIndex index(vctx, enableBTree);
                    backend = index.GetBackendName();
                    for (const auto& record : prefill) {
                        Y_ABORT_UNLESS(index.Insert(record));
                    }
                    auto access = holdSnapshot ? index.SafeAccess() : TIndex::TSafeAccess{};
                    first.Record(index, *vctx, writes.data(), writes.data() + Streams);
                    subsequent.Record(index, *vctx, writes.data() + Streams, writes.data() + writes.size());
                    Y_ABORT_UNLESS(index.GetSize() == Prefill + Writes);

                    TIndex::TIterator it(&index, holdSnapshot ? access : index.SafeAccess());
                    const auto scanStart = TClock::now();
                    size_t count = 0;
                    it.Visit([&](auto& cursor) {
                        for (cursor.SeekToFirst(); cursor.Valid(); cursor.Next()) {
                            count += cursor.GetLsn() <= Prefill;
                        }
                    });
                    scanNs += Nanoseconds(TClock::now() - scanStart);
                    Y_ABORT_UNLESS(count == Prefill);
                    visible += count;
                }
                for (auto [phase, samples] : {std::pair{"first", &first}, std::pair{"subsequent", &subsequent}}) {
                    Cout << backend << ',' << trace << ',' << holdSnapshot << ',';
                    samples->Print(phase);
                    if (samples == &first) {
                        Cout << ",," << Endl;
                    } else {
                        Cout << ',' << visible << ',' << scanNs << Endl;
                    }
                }
            }
        }
    }
}

} // namespace
} // namespace NKikimr

int main(int argc, char** argv) {
    if (argc > 2) {
        Cerr << "Usage: " << argv[0] << " [repeats]" << Endl;
        return 2;
    }
    const size_t repeats = argc == 2 ? FromString<size_t>(argv[1]) : 16;
    if (!repeats) {
        Cerr << "repeats must be positive" << Endl;
        return 2;
    }
    NKikimr::Benchmark(repeats);
}
