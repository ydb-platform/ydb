#include <benchmark/benchmark.h>

#include <ydb/core/tablet_flat/flat_executor_tx_env.h>
#include <ydb/core/tablet_flat/flat_page_conf.h>
#include <ydb/core/tablet_flat/flat_part_iter.h>
#include <ydb/core/tablet_flat/flat_part_store.h>
#include <ydb/core/tablet_flat/flat_sausage_packet.h>
#include <ydb/core/tablet_flat/flat_sausage_record.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>

#include <algorithm>
#include <numeric>
#include <random>
#include <vector>

namespace NKikimr::NTabletFlatExecutor {
namespace {

using namespace NTable;

constexpr ui32 DataPages = 65'536;
constexpr ui32 SparseDataPages = 4'096;
constexpr ui32 RangePages = 4;
constexpr ui32 ScanPages = 512;
constexpr ui32 SparseStride = DataPages / (SparseDataPages / ScanPages);

class TBenchmarkTransaction final : public ITransaction {
    bool Execute(TTransactionContext&, const NActors::TActorContext&) override {
        return true;
    }

    void Complete(const NActors::TActorContext&) override {}
};

class TBenchmarkPageCollection final : public NPageCollection::IPageCollection {
public:
    TBenchmarkPageCollection(const NTest::TStore& store, ui32 slot, TLogoBlobID label)
        : Store(store)
        , Slot(slot)
        , Id(label)
    {}

    const TLogoBlobID& Label() const noexcept override {
        return Id;
    }

    ui32 Total() const noexcept override {
        return Store.PageCollectionPagesCount(Slot);
    }

    NPageCollection::TInfo Page(ui32 pageId) const override {
        return { Store.GetPageSize(Slot, pageId), ui32(Store.GetPageType(Slot, pageId)) };
    }

    size_t BackingSize() const noexcept override {
        return Store.PageCollectionBytes(Slot);
    }

    NPageCollection::TBorder Bounds(ui32) const override {
        Y_ABORT("Unexpected Bounds call");
    }

    NPageCollection::TGlobId Glob(ui32) const override {
        Y_ABORT("Unexpected Glob call");
    }

    bool Verify(ui32, TArrayRef<const char>) const override {
        Y_ABORT("Unexpected Verify call");
    }

    NPageCollection::TBorder Bounds(const NPage::TPageLocation&) const override {
        Y_ABORT("Unexpected Bounds call");
    }

    bool Verify(const NPage::TPageLocation&, TArrayRef<const char>) const override {
        Y_ABORT("Unexpected Verify call");
    }

    ui64 GetMetadataMemoryUsage() const noexcept override {
        return sizeof(*this);
    }

    NPage::TPageLocation GetLocation(ui32 pageId) const override {
        return Store.GetPageLocation(Slot, pageId);
    }

private:
    const NTest::TStore& Store;
    const ui32 Slot;
    const TLogoBlobID Id;
};

class TBenchmarkPage final : public TSharedPageHandle {
public:
    explicit TBenchmarkPage(TSharedData data) {
        Initialize(std::move(data));
    }
};

struct TSourcePage {
    ui32 Id;
    NPage::EPage Type;
    const TSharedData* Body;
};

bool IsCachedDataRow(ui32 row, bool sparse) {
    return !sparse || row % SparseStride < ScanPages;
}

TVector<TVector<TSourcePage>> CollectPages(const NTest::TPartStore& source, bool v2, bool sparse) {
    TVector<TVector<TSourcePage>> slots(source.PageColls.size());
    const auto indexType = v2 ? NPage::EPage::BTreeIndexV2 : NPage::EPage::BTreeIndex;
    ui32 dataPages = 0;
    ui32 indexPages = 0;
    for (ui32 slot = 0; slot < slots.size(); ++slot) {
        const ui32 count = source.Store->PageCollectionPagesCount(slot);
        for (ui32 id = 0; id < count; ++id) {
            const auto type = source.Store->GetPageType(slot, id);
            if (type == NPage::EPage::DataPage) {
                if (!IsCachedDataRow(dataPages++, sparse)) {
                    continue;
                }
            } else if (type == indexType) {
                ++indexPages;
            } else {
                continue;
            }
            const auto* body = source.Store->GetPage(slot, id);
            Y_ENSURE(body && body->size() == source.Store->GetPageSize(slot, id));
            slots[slot].push_back({ id, type, body });
        }
    }
    Y_ENSURE(dataPages == DataPages && indexPages > 0);
    return slots;
}

TVector<TSharedData> BuildCollectionMetadata(const NTest::TPartStore& source, ui32 slotCount) {
    TVector<TSharedData> result(slotCount);
    for (ui32 slot = 0; slot < slotCount; ++slot) {
        NPageCollection::TRecord record(0);
        ui64 totalBytes = 0;
        const auto count = source.Store->PageCollectionPagesCount(slot);
        for (ui32 pageId = 0; pageId < count; ++pageId) {
            const auto* body = source.Store->GetPage(slot, pageId);
            Y_ENSURE(body);
            const auto type = source.Store->GetPageType(slot, pageId);
            Y_ENSURE(record.Push(ui32(type), *body) == pageId);
            totalBytes += body->size();
        }
        Y_ENSURE(totalBytes <= TLogoBlobID::MaxBlobSize);
        if (totalBytes) {
            record.Push(TLogoBlobID(1, 1, 1, 1, totalBytes, slot));
        }
        result[slot] = record.Finish();
    }
    return result;
}

THolder<TPrivatePartStore> MakePart(
    const NTest::TPartStore& source,
    const TVector<TVector<TSourcePage>>& slots,
    TConstArrayRef<TSharedData> metadata,
    TPrivatePageCache& cache,
    const TIntrusivePtr<TSharedPageGCList>& gcList,
    ui32 partId) {
    TPart::TParams params{
        .Epoch = source.Epoch,
        .Scheme = source.Scheme,
        .IndexPages = source.IndexPages,
        .Blobs = source.Blobs,
        .ByKeyPrefixes = source.ByKeyPrefixes,
        .Large = source.Large,
        .Small = source.Small,
        .IndexesRawSize = source.IndexesRawSize,
        .MinRowVersion = source.MinRowVersion,
        .MaxRowVersion = source.MaxRowVersion,
        .GarbageStats = source.GarbageStats,
        .TxIdStats = source.TxIdStats,
        .Layout = source.Slots.GetLayout(),
    };
    auto part = MakeHolder<TPrivatePartStore>(
        TLogoBlobID(1, 1, partId, 1, 0, 0), std::move(params), source.Stat);
    for (ui32 slot = 0; slot < slots.size(); ++slot) {
        TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor;
        if (metadata) {
            auto raw = TSharedData::Copy(metadata[slot].data(), metadata[slot].size());
            const TLogoBlobID label(1, 1, partId, 1, raw.size(), slot);
            descriptor = MakeIntrusiveConst<NPageCollection::TPageCollection>(
                NPageCollection::TLargeGlobId(0, label), std::move(raw));
        } else {
            descriptor = MakeIntrusiveConst<TBenchmarkPageCollection>(
                *source.Store, slot, TLogoBlobID(1, 1, partId, 1, 0, slot));
        }
        auto collection = MakeIntrusive<TPrivatePageCache::TPageCollection>(descriptor);
        cache.AddPageCollection(collection);
        for (const auto& page : slots[slot]) {
            auto handle = MakeIntrusive<TBenchmarkPage>(
                TSharedData::Copy(page.Body->data(), page.Body->size()));
            const auto location = descriptor->GetLocation(page.Id);
            const auto ref = TSharedPageRef::MakeUsed(std::move(handle), gcList, page.Type);
            cache.AddPage(location.Offset, location.Size, ref, collection.Get());
        }
        part->PageCollections.push_back(std::move(collection));
    }
    return part;
}

template <ui32 PageCount>
TRowId ReadRange(
    const TPrivatePartStore& part,
    TPageCollectionReadEnv& env,
    const TKeyCellDefaults* keyDefaults,
    ui32 firstRow) {
    TPartGroupKeyIter iter(&part, &env, {});
    const auto key = TCell::Make(firstRow);
    if (iter.Seek({ &key, 1 }, ESeek::Lower, part.Scheme->Groups[0], keyDefaults) != EReady::Data) {
        return Max<TRowId>();
    }
    for (ui32 row = 1; row < PageCount; ++row) {
        if (iter.Next() != EReady::Data) {
            return Max<TRowId>();
        }
    }
    return iter.GetRowId();
}

template <ui32 PageCount>
void MeasureBTreeReads(benchmark::State& state, bool v2) {
    const ui32 partCount = state.range(0);
    const ui32 cachedData = state.range(1);
    const bool sparse = cachedData == SparseDataPages;
    Y_ENSURE(sparse || cachedData == DataPages);
    NTest::TLayoutCook layout;
    layout.Col(0, 0, NScheme::NTypeIds::Uint32).Key({ 0 });
    const auto scheme = layout.RowScheme();
    NPage::TConf conf;
    conf.Group(0).PageRows = 1;
    conf.WriteBTreeIndexV1 = !v2;
    conf.WriteBTreeIndexV2 = v2;
    conf.WriteFlatIndex = false;
    NTest::TPartCook cook(layout, conf);
    for (ui32 key = 0; key < DataPages; ++key) {
        cook.AddN(key);
    }
    const auto source = cook.Finish().Lone();
    const auto slots = CollectPages(*source, v2, sparse);
    // V1 resolves page IDs through production metadata. The V2 tree carries locations inline.
    const auto metadata =
        v2 ? TVector<TSharedData>() : BuildCollectionMetadata(*source, slots.size());

    TPrivatePageCache cache;
    const auto gcList = MakeIntrusive<TSharedPageGCList>();
    std::vector<THolder<TPrivatePartStore>> parts;
    parts.reserve(partCount);
    for (ui32 part = 0; part < partCount; ++part) {
        parts.push_back(MakePart(*source, slots, metadata, cache, gcList, part + 1));
    }

    TPrivateSeat seat(1, TAutoPtr<ITransaction>(new TBenchmarkTransaction));
    TPageCollectionReadEnv env(cache, seat);
    const auto* keyDefaults = scheme->Keys.Get();
    std::vector<ui32> rows;
    rows.reserve(cachedData / PageCount);
    for (ui32 row = 0; row < DataPages; row += PageCount) {
        if (IsCachedDataRow(row, sparse)) {
            rows.push_back(row);
        }
    }
    Y_ENSURE(rows.size() == cachedData / PageCount);
    for (const auto& part : parts) {
        for (ui32 row : { rows.front(), rows.back() }) {
            Y_ENSURE(ReadRange<PageCount>(*part, env, keyDefaults, row) == row + PageCount - 1);
            seat.ClearPins();
        }
    }
    Y_ENSURE(env.GetStats().ToLoadPages == 0);

    std::vector<ui32> trace(partCount * rows.size());
    std::iota(trace.begin(), trace.end(), 0);
    std::mt19937 random(42);
    std::shuffle(trace.begin(), trace.end(), random);
    constexpr ui32 IterationsPerRange = PageCount == ScanPages ? ScanPages : 1;
    bool invalidRange = false;
    while (state.KeepRunningBatch(trace.size() * IterationsPerRange)) {
        for (ui32 ordinal : trace) {
            const auto& part = *parts[ordinal / rows.size()];
            const auto row = rows[ordinal % rows.size()];
            invalidRange |=
                ReadRange<PageCount>(part, env, keyDefaults, row) != row + PageCount - 1;
            seat.ClearPins();
        }
    }
    Y_ENSURE(!invalidRange && env.GetStats().ToLoadPages == 0);
    state.counters["live_data_pages"] = ui64(partCount) * cachedData;
    state.counters["btree_levels"] = source->IndexPages.GetBTree({}).LevelCount();
}

void CacheBTreeV1RangeStart(benchmark::State& state) {
    MeasureBTreeReads<RangePages>(state, false);
}

void CacheBTreeV1Scan(benchmark::State& state) {
    MeasureBTreeReads<ScanPages>(state, false);
}

const auto Cases = [](auto* registration) {
    registration->ArgsProduct({ { 1, 16, 256 }, { SparseDataPages, DataPages } })
        ->ArgNames({ "collections", "cached_data_pages" });
};

BENCHMARK(CacheBTreeV1RangeStart)->Apply(Cases);
BENCHMARK(CacheBTreeV1Scan)->Apply(Cases);

void CacheBTreeV2RangeStart(benchmark::State& state) {
    MeasureBTreeReads<RangePages>(state, true);
}

void CacheBTreeV2Scan(benchmark::State& state) {
    MeasureBTreeReads<ScanPages>(state, true);
}

BENCHMARK(CacheBTreeV2RangeStart)->Apply(Cases);
BENCHMARK(CacheBTreeV2Scan)->Apply(Cases);

} // namespace
} // namespace NKikimr::NTabletFlatExecutor
