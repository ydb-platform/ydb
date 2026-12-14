#include <ydb/core/tablet_flat/flat_executor_tx_env.h>
#include <ydb/core/tablet_flat/flat_part_iter.h>
#include <ydb/core/tablet_flat/flat_part_store.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/xrange.h>

namespace NKikimr::NTabletFlatExecutor {
namespace {

class TReadTransaction final : public ITransaction {
    bool Execute(TTransactionContext&, const NActors::TActorContext&) override {
        return true;
    }

    void Complete(const NActors::TActorContext&) override {}
};

class TReadPageCollection final : public NTable::NTest::TStorePageCollection {
public:
    TReadPageCollection(
            TIntrusiveConstPtr<NTable::NTest::TStore> store,
            ui32 room,
            TLogoBlobID label)
        : TStorePageCollection(std::move(store), room)
        , Id(label)
    {}

    const TLogoBlobID& Label() const noexcept override {
        return Id;
    }

    NTable::TPageLocation GetLocation(ui32 pageId) const override {
        ++LocationReads;
        return TStorePageCollection::GetLocation(pageId);
    }

    std::pair<NTable::TPageOffset, NTable::EPage> GetPageOffsetAndType(ui32 pageId) const override {
        ++OffsetReads;
        return TStorePageCollection::GetPageOffsetAndType(pageId);
    }

    NTable::TPageLocation CompleteLocation(
        ui32 pageId, NTable::TPageOffset offset, NTable::EPage type) const override
    {
        ++LocationCompletions;
        return TStorePageCollection::CompleteLocation(pageId, offset, type);
    }

    mutable size_t LocationReads = 0;
    mutable size_t OffsetReads = 0;
    mutable size_t LocationCompletions = 0;

private:
    const TLogoBlobID Id;
};

struct TReadFixture {
    explicit TReadFixture(bool secondGroup = false)
        : Seat(1, TAutoPtr<ITransaction>(new TReadTransaction))
        , Env(Cache, Seat)
    {
        NTable::NTest::TLayoutCook layout;
        layout.Col(0, 0, NScheme::NTypeIds::Uint32)
            .Col(secondGroup ? 1 : 0, 1, NScheme::NTypeIds::String)
            .Key({ 0 });
        NTable::NPage::TConf conf;
        conf.Group(0).PageRows = 4;
        if (secondGroup) {
            conf.Group(1).PageRows = 1;
        }
        conf.WriteFlatIndex = false;
        conf.WriteBTreeIndexV1 = true;
        conf.WriteBTreeIndexV2 = false;
        NTable::NTest::TPartCook cook(layout, conf);
        for (ui32 key : xrange(32)) {
            cook.AddN(key, TString(32, 'x'));
        }
        Source = cook.Finish().Lone();
        NTable::TPart::TParams params{
            .Epoch = Source->Epoch,
            .Scheme = Source->Scheme,
            .IndexPages = Source->IndexPages,
            .Blobs = Source->Blobs,
            .ByKeyPrefixes = Source->ByKeyPrefixes,
            .Large = Source->Large,
            .Small = Source->Small,
            .IndexesRawSize = Source->IndexesRawSize,
            .MinRowVersion = Source->MinRowVersion,
            .MaxRowVersion = Source->MaxRowVersion,
            .GarbageStats = Source->GarbageStats,
            .TxIdStats = Source->TxIdStats,
        };
        Part = MakeHolder<NTable::TPartStore>(Source->Label, std::move(params), Source->Stat);
        for (ui32 room : xrange(Source->Store->GetGroupCount())) {
            auto descriptor = MakeIntrusiveConst<TReadPageCollection>(
                Source->Store, room, TLogoBlobID(1, 1, 1, 1, 0, room));
            auto collection = MakeIntrusive<TPrivatePageCache::TPageCollection>(descriptor);
            Cache.AddPageCollection(collection);
            Part->PageCollections.push_back(std::move(collection));
        }
    }

    NTable::TPageId FirstDataPageId() const {
        for (ui32 id : xrange(Source->Store->PageCollectionPagesCount(0))) {
            if (Source->Store->GetPageType(0, id) == NTable::EPage::DataPage) {
                return id;
            }
        }
        Y_ABORT("Expected a data page in group 0");
    }

    void Load(ui32 room, NTable::TPageId pageId) {
        const auto location = Source->Store->GetPageLocation(room, pageId);
        auto body = TSharedPageRef::MakePrivate(*Source->Store->GetPage(room, pageId));
        Cache.AddPage(location.Offset, location.Size, body, Part->PageCollections[room].Get());
    }

    void CheckRequest(const TLogoBlobID& id, const NTable::TPageLocation& expected) {
        const auto requests = Env.ObtainToLoad();
        UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1);
        const auto& locations = requests.at(id);
        UNIT_ASSERT_VALUES_EQUAL(locations.size(), 1);
        const auto& location = locations.front();
        UNIT_ASSERT(location.Offset == expected.Offset);
        UNIT_ASSERT(location.Type == expected.Type);
        UNIT_ASSERT_VALUES_EQUAL(location.Size, expected.Size);
        UNIT_ASSERT_VALUES_EQUAL(location.Crc32, expected.Crc32);
    }

    TPrivatePageCache Cache;
    TSeat Seat;
    TIntrusiveConstPtr<NTable::NTest::TPartStore> Source;
    THolder<NTable::TPartStore> Part;
    TPageCollectionReadEnv Env;
};

} // namespace

Y_UNIT_TEST_SUITE(TLegacyPageReadEnv) {
    Y_UNIT_TEST(ClearPinsAllowsRepinningInTheSameEnvironment) {
        TReadFixture f;
        const auto pageId = f.FirstDataPageId();
        const auto location = f.Source->Store->GetPageLocation(0, pageId);
        const auto* bytes = f.Source->Store->GetPage(0, pageId)->data();
        f.Load(0, pageId);

        NTable::IPages& pages = f.Env;
        const auto* first = pages.TryGetPage(f.Part.Get(), location, {});
        UNIT_ASSERT(first && first->data() == bytes);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().NewlyPinnedPages, 1);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().NewlyPinnedBytes, location.Size);

        f.Seat.ClearPins();
        const auto* repinned = pages.TryGetPage(f.Part.Get(), location, {});
        UNIT_ASSERT(repinned && repinned->data() == bytes);
        UNIT_ASSERT_VALUES_EQUAL(repinned->size(), location.Size);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().NewlyPinnedPages, 2);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().NewlyPinnedBytes, 2 * location.Size);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().ToLoadPages, 0);
        UNIT_ASSERT(pages.TryGetPage(f.Part.Get(), location, {}) == repinned);
        UNIT_ASSERT(f.Env.ObtainToLoad().empty());
    }

    Y_UNIT_TEST(V1ReadsResolveFullLocationsOnlyOnMiss) {
        TReadFixture f;
        const auto& meta = f.Part->IndexPages.GetBTree({});
        UNIT_ASSERT(meta.HasRootV1());
        UNIT_ASSERT(!meta.HasRootV2());
        UNIT_ASSERT(meta.LevelCount() > 0);

        auto* collection = f.Part->PageCollections[0].Get();
        const auto& descriptor =
            *CheckedCast<const TReadPageCollection*>(collection->PageCollection.Get());
        auto checkReads = [&](size_t offsetReads, size_t completions) {
            UNIT_ASSERT_VALUES_EQUAL(descriptor.OffsetReads, offsetReads);
            UNIT_ASSERT_VALUES_EQUAL(descriptor.LocationCompletions, completions);
            UNIT_ASSERT_VALUES_EQUAL(descriptor.LocationReads, 0);
        };

        const auto& store = *f.Source->Store;
        const auto rootLocation = store.GetPageLocation(0, meta.RootV1PageId());
        NTable::TPartGroupRowIter coldIndex(f.Part.Get(), &f.Env, {});
        UNIT_ASSERT(coldIndex.Seek(0) == NTable::EReady::Page);
        f.CheckRequest(collection->Id, rootLocation);
        checkReads(1, 1);

        NTable::IPages& pages = f.Env;
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            pages.TryGetPageById(f.Part.Get(), meta.RootV1PageId(), {}), yexception,
            "is requested as a data page");
        UNIT_ASSERT(f.Env.ObtainToLoad().empty());
        checkReads(2, 2);

        for (ui32 id : xrange(store.PageCollectionPagesCount(0))) {
            const auto type = store.GetPageType(0, id);
            if (NTable::NPage::IsIndexPage(type) || type == NTable::EPage::DataPage) {
                f.Load(0, id);
            }
        }

        NTable::TPartGroupRowIter warm(f.Part.Get(), &f.Env, {});
        UNIT_ASSERT(warm.Seek(0) == NTable::EReady::Data);
        UNIT_ASSERT_VALUES_EQUAL(warm.GetRowId(), 0);
        UNIT_ASSERT(f.Env.ObtainToLoad().empty());
        const size_t pathPages = meta.LevelCount() + 1;
        checkReads(2 + pathPages, 2);

        f.Seat.ClearPins();
        const auto first = store.GetPageLocation(0, f.FirstDataPageId());
        f.Cache.DropPage(first.Offset, collection);
        NTable::TPartGroupRowIter coldData(f.Part.Get(), &f.Env, {});
        UNIT_ASSERT(coldData.Seek(0) == NTable::EReady::Page);
        f.CheckRequest(collection->Id, first);
        checkReads(2 + 2 * pathPages, 3);
    }

    Y_UNIT_TEST(V1ReadsByIdUseSeparateIndexAndDataCollections) {
        TReadFixture f(/* secondGroup */ true);
        constexpr ui32 IndexSlot = 0;
        constexpr ui32 DataSlot = 1;
        const NTable::NPage::TGroupId groupId(DataSlot);
        const auto& meta = f.Part->IndexPages.GetBTree(groupId);
        UNIT_ASSERT(meta.HasRootV1());
        UNIT_ASSERT(!meta.HasRootV2());
        UNIT_ASSERT(meta.LevelCount() > 0);

        const auto& indexCollection = *f.Part->PageCollections[IndexSlot];
        const auto& dataCollection = *f.Part->PageCollections[DataSlot];
        UNIT_ASSERT(indexCollection.Id != dataCollection.Id);

        const auto& store = *f.Source->Store;
        const ui32 commonPages = Min(
            store.PageCollectionPagesCount(IndexSlot), store.PageCollectionPagesCount(DataSlot));
        auto hasBothPageKinds = [&](NTable::TPageId pageId) {
            return pageId < commonPages
                && store.GetPageType(IndexSlot, pageId) == NTable::EPage::BTreeIndex
                && store.GetPageType(DataSlot, pageId) == NTable::EPage::DataPage;
        };
        auto pageId = meta.RootV1PageId();
        if (!hasBothPageKinds(pageId)) {
            pageId = 0;
            while (pageId < commonPages && !hasBothPageKinds(pageId)) {
                ++pageId;
            }
        }
        UNIT_ASSERT(hasBothPageKinds(pageId));

        NTable::IPages& pages = f.Env;
        UNIT_ASSERT(!pages.TryGetIndexPageById(f.Part.Get(), pageId, groupId));
        f.CheckRequest(indexCollection.Id, store.GetPageLocation(IndexSlot, pageId));
        UNIT_ASSERT(!pages.TryGetPageById(f.Part.Get(), pageId, groupId));
        f.CheckRequest(dataCollection.Id, store.GetPageLocation(DataSlot, pageId));

        const auto& indexBody = *store.GetPage(IndexSlot, pageId);
        const auto& dataBody = *store.GetPage(DataSlot, pageId);
        UNIT_ASSERT(indexBody.data() != dataBody.data());
        f.Load(IndexSlot, pageId);
        f.Load(DataSlot, pageId);

        const auto* pinnedIndex = pages.TryGetIndexPageById(f.Part.Get(), pageId, groupId);
        const auto* pinnedData = pages.TryGetPageById(f.Part.Get(), pageId, groupId);
        UNIT_ASSERT(pinnedIndex && pinnedIndex->data() == indexBody.data());
        UNIT_ASSERT(pinnedData && pinnedData->data() == dataBody.data());
        UNIT_ASSERT_VALUES_EQUAL(pinnedIndex->size(), indexBody.size());
        UNIT_ASSERT_VALUES_EQUAL(pinnedData->size(), dataBody.size());
        UNIT_ASSERT(pages.TryGetPageById(f.Part.Get(), pageId, groupId) == pinnedData);
        UNIT_ASSERT(pages.TryGetIndexPageById(f.Part.Get(), pageId, groupId) == pinnedIndex);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().NewlyPinnedPages, 2);
        UNIT_ASSERT_VALUES_EQUAL(f.Env.GetStats().ToLoadPages, 2);
        UNIT_ASSERT(f.Env.ObtainToLoad().empty());
    }
}

} // namespace NKikimr::NTabletFlatExecutor
