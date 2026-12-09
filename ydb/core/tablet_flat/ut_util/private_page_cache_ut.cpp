#include <ydb/core/tablet_flat/flat_sausage_packet.h>
#include <ydb/core/tablet_flat/flat_sausage_record.h>
#include <ydb/core/tablet_flat/flat_sausagecache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NTabletFlatExecutor {

Y_UNIT_TEST_SUITE(TPrivatePageCacheIndex) {
    Y_UNIT_TEST(PreservesTaggedKeysAcrossGrowthAndErase) {
        NPageCollection::TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, 1, 1));
        record.Push(ui32(EPage::DataPage), { "p", 1 });
        auto meta = record.Finish();
        const TLogoBlobID label(1, 1, 1, 1, meta.size(), 0);
        auto descriptor = MakeIntrusiveConst<NPageCollection::TPageCollection>(
            NPageCollection::TLargeGlobId(0, label), std::move(meta));
        auto collection = MakeIntrusive<TPrivatePageCache::TPageCollection>(std::move(descriptor));
        TPrivatePageCache cache;
        cache.AddPageCollection(collection);

        // The large byte offset and tagged index have identical low 32 bits
        const auto byteOffset = TPageOffset::FromByteOffset((ui64(1) << 34) | Max<ui32>());
        const auto tagged = TPageOffset::FromPageIndex(Max<ui32>());
        const auto ref = TSharedPageRef::MakePrivate(TSharedData::Copy("p", 1));
        const auto taggedRef = TSharedPageRef::MakePrivate(TSharedData::Copy("pp", 2));
        cache.AddPage(byteOffset, 1, ref, collection.Get());
        cache.AddPage(tagged, 2, taggedRef, collection.Get());
        const auto* bytePage = collection->FindPage(byteOffset);
        const auto* taggedPage = collection->FindPage(tagged);
        UNIT_ASSERT(bytePage && taggedPage && bytePage != taggedPage);

        constexpr ui32 AlignedPages = 1024;
        for (ui32 page = 0; page < AlignedPages; ++page) {
            cache.AddPage(TPageOffset::FromByteOffset(ui64(page) * 4096), 1, ref, collection.Get());
        }
        UNIT_ASSERT_VALUES_EQUAL(collection->FindPage(byteOffset), bytePage);
        UNIT_ASSERT_VALUES_EQUAL(collection->FindPage(tagged), taggedPage);
        UNIT_ASSERT_VALUES_EQUAL(cache.GetStats().SharedBodyBytes, AlignedPages + 3);

        cache.DropPage(byteOffset, collection.Get());
        UNIT_ASSERT(!collection->FindPage(byteOffset));
        UNIT_ASSERT_VALUES_EQUAL(collection->FindPage(tagged), taggedPage);
        cache.AddPage(byteOffset, 1, ref, collection.Get());
        cache.AddPage(tagged, 2, taggedRef, collection.Get());
        UNIT_ASSERT(cache.TryGetPage(byteOffset, collection.Get()));
        UNIT_ASSERT_VALUES_EQUAL(collection->FindPage(tagged), taggedPage);
        UNIT_ASSERT_VALUES_EQUAL(cache.GetStats().SharedBodyBytes, AlignedPages + 3);
    }
}

} // namespace NKikimr::NTabletFlatExecutor
