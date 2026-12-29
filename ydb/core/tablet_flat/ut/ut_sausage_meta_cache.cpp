#include <flat_part_loader.h>
#include <flat_sausage_packet.h>
#include <flat_sausage_record.h>
#include <flat_store_hotdog.h>
#include <ydb/core/tablet_flat/flat_executor.pb.h>
#include <shared_sausagecache_state.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NPageCollection {
namespace {

TSharedData MakeMeta() {
    TRecord record(1);
    record.Push(TLogoBlobID(1, 1, 1, 1, 16, 0));
    record.Push(ui32(NTable::NPage::EPage::DataPage), TString(16, 'x'));
    return record.Finish();
}

TLargeGlobId MetaId(const TSharedData& raw) {
    return { 0, TLogoBlobID(1, 1, 2, 1, raw.size(), 0), raw.size() };
}

} // namespace

Y_UNIT_TEST_SUITE(TSharedPageCollectionMetadata) {
    Y_UNIT_TEST(ComponentsUseSharedCollectionForEpochAndSerialization) {
        NTable::NProto::TRoot root;
        root.SetEpoch(42);
        const auto body = root.SerializeAsString();
        TRecord record(1);
        record.Push(TLogoBlobID(1, 1, 1, 1, body.size(), 0));
        record.Push(ui32(NTable::NPage::EPage::Schem2), body);
        record.PushInplace(0, body);
        auto raw = record.Finish();

        NTable::TPartComponents parts{ .Epoch = NTable::TEpoch::Max() };
        auto& component = parts.PageCollectionComponents.emplace_back();
        component.LargeGlobId = MetaId(raw);
        component.SharedCollection =
            MakeIntrusiveConst<TPageCollection>(component.LargeGlobId, raw);
        UNIT_ASSERT_VALUES_EQUAL(parts.GetEpoch().ToProto(), 42);
        NKikimrExecutorFlat::TBundle encoded;
        NTabletFlatExecutor::TPageCollectionProtoHelper(true).Do(&encoded, parts);
        UNIT_ASSERT_VALUES_EQUAL(encoded.GetPageCollections(0).GetMeta(), raw.ToString());
        encoded.ClearEpoch();
        auto decoded =
            NTabletFlatExecutor::TPageCollectionProtoHelper::MakePageCollectionComponents(encoded);
        UNIT_ASSERT(decoded.PageCollectionComponents[0].LargeGlobId == component.LargeGlobId);
        UNIT_ASSERT(decoded.PageCollectionComponents[0].RawMeta);
        UNIT_ASSERT_VALUES_EQUAL(decoded.GetEpoch().ToProto(), 42);
        UNIT_ASSERT_VALUES_EQUAL(
            decoded.PageCollectionComponents[0].RawMeta.ToString(), raw.ToString());

        // An empty inline blob still represents metadata that must be loaded.
        encoded.MutablePageCollections(0)->SetMeta("");
        decoded =
            NTabletFlatExecutor::TPageCollectionProtoHelper::MakePageCollectionComponents(encoded);
        UNIT_ASSERT(!decoded.PageCollectionComponents[0].RawMeta);
    }

    Y_UNIT_TEST(LoaderReleasesDuplicateRawAfterLookup) {
        auto raw = MakeMeta();
        const auto id = MetaId(raw);
        auto canonical = MakeIntrusiveConst<TPageCollection>(id, raw);
        auto duplicate = TSharedData::Copy(raw.data(), raw.size());
        NTable::TPartComponents parts{ .Epoch = NTable::TEpoch::Max() };
        auto& component = parts.PageCollectionComponents.emplace_back();
        component.LargeGlobId = id;
        component.RawMeta = duplicate;
        NTable::TLoader loader(std::move(parts), {}, /* shareMetadata */ true);
        auto fetch = loader.Run({});
        UNIT_ASSERT(fetch);
        UNIT_ASSERT_VALUES_EQUAL(fetch.MetadataCollections.size(), 1);
        UNIT_ASSERT(fetch.Pages.empty());
        const auto* packet =
            CheckedCast<const TPageCollection*>(fetch.MetadataCollections.front().Get());
        UNIT_ASSERT(packet != canonical.Get());
        {
            NSharedCache::TEvResult reply(fetch.MetadataCollections.front(), { canonical }, 0);
            loader.Save(reply);
        }
        fetch.MetadataCollections.clear();
        UNIT_ASSERT(duplicate.IsPrivate());
    }

    Y_UNIT_TEST(LoaderReusesPrebuiltCollectionsAroundMissingSlot) {
        NTable::NTest::TLayoutCook layout;
        layout.Col(0, 0, NScheme::NTypeIds::Uint32)
            .Col(1, 1, NScheme::NTypeIds::Uint32)
            .Col(2, 2, NScheme::NTypeIds::Uint32)
            .Key({ 0 });
        NTable::NPage::TConf conf;
        conf.Groups.resize(3);
        conf.WriteBTreeIndexV1 = false;
        const auto source = NTable::NTest::TPartCook(layout, conf)
                                .AddN(ui32{ 1 }, ui32{ 2 }, ui32{ 3 })
                                .Finish()
                                .Lone();
        const auto& store = *source->Store;
        UNIT_ASSERT_VALUES_EQUAL(store.GetGroupCount(), 3);
        const auto* rootMeta = store.GetMeta();
        UNIT_ASSERT(rootMeta);

        using TCacheEntry = NTable::TLoader::TPageCollection;
        NTable::TPartComponents components{ .Epoch = NTable::TEpoch::Max() };
        components.PageCollectionComponents.resize(3);
        TVector<TIntrusivePtr<TCacheEntry>> prebuilt(3);
        TIntrusiveConstPtr<TPageCollection> canonical;
        for (ui32 slot : xrange(store.GetGroupCount())) {
            TRecord record(0);
            record.Push(TLogoBlobID(1, 1, slot + 1, 1, store.PageCollectionBytes(slot), 0));
            for (ui32 pageId : xrange(store.PageCollectionPagesCount(slot))) {
                const auto type = store.GetPageType(slot, pageId);
                const auto page = record.Push(ui32(type), store.GetPage(slot, pageId)->Slice());
                if (type == NTable::NPage::EPage::Schem2) {
                    record.PushInplace(page, rootMeta->Slice());
                }
            }

            auto raw = record.Finish();
            const TLargeGlobId id(0, TLogoBlobID(1, 1, slot + 10, 1, raw.size(), 0), raw.size());
            auto descriptor = MakeIntrusiveConst<TPageCollection>(id, raw);
            if (slot == 1) {
                canonical = std::move(descriptor);
                auto& component = components.PageCollectionComponents[slot];
                component.LargeGlobId = id;
                component.RawMeta = TSharedData::Copy(raw.data(), raw.size());
            } else {
                prebuilt[slot] = MakeIntrusive<TCacheEntry>(std::move(descriptor));
            }
        }

        const auto cachedRoot = prebuilt[0];
        const auto cachedChild = prebuilt[2];
        const auto childPage = cachedChild->GetLocation(0);
        cachedChild->AddStickyPage(
            childPage.Offset, childPage.Size,
            NSharedCache::TSharedPageRef::MakePrivate(*store.GetPage(2, 0)));

        NTable::TLoader loader(
            std::move(components), std::move(prebuilt), /* shareMetadata */ true);
        auto fetch = loader.Run({});
        UNIT_ASSERT(fetch.Pages.empty());
        UNIT_ASSERT_VALUES_EQUAL(fetch.MetadataCollections.size(), 1);
        const auto& candidate = fetch.MetadataCollections.front();
        UNIT_ASSERT_VALUES_EQUAL(candidate->Label(), canonical->Label());
        UNIT_ASSERT(candidate.Get() != canonical.Get());
        NSharedCache::TEvResult metadata(candidate, { canonical }, 0);
        loader.Save(metadata);

        THashMap<NTable::NPage::TPageOffset, const TSharedData*> rootPages;
        for (ui32 pageId : xrange(store.PageCollectionPagesCount(0))) {
            rootPages.emplace(cachedRoot->GetLocation(pageId).Offset, store.GetPage(0, pageId));
        }
        ui32 reads = 0;
        while (auto pages = loader.Run({})) {
            UNIT_ASSERT(pages.MetadataCollections.empty());
            UNIT_ASSERT(pages.PageCollection == cachedRoot->PageCollection);
            NSharedCache::TEvResult reply(pages.PageCollection, NKikimrProto::OK, 0);
            for (const auto& location : pages.Pages) {
                const auto* body = rootPages.at(location.Offset);
                reply.Pages.emplace_back(
                    location.Offset, location.Size,
                    NSharedCache::TSharedPageRef::MakePrivate(*body));
                ++reads;
            }
            loader.Save(reply);
        }
        UNIT_ASSERT_GT(reads, 0);

        const auto result = loader.Result();
        const auto* part = result.As<NTable::TPartStore>();
        UNIT_ASSERT(part);
        UNIT_ASSERT_VALUES_EQUAL(part->PageCollections.size(), 3);
        UNIT_ASSERT(part->PageCollections[0] == cachedRoot);
        UNIT_ASSERT(part->PageCollections[1]->PageCollection.Get() == canonical.Get());
        UNIT_ASSERT(part->PageCollections[2] == cachedChild);
        UNIT_ASSERT(part->PageCollections[2]->IsStickyPage(childPage.Offset));
        UNIT_ASSERT_VALUES_EQUAL(part->Stat.Rows, 1);
    }

    Y_UNIT_TEST(RequestKeepsOriginalDescriptorAfterReplacement) {
        auto raw = MakeMeta();
        const auto id = MetaId(raw);
        auto first = MakeIntrusiveConst<TPageCollection>(id, raw);
        auto second = MakeIntrusiveConst<TPageCollection>(id, raw);
        THashMap<TLogoBlobID, NSharedCache::TCollection> collections;
        auto& collection = collections[id.Lead];
        collection.Id = id.Lead;
        collection.PageCollection = first;
        NSharedCache::TRequest request;
        request.PageCollection = first;
        collection.AddRequest(request);
        collection.PageCollection = second;
        collections.erase(id.Lead);
        UNIT_ASSERT(!request.CollectionOwner);
        const auto* original = first.Get();
        first.Reset();
        second.Reset();
        raw = {};
        UNIT_ASSERT(request.PageCollection.Get() == original);
        UNIT_ASSERT_VALUES_EQUAL(request.PageCollection->Total(), 1);
    }
}

} // namespace NKikimr::NPageCollection
