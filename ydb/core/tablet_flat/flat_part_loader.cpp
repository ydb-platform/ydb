#include "flat_part_loader.h"
#include "flat_abi_check.h"
#include "flat_part_overlay.h"
#include "flat_part_keys.h"
#include "util_fmt_abort.h"
#include "ydb/core/base/appdata_fwd.h"
#include "ydb/core/base/feature_flags.h"

namespace NKikimr {
namespace NTable {

TLoader::TLoader(TPartComponents components, TVector<TIntrusivePtr<TPageCollection>> prebuiltPageCollections)
    : PageCollections(std::move(prebuiltPageCollections))
    , Components(std::move(components))
    , Legacy(std::move(Components.Legacy))
    , Opaque(std::move(Components.Opaque))
    , Deltas(std::move(Components.Deltas))
    , Epoch(Components.Epoch)
{
    if (PageCollections.empty() && Components.PageCollectionComponents.empty()) {
        Y_TABLET_ERROR("Cannot load TPart from " << PageCollections.size() << " page collections");
    }
}

TLoader::~TLoader() { }

void TLoader::StageParseMeta()
{
    if (PageCollections.size() < Components.PageCollectionComponents.size()) {
        PageCollections.resize(Components.PageCollectionComponents.size());
    }

<<<<<<< HEAD
    // Build slot 0 first — its meta is needed for the full layout parse
    if (PageCollections.size() > 0 && !PageCollections[0]) {
        auto& comp = Components.PageCollectionComponents[0];
        Y_ENSURE(comp.RawMeta, "Slot 0 has no raw meta data");

        auto cache = MakeIntrusive<TPageCollection>(
            MakeIntrusiveConst<NPageCollection::TPageCollection>(
                comp.LargeGlobId, TSharedData(comp.RawMeta)));

        for (auto& p : comp.StickyPages) {
            cache->AddStickyPage(p.Location.Offset, p.Location.Size,
                NSharedCache::TSharedPageRef::MakePrivate(std::move(p.Data)));
        }
        for (auto& p : comp.RegularPages) {
            cache->AddPage(p.Location.Offset, p.Location.Size,
                NSharedCache::TSharedPageRef::MakePrivate(std::move(p.Data)));
        }

        PageCollections[0] = std::move(cache);
    }

    auto* metaPacket = dynamic_cast<const NPageCollection::TPageCollection*>(PageCollections.at(0)->PageCollection.Get());
    if (!metaPacket) {
        Y_TABLET_ERROR("Unexpected IPageCollection type " << TypeName(*PageCollections.at(0)->PageCollection));
    }

    auto &meta = metaPacket->Meta;
=======
    if (LoaderEnv->HasCollection(0)) {
        const auto& collection = LoaderEnv->GetCollection(0);
        const auto* packet =
            dynamic_cast<const NPageCollection::TPageCollection*>(collection.Get());
        if (!packet) {
            Y_TABLET_ERROR("Unexpected IPageCollection type " << TypeName(*collection));
        }
        ParseRootMetadata(packet->Meta, preferBTreeIndex);
    } else {
        auto& components = Components.PageCollectionComponents[0];
        auto meta = components.OpenMeta();
        ParseRootMetadata(meta, preferBTreeIndex);
        const auto addressing = GetCollectionAddressing(0);
        LoaderEnv->PrepareCollection(
            0, components, components.MakePageCollection(std::move(meta), addressing));
    }

    Stage = EStage::Meta;
}
>>>>>>> 93e25076a7b (LocalDB: Use page IDs in the private cache for V1 (#62480))

void TLoader::ParseRootMetadata(const NPageCollection::TMeta& meta, bool preferBTreeIndex) {
    HasV2 = false;
    TPageId pageId = meta.TotalPages();

    Y_ENSURE(pageId > 0, "Got page collection without pages");

    if (EPage(meta.Page(pageId - 1).Type) == EPage::Schem2) {
        /* New styled page collection with layout meta. Later root meta will
            be placed in page collection metablob, now it is placed as inplace
            data for EPage::Schem2, have to be the last page.
            */

        Rooted = true, SchemeId = pageId - 1;

        ParseMeta(meta.GetPageInplaceData(SchemeId));

        Y_ENSURE(Root.HasLayout(), "Rooted page collection has no layout");

        if (auto *abi = Root.HasEvol() ? &Root.GetEvol() : nullptr)
            TAbi().Check(abi->GetTail(), abi->GetHead(), "part");

        const auto &layout = Root.GetLayout();

        SchemeId = layout.HasScheme() ? layout.GetScheme() : SchemeId;
        GlobsId = layout.HasGlobs() ? layout.GetGlobs() : GlobsId;
        LargeId = layout.HasLarge() ? layout.GetLarge() : LargeId;
        SmallId = layout.HasSmall() ? layout.GetSmall() : SmallId;
        ByKeyId = layout.HasByKey() ? layout.GetByKey() : ByKeyId;
        ByKeyPrefixMetas.clear();
        for (const auto& meta : layout.GetByKeyPrefixes()) {
            ByKeyPrefixMetas.push_back({meta.GetPageId(), meta.GetPrefixColumns()});
        }
        GarbageStatsId = layout.HasGarbageStats() ? layout.GetGarbageStats() : GarbageStatsId;
        TxIdStatsId = layout.HasTxIdStats() ? layout.GetTxIdStats() : TxIdStatsId;

        FlatGroupIndexes.clear();
        FlatHistoricIndexes.clear();
        if (layout.HasIndex() && layout.GetIndex() != Max<TPageId>()) {
            FlatGroupIndexes.push_back(layout.GetIndex());
        }
        for (ui32 id : layout.GetGroupIndexes()) {
            FlatGroupIndexes.push_back(id);
        }
        for (ui32 id : layout.GetHistoricIndexes()) {
            FlatHistoricIndexes.push_back(id);
        }

        auto loadMeta = [](const NProto::TBTreeIndexMeta& proto) -> NPage::TBtreeIndexMeta {
            ui32 lv1 = proto.HasLevelCount() ? proto.GetLevelCount() : Max<ui32>();
            ui32 lv2 = proto.HasLevelCountV2() ? proto.GetLevelCountV2() : Max<ui32>();
            auto v2RootType = (lv2 == 0 ? NPage::EPage::DataPage : NPage::EPage::BTreeIndexV2);
            auto v1Root = proto.HasRootPageId()
                ? proto.GetRootPageId()
                : Max<TPageId>();
            auto v2Root = proto.HasRootOffset()
                ? NPage::TBtreeIndexMeta::RootV2Location(proto.GetRootOffset(), proto.GetRootSize(), proto.GetRootCrc32(), v2RootType)
                : NPage::TPageLocation::Max();
            Y_ENSURE(v1Root != Max<TPageId>() || v2Root, "TBtreeIndexMeta has neither RootPageId nor RootOffset");
            Y_ENSURE(v2Root ? lv2 != Max<ui32>() : lv1 != Max<ui32>(), "TBtreeIndexMeta has no valid level count");

            return { v1Root, v2Root, proto.GetRowCount(), proto.GetDataSize(), proto.GetGroupDataSize(),
                proto.GetErasedRowCount(), lv1, lv2, proto.GetIndexSize() };
        };

        BTreeGroupIndexes.clear();
        BTreeHistoricIndexes.clear();
        const bool knownFormat = layout.HasBTreeIndexesFormatVersion()
            && layout.GetBTreeIndexesFormatVersion() == NPage::TBtreeIndexNode::FormatVersion;
        for (bool history : { false, true }) {
            const auto& roots =
                history ? layout.GetBTreeHistoricIndexes() : layout.GetBTreeGroupIndexes();
            auto& indexes = history ? BTreeHistoricIndexes : BTreeGroupIndexes;
            for (const auto& root : roots) {
                // Addressing follows persisted roots before feature flags select the active index.
                HasV2 |= root.HasRootOffset();
                if (knownFormat) {
                    indexes.push_back(loadMeta(root));
                }
            }
        }

        // Offline readers of a page collection have no feature flags to consult, and then whatever
        // index the part holds is kept, the V2 root included.
        if (HasAppData()) {
            if (!AppData()->FeatureFlags.GetEnableLocalDBBtreeIndex() && FlatGroupIndexes) {
                BTreeGroupIndexes.clear();
                BTreeHistoricIndexes.clear();
            }
            if (!AppData()->FeatureFlags.GetEnableLocalDBFlatIndex() && BTreeGroupIndexes) {
                FlatGroupIndexes.clear();
                FlatHistoricIndexes.clear();
            }
        }
        auto forEachIndexMeta = [&](auto&& fn) {
            for (auto* metas : {&BTreeGroupIndexes, &BTreeHistoricIndexes}) {
                for (auto& meta : *metas) {
                    fn(meta);
                }
            }
        };

        PageCollections[0]->PageCollection->SetSkipBTreeIndexV1Shadow(false);
        if (HasAppData()) {
            if (!AppData()->FeatureFlags.GetEnableLocalDBBtreeIndexV2()) {
                // V2 read disabled: for dual-root (V2+V1) parts, strip RootV2 to use V1 index
                forEachIndexMeta([](auto& meta) {
                    if (meta.HasRootV2() && meta.HasRootV1()) {
                        meta.RootV2 = NPage::TPageLocation::Max();
                        meta.LevelCountV2 = Max<ui32>();
                    }
                });
                // if no RootV1, keep RootV2 even if disable
            } else {
                // For dual-root (V2+V1) parts, strip V1 tree and mark the index
                // page collection so the shared cache skips dead V1 BTreeIndex pages.
                forEachIndexMeta([&](auto& meta) {
                    if (meta.HasRootV2() && meta.HasRootV1()) {
                        meta.RootV1 = Max<TPageId>();
                        meta.LevelCountV1 = Max<ui32>();
                        PageCollections[0]->PageCollection->SetSkipBTreeIndexV1Shadow(true);
                    }
                });
            }
        }

    } else { /* legacy page collection w/o layout data, (Evolution < 14) */
        do {
            pageId--;
            auto type = EPage(meta.Page(pageId).Type);

            switch (type) {
            case EPage::Scheme: SchemeId = pageId; break;
            case EPage::FlatIndex: FlatGroupIndexes = {pageId}; break;
            /* All special pages have to be placed after the index
                page, hack is required for legacy page collections without
                topology data in metablob.
                */
            case EPage::Frames: LargeId = pageId; break;
            case EPage::Globs: GlobsId = pageId; break;
            default: continue;
            }
        } while (pageId && !HasBasics());

        ParseMeta(meta.GetPageInplaceData(SchemeId));
    }

    MinRowVersion.Step = Root.GetMinRowVersion().GetStep();
    MinRowVersion.TxId = Root.GetMinRowVersion().GetTxId();

    MaxRowVersion.Step = Root.GetMaxRowVersion().GetStep();
    MaxRowVersion.TxId = Root.GetMaxRowVersion().GetTxId();
}

<<<<<<< HEAD
    bool isOuterSlot = (SmallId != Max<TPageId>());

    for (ui32 i = 1; i < PageCollections.size() - isOuterSlot; i++) {
        if (PageCollections[i]) {
            continue; // Prebuilt by caller
        }
        auto& comp = Components.PageCollectionComponents[i];
        Y_ENSURE(comp.RawMeta, "Slot " << i << " has no raw meta data");

        auto collection = MakeIntrusive<TPageCollection>(
            MakeIntrusiveConst<NPageCollection::TPageCollection>(
                comp.LargeGlobId, TSharedData(comp.RawMeta)));
        for (auto& p : comp.StickyPages) {
            collection->AddStickyPage(p.Location.Offset, p.Location.Size,
                NSharedCache::TSharedPageRef::MakePrivate(std::move(p.Data)));
        }
        for (auto& p : comp.RegularPages) {
            collection->AddPage(p.Location.Offset, p.Location.Size,
                NSharedCache::TSharedPageRef::MakePrivate(std::move(p.Data)));
        }
        PageCollections[i] = std::move(collection);
    }

    // Construct the outer blob slot as TOuterPageCollection if needed
    if (isOuterSlot && !PageCollections.back()) {
        auto& comp = Components.PageCollectionComponents.back();
        Y_ENSURE(comp.RawMeta, "Outer blob slot has no raw meta data");

        auto cache = MakeIntrusive<TPageCollection>(
            MakeIntrusiveConst<NPageCollection::TOuterPageCollection>(
                comp.LargeGlobId, TSharedData(comp.RawMeta)));

        for (auto& p : comp.StickyPages) {
            cache->AddStickyPage(p.Location.Offset, p.Location.Size,
                NSharedCache::TSharedPageRef::MakePrivate(std::move(p.Data)));
        }
        for (auto& p : comp.RegularPages) {
            cache->AddPage(p.Location.Offset, p.Location.Size,
                NSharedCache::TSharedPageRef::MakePrivate(std::move(p.Data)));
        }

        PageCollections.back() = std::move(cache);
=======
NPageCollection::EPageAddressing TLoader::GetCollectionAddressing(ui32 slot) const noexcept {
    using NPageCollection::EPageAddressing;
    const bool slotHasV2 = HasV2 && slot < GetSlots().SlotsCount();
    return slotHasV2 ? EPageAddressing::ByteOffset : EPageAddressing::PageIndex;
}

void TLoader::StageParseMeta()
{
    const ui32 metaPages = LoaderEnv->GetCollection(0)->MetaPages();
    const bool isOuterSlot = HasOuterCollection();

    const ui32 collectionCount = LoaderEnv->GetCollectionCount();
    for (ui32 slot = 1; slot < collectionCount; ++slot) {
        if (LoaderEnv->HasCollection(slot)) {
            continue; // Prebuilt by caller
        }
        auto& components = Components.PageCollectionComponents[slot];
        LoaderEnv->PrepareCollection(
            slot, components, components.MakePageCollection(GetCollectionAddressing(slot)));
>>>>>>> 93e25076a7b (LocalDB: Use page IDs in the private cache for V1 (#62480))
    }

    LoaderEnv = MakeHolder<TLoaderEnv>(PageCollections[0]);

    if (!HasBasics() || (Rooted && SchemeId != meta.TotalPages() - 1)
        || (LargeId == Max<TPageId>()) != (GlobsId == Max<TPageId>())
        || (Max(BTreeGroupIndexes.size(), FlatGroupIndexes.size()) + (SmallId == Max<TPageId>() ? 0 : 1)) != PageCollections.size())
    {
        Y_TABLET_ERROR("Part " << PageCollections[0]->PageCollection->Label() << " has"
            << " invalid layout : " << (Rooted ? "rooted" : "legacy")
            << " " << PageCollections.size() << "s " << meta.TotalPages() << "pg"
            << ", Scheme " << SchemeId
            << ", FlatIndex " << (FlatGroupIndexes.size() ? FlatGroupIndexes[0] : Max<TPageId>())
            << ", BTreeIndex " << (BTreeGroupIndexes.size() ? BTreeGroupIndexes[0].RootV1PageId() : Max<TPageId>())
            << ", Blobs " << GlobsId << ", Small " << SmallId
            << ", Large " << LargeId << ", ByKey " << ByKeyId
            << ", Garbage " << GarbageStatsId
            << ", TxIdStats " << TxIdStatsId);
    }
}

TLoader::TFetch TLoader::StageCreatePartView(bool preloadIndex)
{
    Y_ENSURE(!PartView, "PartView already initialized in CreatePartView stage");
    Y_ENSURE(PageCollections && PageCollections.front());

    auto getPage = [&](TPageId pageId) {
        return pageId == Max<TPageId>()
            ? nullptr
            : LoaderEnv->TryGetPage(nullptr, PageCollections[0]->PageCollection->GetLocation(pageId), {});
    };
    auto getMetaPage = [&](const NPage::TBtreeIndexMeta& meta) {
        return meta.HasRootV2() ? LoaderEnv->TryGetPage(nullptr, meta.RootV2, {})
                                : getPage(meta.RootV1PageId());
    };

    if (BTreeGroupIndexes) {
        if (preloadIndex) {
            // Note: preload root nodes only because we don't want to have multiple restarts here
            for (const auto& meta : BTreeGroupIndexes) {
                if (meta.LevelCount()) getMetaPage(meta);
            }
            for (const auto& meta : BTreeHistoricIndexes) {
                if (meta.LevelCount()) getMetaPage(meta);
            }
        }
    } else if (FlatGroupIndexes) {
        for (auto indexPageId : FlatGroupIndexes) {
            getPage(indexPageId);
        }
        for (auto indexPageId : FlatHistoricIndexes) {
            getPage(indexPageId);
        }
    }

    for (auto pageId: { SchemeId, GlobsId, SmallId, LargeId, ByKeyId, GarbageStatsId, TxIdStatsId }) {
        Y_DEBUG_ABORT_UNLESS(pageId == Max<TPageId>() || NeedIn(PageCollections[0]->GetPageType(pageId)));
        getPage(pageId);
    }

    for (const auto& meta : ByKeyPrefixMetas) {
        getPage(meta.PageId);
    }

    if (auto fetch = LoaderEnv->GetFetch()) {
        return fetch;
    }

    auto *scheme = getPage(SchemeId);
    auto *large = getPage(LargeId);
    auto *small = getPage(SmallId);
    auto *blobs = getPage(GlobsId);
    auto *byKey = getPage(ByKeyId);
    auto *garbageStats = getPage(GarbageStatsId);
    auto *txIdStats = getPage(TxIdStatsId);

    if (scheme == nullptr) {
        Y_TABLET_ERROR("Scheme page is not loaded");
    } else if (ByKeyId != Max<TPageId>() && !byKey) {
        Y_TABLET_ERROR("Filter page must be loaded if it exists");
    } else if (small && PageCollections.size() != (1 + Max(BTreeGroupIndexes.size(), FlatGroupIndexes.size()))) {
        Y_TABLET_ERROR("TPart has small blobs, " << PageCollections.size() << " page collections");
    }

    const auto extra = BlobsLabelFor(PageCollections[0]->PageCollection->Label());

    auto *stat = Root.HasStat() ? &Root.GetStat() : nullptr;

    // Use epoch from metadata unless it has been provided to loader externally
    TEpoch epoch = Epoch != TEpoch::Max() ? Epoch : TEpoch(Root.GetEpoch());

    // TODO: put index size to stat?
    size_t indexesRawSize = 0;
    if (BTreeGroupIndexes) {
        for (const auto &meta : BTreeGroupIndexes) {
            indexesRawSize += meta.IndexSize;
        }
        for (const auto &meta : BTreeHistoricIndexes) {
            indexesRawSize += meta.IndexSize;
        }
        // Note: although we also have flat index, it shouldn't be loaded; so let's not count it here
    } else {
        for (auto indexPage : FlatGroupIndexes) {
            indexesRawSize += PageCollections[0]->GetPageSize(indexPage);
        }
        for (auto indexPage : FlatHistoricIndexes) {
            indexesRawSize += PageCollections[0]->GetPageSize(indexPage);
        }
    }

    auto partScheme = TPartScheme::Parse(*scheme, Rooted);

    TVector<std::pair<ui32, TIntrusiveConstPtr<NPage::TBloom>>> byKeyPrefixes;
    for (const auto& meta : ByKeyPrefixMetas) {
        if (meta.PageId != Max<TPageId>()) {
            if (auto* page = getPage(meta.PageId)) {
                byKeyPrefixes.emplace_back(meta.PrefixColumns, new NPage::TBloom(*page));
            }
        }
    }
    // Convert legacy full-key bloom to a prefix entry.
    // Skip if the same page is already referenced in ByKeyPrefixMetas (written by new code for compatibility).
    if (byKey) {
        bool alreadyPresent = std::any_of(ByKeyPrefixMetas.begin(), ByKeyPrefixMetas.end(),
            [&](const auto& meta) { return meta.PageId == ByKeyId; });
        if (!alreadyPresent) {
            ui32 keyCount = partScheme->Groups[0].KeyTypes.size();
            // Appending at the end maintains sorted order because keyCount (full key)
            // is always >= any prefix length in ByKeyPrefixMetas.
            byKeyPrefixes.emplace_back(keyCount, new NPage::TBloom(*byKey));
        }
    }

    auto *partStore = new TPartStore(
        PageCollections.front()->PageCollection->Label(),
        {
            epoch,
            std::move(partScheme),
            { FlatGroupIndexes, FlatHistoricIndexes, BTreeGroupIndexes, BTreeHistoricIndexes },
            blobs ? new NPage::TExtBlobs(*blobs, extra) : nullptr,
            std::move(byKeyPrefixes),
            large ? new NPage::TFrames(*large) : nullptr,
            small ? new NPage::TFrames(*small) : nullptr,
            indexesRawSize,
            MinRowVersion,
            MaxRowVersion,
            garbageStats ? new NPage::TGarbageStats(*garbageStats) : nullptr,
            txIdStats ? new NPage::TTxIdStatsPage(*txIdStats) : nullptr,
        },
        {
            (stat && stat->HasBytes()) ? stat->GetBytes() :
                Root.HasBytes() ? Root.GetBytes() : 0,
            (stat && stat->HasCoded()) ? stat->GetCoded() :
                Root.HasCoded() ? Root.GetCoded() : 0,
            (stat && stat->HasDrops()) ? stat->GetDrops() : 0,
            (stat && stat->HasRows()) ? stat->GetRows() : 0,
            (stat && stat->HasHiddenRows()) ? stat->GetHiddenRows() : 0,
            (stat && stat->HasHiddenDrops()) ? stat->GetHiddenDrops() : 0,
        }
    );

    partStore->PageCollections = std::move(PageCollections);

    if (partStore->Blobs) {
        Y_ENSURE(partStore->Large, "Cannot use blobs without frames");

        partStore->Pseudo = new TPageCollection(partStore->Blobs);
    }

    auto overlay = TOverlay::Decode(Legacy, Opaque);

    PartView = { partStore, std::move(overlay.Screen), std::move(overlay.Slices) };

    LoaderEnv->ProvidePart(PartView.Part.Get());

    return {};
}

TLoader::TFetch TLoader::StageSliceBounds()
{
    Y_ENSURE(PartView, "Cannot generate bounds for a missing part");

    if (PartView.Slices) {
        TOverlay{ PartView.Screen, PartView.Slices }.Validate();
        return {};
    }

    LoaderEnv->EnsureNoNeedPages();

    TKeysLoader loader(PartView.Part.Get(), LoaderEnv.Get());

    if (auto run = loader.Do(PartView.Screen)) {
        LoaderEnv->EnsureNoNeedPages(); /* On success there shouldn't be left loads */
        PartView.Slices = std::move(run);
        TOverlay{ PartView.Screen, PartView.Slices }.Validate();

        return {};
    } else if (auto fetches = LoaderEnv->GetFetch()) {
        return fetches;
    } else {
        Y_TABLET_ERROR("Screen keys loader stalled without result");
    }
}

void TLoader::StageDeltas()
{
    Y_ENSURE(PartView, "Cannot apply deltas to a missing part");
    Y_ENSURE(PartView.Slices, "Missing slices in deltas stage");

    for (const TString& rawDelta : Deltas) {
        TOverlay overlay{ std::move(PartView.Screen), std::move(PartView.Slices) };

        overlay.ApplyDelta(rawDelta);

        PartView.Screen = std::move(overlay.Screen);
        PartView.Slices = std::move(overlay.Slices);
    }
}

TLoader::TFetch TLoader::StagePreloadData()
{
    auto partStore = PartView.As<TPartStore>();

    // V2 preload: one index format per part, so walk the current and historic B-trees for room 0 pages.
    if (partStore->IndexPages.HasBTree() && !BTreeGroupIndexes.empty() && BTreeGroupIndexes[0].HasRootV2())
    {
        if (PreloadBTreeWalkers.empty()) {
            auto addWalkers = [&](const auto& indexes, bool historic) {
                for (ui32 groupIndex : xrange(indexes.size())) {
                    if (indexes[groupIndex].HasRootV2()) {
                        auto& item = PreloadBTreeWalkers.emplace_back();
                        item.Walker = MakeHolder<TBTreePartWalker>();
                        item.Walker->Start(indexes[groupIndex]);
                        item.GroupId = NPage::TGroupId(groupIndex, historic);
                        item.SkipDataPages = groupIndex != 0;
                    }
                }
            };

            addWalkers(BTreeGroupIndexes, false);
            addWalkers(BTreeHistoricIndexes, true);
        }

        bool anyMissed = false;
        for (auto& item : PreloadBTreeWalkers) {
            if (!item.Walker) {
                continue;
            }

            if (item.Walker->Step(
                    PartView.Part.Get(), LoaderEnv.Get(), item.GroupId, item.SkipDataPages))
            {
                item.Walker.Reset();
            } else {
                anyMissed = true;
            }
        }

        if (anyMissed) {
            return LoaderEnv->GetFetch();
        }

        // All groups walked.
        PreloadBTreeWalkers.clear();
        return {};
    }

    // V1 path
    auto pageCollection = partStore->PageCollections[0]->PageCollection;
    auto total = pageCollection->MetaPages();
    auto* part = PartView.Part.Get();

    for (TPageId pageId : xrange(total)) {
        if (NPageCollection::IsDeadPage(*pageCollection, pageId)) {
            continue;
        }
        LoaderEnv->TryGetPage(part, pageCollection->GetLocation(pageId), {});
    }

    return LoaderEnv->GetFetch();
}

void TLoader::Save(TVector<NSharedCache::TEvResult::TLoaded>&& pages)
{
    if (Stage == EStage::PartView || Stage == EStage::Slice || Stage == EStage::PreloadData) {
        for (auto& page : pages) {
            LoaderEnv->Save(std::move(page));
        }
    } else {
        Y_TABLET_ERROR("Unexpected pages save on stage " << int(Stage));
    }
}

}
}
<<<<<<< HEAD
=======

void TLoader::TLoaderEnv::PrepareCollection(
    ui32 slot,
    TPageCollectionComponents& components,
    TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor)
{
    auto collection = MakeIntrusive<TPageCollection>(std::move(descriptor));
    for (auto& page : components.StickyPages) {
        collection->AddStickyPage(
            page.Location.Offset, page.Location.Size, NSharedCache::TSharedPageRef::MakePrivate(std::move(page.Data)));
    }
    for (auto& page : components.RegularPages) {
        collection->AddPage(
            page.Location.Offset, page.Location.Size, NSharedCache::TSharedPageRef::MakePrivate(std::move(page.Data)));
    }
    PageCollections[slot] = std::move(collection);
}

void TLoader::TLoaderEnv::Initialize(TPartSlots slots)
{
    Slots = slots;
    Y_ENSURE(PageCollections.size() >= Slots.SlotsCount());
    RetainedCollections = PageCollections;
    SavedPages.resize(Slots.SlotsCount());
    NeedPages.resize(Slots.SlotsCount());
}

TPartStore* TLoader::TLoaderEnv::CreatePart(TPart::TParams params, TPart::TStat stat)
{
    auto* partStore = new TPrivatePartStore(Collections().front()->PageCollection->Label(), std::move(params), stat);
    partStore->PageCollections = std::move(PageCollections);
    if (partStore->Blobs) {
        Y_ENSURE(partStore->Large, "Cannot use blobs without frames");
        partStore->Pseudo = new TPageCollection(partStore->Blobs);
    }
    return partStore;
}

void TLoader::TLoaderEnv::Save(NActors::IEventBase& event)
{
    auto& result = *CheckedCast<NSharedCache::TEvResult*>(&event);
    for (auto& page : result.Pages) {
        Save(std::move(page));
    }
}

} // namespace NTable
} // namespace NKikimr
>>>>>>> 93e25076a7b (LocalDB: Use page IDs in the private cache for V1 (#62480))
