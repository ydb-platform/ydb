#include <ydb/core/base/blobstorage_tablet_types.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/tablet_flat/flat_boot_switch.h>
#include <ydb/core/tablet_flat/flat_part_loader.h>
#include <ydb/core/tablet_flat/flat_part_index_iter_iface.h>
#include <ydb/core/tablet_flat/flat_part_writer.h>
#include <ydb/core/tablet_flat/flat_store_hotdog.h>
#include <ydb/core/tablet_flat/flat_writer_bundle.h>
#include <ydb/core/tablet_flat/test/libs/rows/cook.h>
#include <ydb/core/tablet_flat/test/libs/rows/layout.h>
#include <ydb/core/tablet_flat/test/libs/table/model/large.h>
#include <ydb/core/tablet_flat/test/libs/table/wrap_part.h>
#include <ydb/core/tablet_flat/test/libs/table/test_writer.h>
#include <ydb/core/tablet_flat/test/libs/table/test_wreck.h>
#include <ydb/core/testlib/actor_helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/map.h>
#include <util/string/join.h>

namespace NKikimr {
namespace NTable {

namespace {
    using namespace NTest;

    enum class EIndex {
        Flat,
        FlatAndV1,
        V1,
        V2,
        V2WithV1Shadow,
    };

    constexpr EIndex AllIndexes[] = { EIndex::Flat, EIndex::FlatAndV1, EIndex::V1, EIndex::V2, EIndex::V2WithV1Shadow };

    TVector<TPartLayout> IndexLayouts(bool separate) {
        TVector<TPartLayout> layouts;
        for (bool key : { false, true }) {
            for (bool groups : { false, true }) {
                layouts.push_back({ .SeparateDescriptorCollection = separate,
                    .KeyIndexInDescriptor = key, .GroupIndexesInDescriptor = groups });
            }
        }
        return layouts;
    }

    const auto SeparateLayouts = IndexLayouts(true);

    TString Describe(const TPartLayout& layout) {
        TStringBuilder out;
        out << "Layout{";
        if (layout.SeparateDescriptorCollection) {
            out << " SeparateDescriptorCollection";
        }
        if (!layout.KeyIndexInDescriptor) {
            out << " !KeyIndexInDescriptor";
        }
        if (!layout.GroupIndexesInDescriptor) {
            out << " !GroupIndexesInDescriptor";
        }
        out << " }";
        return out;
    }

    TString Describe(const TPartLayout& layout, EIndex index) {
        TStringBuf name;
        switch (index) {
            case EIndex::Flat: name = "Flat"; break;
            case EIndex::FlatAndV1: name = "FlatAndV1"; break;
            case EIndex::V1: name = "V1"; break;
            case EIndex::V2: name = "V2"; break;
            case EIndex::V2WithV1Shadow: name = "V2WithV1Shadow"; break;
        }
        return TStringBuilder() << Describe(layout) << " " << name;
    }

    void SetIndex(NPage::TConf& conf, EIndex index) {
        conf.WriteFlatIndex = index == EIndex::Flat || index == EIndex::FlatAndV1;
        conf.WriteBTreeIndexV1 = index == EIndex::V1 || index == EIndex::FlatAndV1 || index == EIndex::V2WithV1Shadow;
        conf.WriteBTreeIndexV2 = index == EIndex::V2 || index == EIndex::V2WithV1Shadow;
    }

    NPage::TConf MassConf(size_t groups, const TPartLayout& layout, EIndex index) {
        NPage::TConf conf{ true, 2 * 1024 };

        conf.Groups.resize(groups);
        for (size_t group : xrange(groups)) {
            conf.Group(group).BTreeIndexNodeTargetSize = 512; /* Should cover up/down moves */
        }
        conf.SmallEdge = 19;  /* Packed to page collection large cell values */
        conf.LargeEdge = 29;  /* Large values placed to single blobs */
        conf.SliceSize = conf.Group(0).PageSize * 4;
        conf.Layout = layout;
        SetIndex(conf, index);

        return conf;
    }

    const TMass& Mass() {
        static const TMass mass(new TModelStd(true), 6000);
        return mass;
    }

    TPartEggs MassEggs(const TPartLayout& layout, EIndex index) {
        return TPartCook::Make(Mass(), MassConf(Mass().Model->Scheme->Families.size(), layout, index));
    }

    // Keys with several versions to get historic groups with multi-level b-tree indexes
    const ui32 HistoryKeys = 200;

    ui32 VersionsCount(ui32 key) {
        return 1 + key % 3;
    }

    const TLayoutCook& HistoryLayout() {
        static const TLayoutCook lay = [] {
            TLayoutCook lay;
            lay
                .Col(0, 0, NScheme::NTypeIds::Uint32)
                .Col(0, 1, NScheme::NTypeIds::Uint64)
                .Col(1, 2, NScheme::NTypeIds::Uint64)
                .Col(2, 3, NScheme::NTypeIds::String)
                .Key({ 0 });
            return lay;
        }();
        return lay;
    }

    TRow HistoryRow(ui32 key, ui64 version) {
        return *TSchemedCookRow(*HistoryLayout()).Col(key, ui64(key) * 10 + version, version,
            TString("v") + ToString(version) + "_" + ToString(key));
    }

    TPartEggs HistoryEggs(const TPartLayout& layout, EIndex index) {
        NPage::TConf conf;
        conf.Groups.resize(3);
        for (ui32 group : xrange(3)) {
            conf.Group(group).PageRows = 2;
            conf.Group(group).BTreeIndexNodeKeysMin = conf.Group(group).BTreeIndexNodeKeysMax = 2;
        }
        conf.Layout = layout;
        SetIndex(conf, index);

        TPartCook cook(HistoryLayout(), conf);
        for (ui32 key : xrange(HistoryKeys)) {
            for (ui64 version = VersionsCount(key); version > 0; version--) {
                cook.Ver({ 0, version }).Add(HistoryRow(key, version));
            }
        }

        return cook.Finish();
    }

    bool IsDescriptorPage(EPage type) {
        return type == EPage::Schem2 || type == EPage::Frames || type == EPage::Globs || type == EPage::Bloom
            || type == EPage::GarbageStats || type == EPage::TxIdStats;
    }

    struct TRoomPages {
        ui32 Data = 0;
        ui32 Index = 0;
        ui32 Descriptor = 0;
    };

    TVector<TRoomPages> CountRoomPages(const NTest::TPartStore& part) {
        const auto& store = *part.Store;
        TVector<TRoomPages> rooms(store.GetOuterRoom());
        for (ui32 room : xrange(store.GetOuterRoom())) {
            for (TPageId pageId : xrange(store.PageCollectionPagesCount(room))) {
                auto type = store.GetPageType(room, pageId);
                if (type == EPage::DataPage) {
                    rooms[room].Data++;
                } else if (NPage::IsIndexPage(type)) {
                    rooms[room].Index++;
                } else if (IsDescriptorPage(type)) {
                    rooms[room].Descriptor++;
                } else {
                    UNIT_FAIL("Unexpected page type " << type << " in room " << room);
                }
            }
        }
        return rooms;
    }

    bool HasIndexLevels(const TPart& part, NPage::TGroupId groupId) {
        const auto& metas = groupId.IsHistoric() ? part.IndexPages.BTreeHistoric : part.IndexPages.BTreeGroups;
        return groupId.Index < metas.size() && metas[groupId.Index].LevelCount() > 0;
    }

    // Checks that every kind of pages is written to the page collection chosen by the part layout
    void CheckPlacement(const TPartEggs& eggs, const TPartEggs& oldEggs, const TPartLayout& layout, const TString& message) {
        const auto& part = *eggs.Lone();
        const auto& oldPart = *oldEggs.Lone();

        UNIT_ASSERT_C(part.Slots.GetLayout() == layout, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part.GroupsCount, oldPart.GroupsCount, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part.Store->GetOuterRoom(), part.GroupsCount + 1, message);

        const auto rooms = CountRoomPages(part);
        const auto oldRooms = CountRoomPages(oldPart);

        // Descriptor pages are only in the first page collection, along with indexes kept in it
        UNIT_ASSERT_VALUES_EQUAL_C(rooms[0].Data, 0, message);
        UNIT_ASSERT_VALUES_EQUAL_C(rooms[0].Descriptor, oldRooms[0].Descriptor, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part.Store->GetPageType(0, part.Store->PageCollectionPagesCount(0) - 1), EPage::Schem2, message);

        TSet<ui32> indexSlots;
        for (ui32 group : xrange(part.GroupsCount)) {
            const auto& room = rooms[group + 1];
            const bool inDescriptor = group == 0 ? layout.KeyIndexInDescriptor : layout.GroupIndexesInDescriptor;
            const bool hasIndexes = part.IndexPages.HasFlat()
                || HasIndexLevels(part, NPage::TGroupId(group)) || HasIndexLevels(part, NPage::TGroupId(group, true));

            UNIT_ASSERT_VALUES_EQUAL_C(part.DataSlot(NPage::TGroupId(group)), group + 1, message);
            UNIT_ASSERT_VALUES_EQUAL_C(part.DataSlot(NPage::TGroupId(group, true)), group + 1, message);
            const ui32 indexSlot = inDescriptor ? 0 : 1;
            UNIT_ASSERT_VALUES_EQUAL_C(part.IndexSlot(NPage::TGroupId(group)), indexSlot, message);
            UNIT_ASSERT_VALUES_EQUAL_C(part.IndexSlot(NPage::TGroupId(group, true)), indexSlot, message);

            UNIT_ASSERT_VALUES_EQUAL_C(room.Data, oldRooms[group].Data, message << " group " << group);
            UNIT_ASSERT_VALUES_EQUAL_C(room.Descriptor, 0, message << " group " << group);
            if (hasIndexes) {
                indexSlots.insert(indexSlot);
            }
        }
        ui32 indexPages = 0;
        for (ui32 slot : xrange(rooms.size())) {
            UNIT_ASSERT_VALUES_EQUAL_C(rooms[slot].Index > 0, indexSlots.contains(slot), message << " slot " << slot);
            indexPages += rooms[slot].Index;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(indexPages, oldRooms[0].Index, message);
    }

    // Reads every version of every key, historic versions are read through historic groups
    void CheckHistoryReads(TCheckIter& wrap) {
        ui32 step = 0;
        for (ui32 key : xrange(HistoryKeys)) {
            const ui64 newest = VersionsCount(key);
            wrap.To(++step).Seek(HistoryRow(key, newest), ESeek::Exact).Is(HistoryRow(key, newest)).IsVer({ 0, newest });
            for (ui64 version = newest - 1; version > 0; version--) {
                wrap.To(++step).Ver({ 0, version }).Is(HistoryRow(key, version)).IsVer({ 0, version });
            }
        }
    }

    void CheckHistoryReads(const TPartEggs& eggs, TAutoPtr<IPages> env, ui64 retries) {
        TCheckIter wrap(eggs, { env, retries });
        CheckHistoryReads(wrap);
    }

    TAutoPtr<IPages> FailEnv() {
        static TMersenne<ui64> rnd(666);
        return new TFailEnv<TMersenne<ui64>>(rnd, 0.25);
    }
}

Y_UNIT_TEST_SUITE(TPartLayout) {

    Y_UNIT_TEST(Placement) {
        for (EIndex index : AllIndexes) {
            const auto oldMass = MassEggs({ }, index);
            const auto oldHistory = HistoryEggs({ }, index);

            const auto& oldPart = *oldMass.Lone();
            UNIT_ASSERT(oldPart.Slots.GetLayout() == TPartLayout{ });
            UNIT_ASSERT_VALUES_EQUAL(oldPart.Store->GetOuterRoom(), oldPart.GroupsCount);

            for (const auto& layout : SeparateLayouts) {
                const auto message = Describe(layout, index);
                CheckPlacement(MassEggs(layout, index), oldMass, layout, "Mass " + message);
                CheckPlacement(HistoryEggs(layout, index), oldHistory, layout, "History " + message);
            }
        }
    }

    Y_UNIT_TEST(SlotLeaderGroup) {
        for (bool separate : { false, true }) {
            for (const auto& layout : IndexLayouts(separate)) {
                const TPartSlots slots(3, layout);
                const auto message = Describe(layout);
                const ui32 slotsCount = 3 + separate;
                UNIT_ASSERT_VALUES_EQUAL_C(slots.SlotsCount(), slotsCount, message);
                UNIT_ASSERT_VALUES_EQUAL_C(slots.OuterSlot(), slotsCount, message);
                for (ui32 group : xrange(3)) {
                    UNIT_ASSERT_VALUES_EQUAL_C(slots.SlotLeaderGroup(slots.DataSlot(NPage::TGroupId(group))), group, message);
                }
                UNIT_ASSERT_VALUES_EQUAL_C(slots.SlotLeaderGroup(slots.DescriptorSlot()), 0u, message);
            }
        }
    }

    Y_UNIT_TEST(Wreck) {
        for (EIndex index : { EIndex::V1, EIndex::V2, EIndex::V2WithV1Shadow }) {
            for (const auto& layout : SeparateLayouts) {
                Cerr << "Checking " << Describe(layout, index) << Endl;

                const auto eggs = MassEggs(layout, index);
                for (EWreck wreck : { EWreck::Cached, EWreck::Evicted, EWreck::Forward }) {
                    TWreck<TCheckIter, TPartEggs>(Mass(), 666).Do(wreck, eggs);
                }
            }
        }
    }

    Y_UNIT_TEST(History) {
        for (EIndex index : AllIndexes) {
            for (const auto& layout : SeparateLayouts) {
                const auto message = Describe(layout, index);
                Cerr << "Checking " << message << Endl;

                const auto eggs = HistoryEggs(layout, index);
                CheckHistoryReads(eggs, new TTestEnv, 0);
                CheckHistoryReads(eggs, FailEnv(), 66);
            }
        }
    }

    Y_UNIT_TEST(SharedPartKeepsAllIndexesWithLeaderData) {
        for (const auto& layout : IndexLayouts(false)) {
            const auto eggs = MassEggs(layout, EIndex::V1);
            const auto& part = *eggs.Lone();
            const auto rooms = CountRoomPages(part);
            UNIT_ASSERT_VALUES_EQUAL(rooms.size(), part.GroupsCount);
            UNIT_ASSERT(rooms[0].Index > 0);
            for (ui32 group : xrange(part.GroupsCount)) {
                UNIT_ASSERT_VALUES_EQUAL(part.IndexSlot(NPage::TGroupId(group)), 0u);
                UNIT_ASSERT_VALUES_EQUAL(part.DataSlot(NPage::TGroupId(group)), group);
                if (group) {
                    UNIT_ASSERT_VALUES_EQUAL(rooms[group].Index, 0u);
                }
            }
        }
    }

    Y_UNIT_TEST(SingleGroupKeepsExistingAbi) {
        TLayoutCook lay;
        lay.Col(0, 0, NScheme::NTypeIds::Uint32).Col(0, 1, NScheme::NTypeIds::Uint64).Key({ 0 });
        for (auto codec : { NPage::ECodec::Plain, NPage::ECodec::ZSTD }) {
            NPage::TConf conf;
            conf.Layout.SeparateDescriptorCollection = true;
            conf.WriteFlatIndex = false;
            conf.Group(0).Codec = codec;
            conf.Group(0).ForceCompression = true;
            TPartCook cook(lay, conf);
            for (ui32 key : xrange(20)) {
                cook.Add(*TSchemedCookRow(*lay).Col(key, ui64(key)));
            }
            const auto eggs = cook.Finish();
            const auto& part = *eggs.Lone();
            const auto* raw = part.Store->GetMeta();
            UNIT_ASSERT(raw);
            NProto::TRoot root;
            UNIT_ASSERT(root.ParseFromArray(raw->data(), raw->size()));
            UNIT_ASSERT_VALUES_EQUAL(root.GetEvol().GetTail(), codec == NPage::ECodec::ZSTD ? 32u : 31u);
            UNIT_ASSERT(!part.Slots.GetLayout().LegacyGroupIndexPlacement);
            UNIT_ASSERT_VALUES_EQUAL(part.IndexSlot({}), 1u);
        }
    }

    Y_UNIT_TEST(FlatIndexIncompatibleWithBTreeV2) {
        auto conf = MassConf(Mass().Model->Scheme->Families.size(), SeparateLayouts[0], EIndex::V2);
        conf.WriteFlatIndex = true;
        UNIT_ASSERT_EXCEPTION_CONTAINS(TPartCook::Make(Mass(), conf), yexception,
            "V2 b-tree index replaces the flat index");
    }
}

namespace {
    using namespace NTabletFlatExecutor;

    // Part written by the production page collections writer
    struct TBundlePart {
        TIntrusiveConstPtr<TRowScheme> Scheme;
        NWriter::TBundle::TResult Result;
        TVector<TRow> Rows; // newest versions of keys, in key order
        TVector<NPageCollection::TGlob> Writes;
    };

    // Forwards pages to the bundle and patches the root of the part, to get parts the writer refuses to write
    class TRootPatcher : public IPageWriter {
    public:
        TRootPatcher(IPageWriter& pager, std::function<void(NProto::TRoot&)> patch)
            : Pager(pager)
            , Patch(std::move(patch))
        { }

        TPageLocation Write(TSharedData page, EPage type, ui32 group) override {
            return Pager.Write(std::move(page), type, group);
        }

        TPageId WriteOuter(TSharedData page) override {
            return Pager.WriteOuter(std::move(page));
        }

        void WriteInplace(TPageId page, TArrayRef<const char> body) override {
            NProto::TRoot root;
            Y_ENSURE(root.ParseFromArray(body.data(), body.size()));
            Patch(root);
            Pager.WriteInplace(page, root.SerializeAsString());
        }

        NPageCollection::TGlobId WriteLarge(TString blob, ui64 ref) override {
            return Pager.WriteLarge(std::move(blob), ref);
        }

        void Finish(TString overlay) override {
            Pager.Finish(std::move(overlay));
        }

        ui32 GetLastWrittenPageId(ui32 group) const noexcept override {
            return Pager.GetLastWrittenPageId(group);
        }

    private:
        IPageWriter& Pager;
        const std::function<void(NProto::TRoot&)> Patch;
    };

    TBundlePart WriteBundlePart(const TPartLayout& layout, EIndex index, std::optional<ui32> tierGroup,
            std::function<void(NProto::TRoot&)> patchRoot = { }, bool withOuter = true,
            std::function<void(NPage::TConf&)> configure = { }) {
        const auto& lay = HistoryLayout();

        NPage::TConf conf;
        conf.Groups.resize(3);
        for (ui32 group : xrange(3)) {
            conf.Group(group).PageRows = 2;
            conf.Group(group).BTreeIndexNodeKeysMin = conf.Group(group).BTreeIndexNodeKeysMax = 2;
        }
        // Values of keys 10..99 are packed to the outer page collection, values of keys 100..199 are external blobs
        conf.SmallEdge = 5;
        conf.LargeEdge = 6;
        if (!withOuter) {
            conf.SmallEdge = conf.LargeEdge;
        }
        conf.Layout = layout;
        SetIndex(conf, index);
        if (configure) {
            configure(conf);
        }

        const TPartSlots slots(conf.Groups.size(), layout);

        NWriter::TConf writerConf;
        writerConf.Slots = { { 1, 11 }, { 2, tierGroup.value_or(12) }, { 3, tierGroup.value_or(13) } };
        if (tierGroup) {
            writerConf.PageTableChannel = 1;
        }
        writerConf.Groups.resize(slots.SlotsCount());
        for (ui32 slot : xrange(slots.SlotsCount())) {
            // Descriptor pages go to channel 1, group pages to channel 2
            writerConf.Groups[slot].Channel = layout.SeparateDescriptorCollection && slot != slots.DescriptorSlot() ? 2 : 1;
            // Keep data pages and non-sticky flat indexes in the bundle result to serve loader fetches.
            writerConf.Groups[slot].Cache = NPage::ECache::Once;
            writerConf.Groups[slot].CacheMode = NPage::ECacheMode::TryKeepInMemory;
        }
        writerConf.BlobsChannels = { 3 };
        writerConf.OuterChannel = 3;
        writerConf.ChannelsShares = NUtil::TChannelsShares({ { 3, 1.0f } });
        writerConf.WriteBTreeIndexV1 = conf.WriteBTreeIndexV1;
        writerConf.WriteBTreeIndexV2 = conf.WriteBTreeIndexV2;
        writerConf.StickyFlatIndex = !(conf.WriteBTreeIndexV1 || conf.WriteBTreeIndexV2);

        NWriter::TBundle bundle(TLogoBlobID(1, 3, 7, 0, 0, 0), writerConf);

        TBundlePart result;
        result.Scheme = lay.RowScheme();

        const auto tags = result.Scheme->Tags();
        std::optional<TRootPatcher> patcher;
        if (patchRoot) {
            patcher.emplace(bundle, std::move(patchRoot));
        }
        TPartWriter writer(new TPartScheme(result.Scheme->Cols), tags,
            patcher ? static_cast<IPageWriter&>(*patcher) : static_cast<IPageWriter&>(bundle), conf, TEpoch::Zero());

        auto toState = [&](const TRow& row) {
            TRowState state(tags.size());
            state.Touch(ERowOp::Upsert);
            for (const auto& value : *row) {
                auto* info = TRowTool(*result.Scheme).ColFor(value);
                if (!info->IsKey()) {
                    state.Set(std::find(tags.begin(), tags.end(), value.Tag) - tags.begin(), value.Op, value.Cell);
                }
            }
            return state;
        };

        for (ui32 key : xrange(HistoryKeys)) {
            const TCell keyCell = TCell::Make(key);
            writer.BeginKey({ &keyCell, 1 });
            for (ui64 version = VersionsCount(key); version > 0; version--) {
                writer.AddKeyVersion(toState(HistoryRow(key, version)), TRowVersion(0, version));
            }
            writer.EndKey();
            result.Rows.push_back(HistoryRow(key, VersionsCount(key)));
        }
        writer.Finish();

        auto results = bundle.Results();
        UNIT_ASSERT_VALUES_EQUAL(results.size(), 1u);
        result.Result = std::move(results[0]);
        if (tierGroup) {
            result.Writes = bundle.GetBlobsToSave();
        }
        return result;
    }

    NProto::TRoot ReadBundleRoot(const TBundlePart& bundlePart) {
        const auto* packet = CheckedCast<const NPageCollection::TPageCollection*>(
            bundlePart.Result.PageCollections[0].PageCollection.Get());
        const auto& meta = packet->Meta;
        const TPageId scheme = meta.TotalPages() - 1;
        UNIT_ASSERT_VALUES_EQUAL(EPage(meta.GetPageType(scheme)), EPage::Schem2);
        const auto inplace = meta.GetPageInplaceData(scheme);
        NProto::TRoot root;
        UNIT_ASSERT(root.ParseFromArray(inplace.data(), inplace.size()));
        return root;
    }

    class TBundlePages final : public IPages {
    public:
        explicit TBundlePages(const TBundlePart& bundlePart)
            : Pages(bundlePart.Result.PageCollections.size())
        {
            for (ui32 slot : xrange(Pages.size())) {
                const auto& collection = bundlePart.Result.PageCollections[slot];
                for (const auto* pages : { &collection.RegularPages, &collection.StickyPages }) {
                    for (const auto& page : *pages) {
                        Pages[slot][page.Location.Offset] = page.Data;
                    }
                }
            }
        }

        TResult Locate(const TMemTable*, ui64, ui32) override {
            UNIT_FAIL("Unexpected memtable blob");
            return {};
        }

        TResult Locate(const TPart*, ui64, ELargeObj) override {
            UNIT_FAIL("All fixture values must be inline");
            return {};
        }

        const TSharedData* TryGetPage(const TPart* part, const TPageLocation& location, TGroupId group) override {
            return GetPage(part->DataSlot(group), location);
        }

        const TSharedData* TryGetIndexPage(const TPart* part, const TPageLocation& location, TGroupId group) override {
            return GetPage(part->IndexSlot(group), location);
        }

    private:
        const TSharedData* GetPage(ui32 slot, const TPageLocation& location) const {
            const auto& pages = Pages.at(slot);
            const auto it = pages.find(location.Offset);
            UNIT_ASSERT_C(it != pages.end(), "Missing fixture page " << location << " in slot " << slot);
            return &it->second;
        }

        TVector<THashMap<NPage::TPageOffset, TSharedData>> Pages;
    };

    void CheckBundleHistoryReads(const TBundlePart& bundlePart, const TPartView& partView) {
        TPartEggs eggs;
        eggs.Scheme = bundlePart.Scheme;
        TRun run(*eggs.Scheme->Keys);
        for (const auto& slice : *partView.Slices) {
            const auto hint = run.FindInsertHint(partView.Part.Get(), slice);
            UNIT_ASSERT(hint.second);
            run.Insert(hint.first, partView.Part, slice);
        }
        TCheckIter wrap(eggs, { new TBundlePages(bundlePart), 0 }, run);
        CheckHistoryReads(wrap);
    }

    struct TLoadStats {
        ui32 Fetches = 0;
        TSet<ui32> FetchedSlots;
        ui32 CreatedParts = 0;
        ui32 SavedReplies = 0;
        TMap<ui32, TVector<bool>> IndexSelections;
    };

    class TTrackedLoaderEnv : public NTable::TLoader::TLoaderEnv {
    public:
        TTrackedLoaderEnv(TVector<TIntrusivePtr<NTable::TLoader::TPageCollection>> collections, TLoadStats& stats)
            : TLoaderEnv(std::move(collections))
            , Stats(stats)
        {}

        NTable::TPartStore* CreatePart(NTable::TPart::TParams params, NTable::TPart::TStat stat) override {
            ++Stats.CreatedParts;
            return TLoaderEnv::CreatePart(std::move(params), stat);
        }

        void Save(NActors::IEventBase& event) override {
            ++Stats.SavedReplies;
            TLoaderEnv::Save(event);
        }

        void SetSkipBTreeIndexV1Shadow(ui32 slot, bool skip) override {
            Stats.IndexSelections[slot].push_back(skip);
            TLoaderEnv::SetSkipBTreeIndexV1Shadow(slot, skip);
        }

    private:
        TLoadStats& Stats;
    };

    // Serves fetches from the written pages, optionally reusing page collections with cached pages
    TPartView LoadBundlePart(
        const TBundlePart& bundlePart,
        bool withSlices,
        bool preloadData,
        TLoadStats& stats,
        ui32 dropSlots = 0,
        const TPartView& cachedPart = {},
        bool injectedEnvironment = false,
        bool prepareRootFirst = false,
        bool reloadDescriptors = false)
    {
        const auto& result = bundlePart.Result;

        TVector<THashMap<NPage::TPageOffset, TSharedData>> pages(result.PageCollections.size());
        TVector<TIntrusivePtr<NTable::TLoader::TPageCollection>> collections;
        for (ui32 slot : xrange(result.PageCollections.size())) {
            const auto& written = result.PageCollections[slot];
            for (const auto* loaded : { &written.RegularPages, &written.StickyPages }) {
                for (const auto& page : *loaded) {
                    pages[slot][page.Location.Offset] = page.Data;
                }
            }
            collections.push_back(cachedPart ? cachedPart.As<NTable::TPrivatePartStore>()->PageCollections[slot]
                : MakeIntrusive<NTable::TLoader::TPageCollection>(written.PageCollection));
        }
        collections.resize(collections.size() - dropSlots);

        TPartComponents components{
            .PageCollectionComponents = TVector<TPageCollectionComponents>(collections.size()),
            .Opaque = withSlices ? result.Overlay : TString(),
            .Epoch = TEpoch::Max(),
        };
        if (reloadDescriptors) {
            UNIT_ASSERT(!cachedPart);
            for (ui32 slot : xrange(collections.size())) {
                const auto* packet = CheckedCast<const NPageCollection::TPageCollection*>(
                    collections[slot]->PageCollection.Get());
                auto& component = components.PageCollectionComponents[slot];
                component.Id = packet->GetId();
                component.RawMeta = packet->Meta.Raw;
            }
            collections.clear();
        }

        THolder<NTable::TLoader::IEnv> environment;
        if (injectedEnvironment) {
            environment = MakeHolder<TTrackedLoaderEnv>(std::move(collections), stats);
        } else {
            environment = MakeHolder<NTable::TLoader::TLoaderEnv>(std::move(collections));
        }
        NTable::TLoader loader(std::move(environment), std::move(components));
        if (prepareRootFirst) {
            loader.PrepareRoot();
            loader.PrepareRoot();
        }

        while (auto fetch = loader.Run({ .PreloadIndex = true, .PreloadData = preloadData })) {
            stats.Fetches++;

            ui32 slot = Max<ui32>();
            for (ui32 i : xrange(result.PageCollections.size())) {
                if (result.PageCollections[i].PageCollection->Label() == fetch.PageCollection->Label()) {
                    slot = i;
                }
            }
            UNIT_ASSERT_C(slot != Max<ui32>(), "Fetch from an unknown page collection " << fetch.PageCollection->Label());
            stats.FetchedSlots.insert(slot);

            TVector<NSharedCache::TEvResult::TLoaded> loaded;
            for (const auto& location : fetch.Pages) {
                auto* data = pages[slot].FindPtr(location.Offset);
                UNIT_ASSERT_C(data, "Fetch of an unknown page " << location << " of page collection " << slot);
                loaded.emplace_back(location.Offset, location.Size, NSharedCache::TSharedPageRef::MakePrivate(*data));
            }
            NSharedCache::TEvResult reply(std::move(fetch.PageCollection), NKikimrProto::OK, 0);
            reply.Pages = std::move(loaded);
            loader.Save(reply);
        }

        return loader.Result();
    }

    void CheckLoadedPart(const TBundlePart& bundlePart, const TPartView& partView, const TPartLayout& layout,
            const TString& message, bool withOuter = true) {
        const auto* part = partView.As<NTable::TPartStore>();
        UNIT_ASSERT_C(part, message);
        UNIT_ASSERT_C(part->Slots.GetLayout() == layout, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part->GroupsCount, 3u, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part->HistoricGroupsCount, 3u, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part->Stat.Rows, HistoryKeys, message);

        // Outer values are in the last page collection, frames and globs of large values are in the descriptor
        UNIT_ASSERT_VALUES_EQUAL_C(part->GetPageCollectionCount(), part->Slots.SlotsCount() + withOuter, message);
        UNIT_ASSERT_VALUES_EQUAL_C(part->OuterSlot(), part->Slots.SlotsCount(), message);
        UNIT_ASSERT_VALUES_EQUAL_C(bool(part->Small), withOuter, message);
        UNIT_ASSERT_C(part->Large && part->Blobs && part->GetPseudoPageCollection(), message);

        // Slices are built from the first and the last keys of data pages
        UNIT_ASSERT_C(partView.Slices && partView.Slices->size() == 1, message);
        const auto& keyDefaults = *bundlePart.Scheme->Keys;
        const auto& slice = partView.Slices->front();
        TRowTool tool(*bundlePart.Scheme);
        UNIT_ASSERT_VALUES_EQUAL_C(slice.FirstRowId, 0u, message);
        UNIT_ASSERT_VALUES_EQUAL_C(slice.LastRowId, HistoryKeys - 1, message);
        UNIT_ASSERT_C(CompareTypedCellVectors(slice.FirstKey.GetCells().data(), tool.KeyCells(bundlePart.Rows.front()).data(),
            keyDefaults.Types.data(), keyDefaults.Size()) == 0, message);
        UNIT_ASSERT_C(CompareTypedCellVectors(slice.LastKey.GetCells().data(), tool.KeyCells(bundlePart.Rows.back()).data(),
            keyDefaults.Types.data(), keyDefaults.Size()) == 0, message);
    }
}

Y_UNIT_TEST_SUITE(TPartLayoutLoader) {
    using NTabletFlatExecutor::TPageCollectionProtoHelper;

    void CheckTierPageCollectionPlacement(ui32 coldGroup) {
        const ui32 hotGroup = 11;
        for (const auto& layout : SeparateLayouts) {
            const auto part = WriteBundlePart(layout, EIndex::Flat, coldGroup);
            TLoadStats stats;
            auto view = LoadBundlePart(part, true, false, stats);
            CheckLoadedPart(part, view, layout, Describe(layout));
            const auto& store = *view.As<NTable::TPartStore>();

            THashMap<TLogoBlobID, const NPageCollection::TGlob*> writes;
            for (const auto& write : part.Writes) {
                UNIT_ASSERT(writes.emplace(write.GId.Logo, &write).second);
            }
            auto checkWrite = [&](const NPageCollection::TGlobId& glob, ui32 group, ui8 channel) {
                UNIT_ASSERT_VALUES_EQUAL(glob.Group, group);
                UNIT_ASSERT_VALUES_EQUAL(glob.Logo.Channel(), channel);
                UNIT_ASSERT_VALUES_EQUAL(writes.at(glob.Logo)->GId.Group, group);
            };

            NKikimrExecutorFlat::TBundle hotBundle;
            TPageCollectionProtoHelper(true).Do(&hotBundle, view);
            const auto components = TPageCollectionProtoHelper::MakePageCollectionComponents(hotBundle);
            UNIT_ASSERT_VALUES_EQUAL(components.PageCollectionComponents.size(), part.Result.PageCollections.size());
            for (ui32 slot : xrange(components.PageCollectionComponents.size())) {
                const bool descriptor = slot == store.Slots.DescriptorSlot();
                const auto& proto = hotBundle.GetPageCollections(slot);
                UNIT_ASSERT_VALUES_EQUAL(proto.HasDataGroup(), !descriptor);
                const auto& component = components.PageCollectionComponents[slot];
                const auto& metaId = component.Id.LargeGlobId;
                NPageCollection::TLargeGlobIdRestoreState restored(metaId);
                for (const auto& id : restored.GetBlobs()) {
                    checkWrite({id, metaId.Group}, hotGroup, 1);
                    restored.Apply(id, writes.at(id)->Data);
                }
                UNIT_ASSERT(restored);
                const auto raw = restored.ExtractSharedData();
                UNIT_ASSERT_VALUES_EQUAL(TStringBuf(raw.data(), raw.size()), proto.GetMeta());
                const auto meta = component.OpenMeta();
                UNIT_ASSERT(meta.Blobs());
                const ui8 channel = descriptor ? 1 : slot == store.OuterSlot() ? 3 : 2;
                UNIT_ASSERT_VALUES_EQUAL(store.GetSlotChannel(slot), channel);
                for (ui32 blob : xrange(meta.Blobs().size())) {
                    checkWrite(meta.Glob(blob), descriptor ? hotGroup : coldGroup, channel);
                }
            }

            for (ui32 group : xrange(store.GroupsCount)) {
                const NPage::TGroupId groupId(group);
                const auto& index = *store.GetPageCollection(store.IndexSlot(groupId));
                const auto page = view->IndexPages.GetFlat(groupId);
                UNIT_ASSERT_VALUES_EQUAL(index.Page(page).Type, ui32(EPage::FlatIndex));
                const bool hot = group == 0 ? layout.KeyIndexInDescriptor : layout.GroupIndexesInDescriptor;
                checkWrite(index.Glob(index.Bounds(page).Lo.Blob), hot ? hotGroup : coldGroup, hot ? 1 : 2);
            }
            UNIT_ASSERT(view->Blobs->Total() > 0);
            for (ui32 blob : xrange(view->Blobs->Total())) {
                checkWrite(view->Blobs->Glob(blob), coldGroup, 3);
            }
        }
    }

    Y_UNIT_TEST(HotPageTablesForBlobDepotCollections) {
        CheckTierPageCollectionPlacement(TGroupID(EGroupConfigurationType::Virtual, 1, 12).GetRaw());
    }

    Y_UNIT_TEST(HotPageTablesForPhysicalGroups) {
        CheckTierPageCollectionPlacement(12);
    }

    Y_UNIT_TEST(UnloadedPartPreservesPageCollectionDataGroups) {
        constexpr ui32 hotGroup = 11;
        // The descriptor shares its metadata group. The two payloads use different groups, including valid group 0.
        const TVector<ui32> groups{hotGroup, 12, 0};
        TPartComponents components{.Epoch = TEpoch::FromIndex(1)};
        for (ui32 slot : xrange(groups.size())) {
            const NPageCollection::TLargeGlobId metaId(hotGroup, TLogoBlobID(1, 2, 3, 1, 16, slot));
            components.PageCollectionComponents.push_back({.Id = {metaId, groups[slot]}});
        }

        NKikimrExecutorFlat::TLogTableSnap snap;
        TPageCollectionProtoHelper::Snap(&snap, components, 101, 1);
        NKikimrExecutorFlat::TLogTableSnap restored;
        UNIT_ASSERT(restored.ParseFromString(snap.SerializeAsString()));
        NTabletFlatExecutor::NBoot::TSwitch change;
        change.Init(restored);
        UNIT_ASSERT_VALUES_EQUAL(change.Bundles.size(), 1u);
        auto& bundle = change.Bundles.front();
        TIntrusiveConstPtr<TColdPart> cold = new TColdPartStore(
            std::move(bundle.PageCollections), std::move(bundle.Legacy), std::move(bundle.Opaque), bundle.Epoch);

        NKikimrExecutorFlat::TBundle borrowed;
        TPageCollectionProtoHelper(false).Do(&borrowed, cold);
        const auto loan = TPageCollectionProtoHelper::MakePageCollectionComponents(borrowed, /* unsplit */ true);
        UNIT_ASSERT_VALUES_EQUAL(loan.PageCollectionComponents.size(), groups.size());
        for (ui32 slot : xrange(groups.size())) {
            const auto& proto = borrowed.GetPageCollections(slot);
            UNIT_ASSERT(!proto.HasMeta());
            UNIT_ASSERT_VALUES_EQUAL(proto.HasDataGroup(), groups[slot] != hotGroup);
            const auto& id = loan.PageCollectionComponents[slot].Id;
            UNIT_ASSERT(id.LargeGlobId == components.PageCollectionComponents[slot].Id.LargeGlobId);
            UNIT_ASSERT_VALUES_EQUAL(id.DataGroup, groups[slot]);
        }

        borrowed.MutablePageCollections(1)->SetDataGroup(NPageCollection::TLargeGlobId::InvalidGroup);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TPageCollectionProtoHelper::MakePageCollectionComponents(borrowed),
            yexception, "Invalid page collection data group");
    }

    Y_UNIT_TEST(LegacyMetaIdResolvesBothGroups) {
        const TLogoBlobID label(1, 2, 3, 1, 16, 0);
        NKikimrExecutorFlat::TLogTableSnap snap;
        snap.SetTable(101);
        LogoBlobIDFromLogoBlobID(label, snap.AddBundles()->AddPageCollections()->AddMetaId());

        NTabletFlatExecutor::NBoot::TSwitch change;
        change.Init(snap);
        auto& bundle = change.Bundles.at(0);
        bundle.AddGroups([&](const TLogoBlobID& id) {
            UNIT_ASSERT_VALUES_EQUAL(id, label);
            return 13u;
        });
        const auto& id = bundle.PageCollections.at(0);
        UNIT_ASSERT_VALUES_EQUAL(id.LargeGlobId.Group, 13u);
        UNIT_ASSERT_VALUES_EQUAL(id.DataGroup, 13u);
    }

    Y_UNIT_TEST(WriterAndReloadUseSamePageAddressing) {
        using NPageCollection::EPageAddressing;
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableDataTiering(false);
        actorSystem.AppData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        actorSystem.AppData.FeatureFlags.SetEnableLocalDBFlatIndex(true);
        actorSystem.AppData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(false);

        const auto& layout = SeparateLayouts.front();
        for (EIndex index : AllIndexes) {
            const auto bundle = WriteBundlePart(layout, index, std::nullopt);
            TLoadStats stats;
            const auto part = LoadBundlePart(bundle, false, true, stats, 0, {}, false, false, true);
            CheckLoadedPart(bundle, part, layout, Describe(layout, index));
            UNIT_ASSERT_GT(stats.Fetches, 0);

            const bool hasV2 = index == EIndex::V2 || index == EIndex::V2WithV1Shadow;
            if (hasV2) {
                const auto& root = part->IndexPages.BTreeGroups.front();
                UNIT_ASSERT_VALUES_EQUAL(root.HasRootV1(), index == EIndex::V2WithV1Shadow);
                UNIT_ASSERT_VALUES_EQUAL(root.HasRootV2(), index == EIndex::V2);
            }
            const auto* store = part.As<NTable::TPartStore>();
            UNIT_ASSERT(
                store->GetPseudoPageCollection()->GetPageAddressing()
                == EPageAddressing::PageIndex);
            for (ui32 slot : xrange(bundle.Result.PageCollections.size())) {
                const auto& written = bundle.Result.PageCollections[slot];
                const auto* reloaded = part->GetPageCollection(slot);
                const bool indexed = !hasV2 || slot == part->OuterSlot();
                const auto expected =
                    indexed ? EPageAddressing::PageIndex : EPageAddressing::ByteOffset;
                UNIT_ASSERT(reloaded != written.PageCollection.Get());
                UNIT_ASSERT(reloaded->GetPageAddressing() == expected);
                UNIT_ASSERT(written.PageCollection->GetPageAddressing() == expected);
                for (ui32 page : xrange(reloaded->MetaPages())) {
                    if (reloaded->Page(page).Type == ui32(EPage::Skip)) {
                        continue;
                    }
                    const auto location = reloaded->GetLocation(page);
                    UNIT_ASSERT_VALUES_EQUAL(location, written.PageCollection->GetLocation(page));
                    UNIT_ASSERT_VALUES_EQUAL(location.Offset.IsPageIndex(), indexed);
                    const auto byId = reloaded->Bounds(page);
                    const auto byKey = reloaded->Bounds(location);
                    UNIT_ASSERT_VALUES_EQUAL(byId.Bytes, byKey.Bytes);
                    UNIT_ASSERT_VALUES_EQUAL(byId.Lo.Blob, byKey.Lo.Blob);
                    UNIT_ASSERT_VALUES_EQUAL(byId.Lo.Skip, byKey.Lo.Skip);
                    UNIT_ASSERT_VALUES_EQUAL(byId.Up.Blob, byKey.Up.Blob);
                    UNIT_ASSERT_VALUES_EQUAL(byId.Up.Skip, byKey.Up.Skip);
                }
                if (indexed) {
                    for (const auto* pages : { &written.RegularPages, &written.StickyPages }) {
                        for (const auto& page : *pages) {
                            UNIT_ASSERT_VALUES_EQUAL(
                                page.Location, reloaded->GetLocation(page.Location.GetPageIndex()));
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(MetadataRestoreCanBeInitializedWhenRawIOIsRequested) {
        const auto bundlePart = WriteBundlePart(SeparateLayouts.front(), EIndex::V2, std::nullopt);
        const auto& packet = *CheckedCast<const NPageCollection::TPageCollection*>(
            bundlePart.Result.PageCollections[0].PageCollection.Get());
        NPageCollection::TLargeGlobIdRestoreState restore;
        restore = NPageCollection::TLargeGlobIdRestoreState(packet.LargeGlobId);
        UNIT_ASSERT(!restore);
        size_t offset = 0;
        for (const auto& id : restore.GetBlobs()) {
            restore.Apply(id, TString(packet.Meta.Raw.data() + offset, id.BlobSize()));
            offset += id.BlobSize();
        }
        UNIT_ASSERT(restore);
        const auto data = restore.ExtractSharedData();
        UNIT_ASSERT_VALUES_EQUAL(data.size(), packet.Meta.Raw.size());
        UNIT_ASSERT_VALUES_EQUAL(
            TStringBuf(data.data(), data.size()), TStringBuf(packet.Meta.Raw.data(), packet.Meta.Raw.size()));
    }

    Y_UNIT_TEST(LegacyMetadataPhaseOwnsProgressAndCancellation) {
        struct THost {
            void LoadRawMetadata(ui32 slot, const NPageCollection::TLargeGlobId&) {
                Slots.push_back(slot);
            }

            bool SendMetadataRequest(ui32, const void*, THolder<NActors::IEventBase>) {
                UNIT_FAIL("Legacy metadata must use raw reads");
                return false;
            }

            void SendMetadataUpdate(THolder<NActors::IEventBase>) {
                UNIT_FAIL("Legacy metadata must not send cache updates");
            }

            TVector<ui32> Slots;
        };

        const auto bundlePart = WriteBundlePart(SeparateLayouts.front(), EIndex::V2, std::nullopt);
        const auto& written = bundlePart.Result.PageCollections;
        UNIT_ASSERT(written.size() > 2);
        TVector<TIntrusivePtr<NTable::TLoader::TPageCollection>> collections(written.size());
        collections[0] = MakeIntrusive<NTable::TLoader::TPageCollection>(written[0].PageCollection);
        TVector<TSharedData> raw;
        TPartComponents components{
            .PageCollectionComponents = TVector<TPageCollectionComponents>(written.size()),
            .Epoch = TEpoch::Max(),
        };
        for (ui32 slot = 0; slot < written.size(); ++slot) {
            const auto& packet =
                *CheckedCast<const NPageCollection::TPageCollection*>(written[slot].PageCollection.Get());
            components.PageCollectionComponents[slot].Id = packet.GetId();
            raw.push_back(packet.Meta.Raw);
        }
        components.PageCollectionComponents[1].RawMeta = raw[1];
        written[0].PageCollection->SetSkipBTreeIndexV1Shadow(true);
        auto environment = MakeHolder<NTable::TLoader::TLoaderEnv>(std::move(collections));
        THost host;
        const TMetadataLoadContext context(host, nullptr, {}, 19, NTabletFlatExecutor::NBlockIO::EPriority::Fast);
        NTable::TLoader loader(std::move(environment), std::move(components));
        UNIT_ASSERT(loader.BeginMetadata(context));
        UNIT_ASSERT(written[0].PageCollection->SkipBTreeIndexV1Shadow());
        const auto requested = host.Slots;
        UNIT_ASSERT_VALUES_EQUAL(requested.size(), written.size() - 2);
        for (ui32 index = 0; index < requested.size(); ++index) {
            UNIT_ASSERT_VALUES_EQUAL(requested[index], index + 2);
        }
        UNIT_ASSERT(!loader.BeginMetadata(context));
        UNIT_ASSERT(host.Slots == requested);
        UNIT_ASSERT(!loader.MetadataReady());
        for (ui32 index = requested.size(); index--;) {
            const auto slot = requested[index];
            const auto result = loader.SaveMetadata(slot, raw[slot]);
            UNIT_ASSERT(result == (index ? EMetadataLoadResult::Pending : EMetadataLoadResult::Ready));
            UNIT_ASSERT(loader.SaveMetadata(slot, raw[slot]) == EMetadataLoadResult::Ignored);
        }
        UNIT_ASSERT(loader.MetadataReady());
        loader.CancelMetadata();
        loader.CancelMetadata();
        UNIT_ASSERT(!loader.BeginMetadata(context));
        UNIT_ASSERT(!loader.MetadataReady());
        UNIT_ASSERT(host.Slots == requested);
        UNIT_ASSERT(loader.SaveMetadata(2, raw[2]) == EMetadataLoadResult::Ignored);
    }

    Y_UNIT_TEST(MetadataRootCallbackAppliesSelectionToLaterSlots) {
        struct THost {
            void LoadRawMetadata(ui32, const NPageCollection::TLargeGlobId&) {
                UNIT_FAIL("This metadata policy uses prepared descriptors");
            }

            bool SendMetadataRequest(ui32, const void*, THolder<NActors::IEventBase>) {
                return true;
            }

            void SendMetadataUpdate(THolder<NActors::IEventBase>) {}
        };

        class TMetadataEnv : public NTable::TLoader::TLoaderEnv {
        public:
            TMetadataEnv(
                TVector<TIntrusivePtr<NTable::TLoader::TPageCollection>> collections, TPageCollectionComponents ready)
                : TLoaderEnv(std::move(collections))
                , Ready(std::move(ready))
            {}

            bool BeginMetadata(TArrayRef<TPageCollectionComponents>, const TMetadataLoadContext&,
                TFunctionRef<bool()> prepareRoot) override {
                Outer = prepareRoot();
                return true;
            }

            EMetadataLoadResult AcceptMetadata(ui32 slot, const NTabletFlatExecutor::TPageCacheMetadataResult&,
                NActors::IEventBase&, const TMetadataLoadContext&, TFunctionRef<bool()> prepareRoot) override {
                PrepareCollection(
                    slot, Ready,
                    Ready.MakePageCollection(NPageCollection::EPageAddressing::ByteOffset));
                GetCollection(slot)->SetSkipBTreeIndexV1Shadow(true);
                UNIT_ASSERT(prepareRoot() == Outer);
                return EMetadataLoadResult::Pending;
            }

            void SetSkipBTreeIndexV1Shadow(ui32 slot, bool skip) override {
                PreviousSelections.emplace_back(slot, GetCollection(slot)->SkipBTreeIndexV1Shadow());
                TLoaderEnv::SetSkipBTreeIndexV1Shadow(slot, skip);
            }

            bool Outer = false;
            TPageCollectionComponents Ready;
            TVector<std::pair<ui32, bool>> PreviousSelections;
        };

        const auto bundlePart = WriteBundlePart(SeparateLayouts.front(), EIndex::V2WithV1Shadow, std::nullopt);
        TLoadStats baselineStats;
        const auto baseline = LoadBundlePart(bundlePart, false, false, baselineStats);
        UNIT_ASSERT(baseline);
        const auto& written = bundlePart.Result.PageCollections;
        const auto& packet = *CheckedCast<const NPageCollection::TPageCollection*>(written[1].PageCollection.Get());
        const bool expectedSelection = packet.SkipBTreeIndexV1Shadow();
        TVector<TIntrusivePtr<NTable::TLoader::TPageCollection>> collections(written.size());
        collections[0] = MakeIntrusive<NTable::TLoader::TPageCollection>(written[0].PageCollection);
        written[0].PageCollection->SetSkipBTreeIndexV1Shadow(true);
        auto environment = MakeHolder<TMetadataEnv>(std::move(collections), TPageCollectionComponents{
                                                                                .Id = packet.GetId(),
                                                                                .RawMeta = packet.Meta.Raw,
                                                                            });
        auto* metadata = environment.Get();
        TPartComponents components{
            .PageCollectionComponents = TVector<TPageCollectionComponents>(written.size()),
            .Epoch = TEpoch::Max(),
        };
        THost host;
        const TMetadataLoadContext context(host, nullptr, {}, 23, NTabletFlatExecutor::NBlockIO::EPriority::Fast);
        NTable::TLoader loader(std::move(environment), std::move(components));
        loader.BeginMetadata(context);
        UNIT_ASSERT(metadata->Outer);
        UNIT_ASSERT(!metadata->GetCollection(0)->SkipBTreeIndexV1Shadow());
        UNIT_ASSERT_VALUES_EQUAL(metadata->PreviousSelections.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(metadata->PreviousSelections.front().first, 0);
        UNIT_ASSERT(metadata->PreviousSelections.front().second);
        TEvents::TEvWakeup event;
        const NTabletFlatExecutor::TPageCacheMetadataResult result;
        UNIT_ASSERT(loader.AcceptMetadata(1, result, event, context) == EMetadataLoadResult::Pending);
        UNIT_ASSERT(metadata->GetCollection(1)->SkipBTreeIndexV1Shadow() == expectedSelection);
        UNIT_ASSERT_VALUES_EQUAL(metadata->PreviousSelections.back().first, 1);
        UNIT_ASSERT(metadata->PreviousSelections.back().second);
    }

    Y_UNIT_TEST(PrepareRootBeforeOtherCollectionsArrive) {
        class TRootEnv : public NTable::TLoader::TLoaderEnv {
        public:
            using TLoaderEnv::TLoaderEnv;

            void Initialize(TPartSlots slots) override {
                ++Initialized;
                TLoaderEnv::Initialize(slots);
            }

            void PrepareCollection(
                ui32 slot,
                TPageCollectionComponents& components,
                TIntrusiveConstPtr<NPageCollection::IPageCollection> descriptor) override
            {
                ++Prepared;
                TLoaderEnv::PrepareCollection(slot, components, std::move(descriptor));
            }

            ui32 Initialized = 0;
            ui32 Prepared = 0;
        };

        for (EIndex index : { EIndex::V1, EIndex::V2, EIndex::V2WithV1Shadow }) {
            const auto bundlePart = WriteBundlePart(SeparateLayouts.front(), index, std::nullopt);
            const auto& written = bundlePart.Result.PageCollections;
            UNIT_ASSERT(written.size() > 1);
            TVector<TIntrusivePtr<NTable::TLoader::TPageCollection>> collections(written.size());
            collections[0] = MakeIntrusive<NTable::TLoader::TPageCollection>(written[0].PageCollection);
            auto environment = MakeHolder<TRootEnv>(std::move(collections));
            auto* rootEnv = environment.Get();
            TPartComponents components{
                .PageCollectionComponents = TVector<TPageCollectionComponents>(written.size()),
                .Epoch = TEpoch::Max(),
            };
            NTable::TLoader loader(std::move(environment), std::move(components));
            loader.PrepareRoot();
            UNIT_ASSERT(loader.HasOuterCollection());
            loader.PrepareRoot();
            UNIT_ASSERT(loader.HasOuterCollection());
            UNIT_ASSERT_VALUES_EQUAL(rootEnv->Initialized, 0);
            UNIT_ASSERT_VALUES_EQUAL(rootEnv->Prepared, 0);
            for (ui32 slot = 1; slot < written.size(); ++slot) {
                UNIT_ASSERT(!rootEnv->HasCollection(slot));
            }
        }
    }

    Y_UNIT_TEST(InjectedEnvironmentCreatesPartAndSavesReplies) {
        TActorSystemStub actorSystem;
        actorSystem.AppData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
        actorSystem.AppData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(true);
        const auto& layout = SeparateLayouts.front();
        const auto bundlePart = WriteBundlePart(layout, EIndex::V2WithV1Shadow, std::nullopt);
        TLoadStats stats;
        const auto part = LoadBundlePart(bundlePart, true, false, stats, 0, {}, true, true);
        CheckLoadedPart(bundlePart, part, layout, "injected loader environment");
        UNIT_ASSERT_VALUES_EQUAL(stats.CreatedParts, 1);
        UNIT_ASSERT(stats.Fetches > 0);
        UNIT_ASSERT_VALUES_EQUAL(stats.SavedReplies, stats.Fetches);
        const auto* store = part.As<NTable::TPartStore>();
        UNIT_ASSERT_VALUES_EQUAL(stats.IndexSelections.size(), store->Slots.SlotsCount());
        bool skipped = false;
        for (ui32 slot : xrange(store->Slots.SlotsCount())) {
            const auto& selections = stats.IndexSelections.at(slot);
            UNIT_ASSERT_VALUES_EQUAL(selections.size(), 1);
            UNIT_ASSERT(selections.front() == store->GetPageCollection(slot)->SkipBTreeIndexV1Shadow());
            skipped |= selections.front();
        }
        UNIT_ASSERT(skipped);
    }

    Y_UNIT_TEST(WithoutOuterCollection) {
        for (bool separate : { false, true }) {
            const TPartLayout layout{ .SeparateDescriptorCollection = separate };
            const auto bundlePart = WriteBundlePart(layout, EIndex::V2, std::nullopt, {}, false);
            TLoadStats stats;
            const auto partView = LoadBundlePart(bundlePart, false, true, stats);
            CheckLoadedPart(bundlePart, partView, layout, Describe(layout), false);
            UNIT_ASSERT_VALUES_EQUAL(partView->Slots.SlotsCount(), partView->GroupsCount + separate);
            UNIT_ASSERT_VALUES_EQUAL(bundlePart.Result.PageCollections.size(), partView->Slots.SlotsCount());
        }
    }

    Y_UNIT_TEST(Load) {
        auto layouts = IndexLayouts(false);
        layouts.insert(layouts.end(), SeparateLayouts.begin(), SeparateLayouts.end());
        for (EIndex index : AllIndexes) {
            for (const auto& layout : layouts) {
                const auto message = Describe(layout, index);
                Cerr << "Checking " << message << Endl;

                const auto bundlePart = WriteBundlePart(layout, index, std::nullopt);
                const TPartSlots slots(3, layout);
                UNIT_ASSERT_VALUES_EQUAL_C(bundlePart.Result.PageCollections.size(), slots.OuterSlot() + 1, message);

                // Descriptor and data pages are written to their channels
                for (ui32 slot : xrange(slots.SlotsCount())) {
                    const ui8 channel = layout.SeparateDescriptorCollection && slot != slots.DescriptorSlot() ? 2 : 1;
                    UNIT_ASSERT_VALUES_EQUAL_C(bundlePart.Result.PageCollections[slot].PageCollection->Label().Channel(), channel, message);
                }

                for (bool withSlices : { true, false }) {
                    for (bool preloadData : { false, true }) {
                        TLoadStats stats;
                        auto partView = LoadBundlePart(bundlePart, withSlices, preloadData, stats);
                        CheckLoadedPart(bundlePart, partView, layout, message);

                        // The Abi test verifies that this layout omits all placement fields.
                        if (index == EIndex::V2 && !withSlices && preloadData &&
                                !layout.SeparateDescriptorCollection &&
                                !layout.KeyIndexInDescriptor && !layout.GroupIndexesInDescriptor) {
                            for (ui32 group : xrange(partView->GroupsCount)) {
                                UNIT_ASSERT_VALUES_EQUAL_C(partView->IndexSlot(NPage::TGroupId(group)), 0u, message);
                                UNIT_ASSERT_VALUES_EQUAL_C(partView->IndexSlot(NPage::TGroupId(group, true)), 0u, message);
                            }
                        }

                        // The loader fetches b-tree roots if present, otherwise flat index pages.
                        TSet<ui32> expected{ slots.DescriptorSlot() };
                        const auto& indexPages = partView->IndexPages;
                        UNIT_ASSERT_VALUES_EQUAL_C(indexPages.HasFlat(), index == EIndex::Flat || index == EIndex::FlatAndV1, message);
                        UNIT_ASSERT_VALUES_EQUAL_C(indexPages.HasBTree(), index != EIndex::Flat, message);
                        for (bool historic : { false, true }) {
                            const ui32 groups = historic ? partView->HistoricGroupsCount : partView->GroupsCount;
                            for (ui32 group : xrange(groups)) {
                                const NPage::TGroupId groupId(group, historic);
                                if (indexPages.HasFlat()) {
                                    UNIT_ASSERT_VALUES_EQUAL_C(partView->GetIndexPageType(indexPages.GetFlat(groupId), groupId), EPage::FlatIndex, message);
                                }
                                if (!indexPages.HasBTree() || HasIndexLevels(*partView, groupId)) {
                                    expected.insert(slots.IndexSlot(groupId));
                                }
                            }
                        }
                        const auto loadMessage = TStringBuilder() << message << (withSlices ? " with slices" : "")
                            << (preloadData ? " preload data" : "") << ", fetched " << JoinSeq(",", stats.FetchedSlots);
                        if (withSlices && !preloadData) {
                            UNIT_ASSERT_C(stats.FetchedSlots == expected, loadMessage);
                        } else {
                            // Keys of slices and preloaded data are read from data pages of the main group and its index
                            UNIT_ASSERT_C(stats.FetchedSlots.contains(slots.DataSlot({ })), loadMessage);
                            expected.insert(slots.DataSlot({ }));
                            expected.insert(slots.IndexSlot({ }));
                            for (ui32 slot : stats.FetchedSlots) {
                                UNIT_ASSERT_C(expected.contains(slot), loadMessage);
                            }
                        }
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(SliceBoundsWithPendingPagesInDifferentSlots) {
        for (EIndex index : { EIndex::V1, EIndex::V2, EIndex::V2WithV1Shadow }) {
            for (const auto& layout : SeparateLayouts) {
                if (!layout.KeyIndexInDescriptor) {
                    continue;
                }
                const auto message = Describe(layout, index);
                Cerr << "Checking " << message << Endl;

                const auto bundlePart = WriteBundlePart(layout, index, std::nullopt);
                TLoadStats initialStats;
                const auto cachedPart = LoadBundlePart(bundlePart, true, false, initialStats);
                const auto* part = cachedPart.As<NTable::TPrivatePartStore>();
                const ui32 indexSlot = part->IndexSlot({ });
                const ui32 dataSlot = part->DataSlot({ });
                UNIT_ASSERT_VALUES_UNEQUAL(indexSlot, dataSlot);
                // Secondary indexes outside the descriptor are loaded from the leader's data slot.
                UNIT_ASSERT_VALUES_EQUAL(initialStats.FetchedSlots.contains(dataSlot), !layout.GroupIndexesInDescriptor);

                THashMap<NPage::TPageOffset, TSharedData> indexPages;
                const auto& written = bundlePart.Result.PageCollections[indexSlot];
                for (const auto* pages : { &written.RegularPages, &written.StickyPages }) {
                    for (const auto& page : *pages) {
                        indexPages[page.Location.Offset] = page.Data;
                    }
                }

                // Cache only the rightmost index path, without loading any data pages.
                NTable::TLoader::TLoaderEnv env(part->PageCollections, part->Slots);
                env.ProvidePart(part);
                auto iter = CreateIndexIter(part, &env, { });
                ui32 indexFetches = 0;
                for (;;) {
                    const auto ready = iter->SeekLast();
                    if (ready != EReady::Page) {
                        UNIT_ASSERT_VALUES_EQUAL(ready, EReady::Data);
                        break;
                    }
                    auto fetch = env.GetFetch();
                    UNIT_ASSERT(fetch);
                    UNIT_ASSERT_VALUES_EQUAL(fetch.PageCollection->Label(), written.PageCollection->Label());
                    for (const auto& location : fetch.Pages) {
                        auto* data = indexPages.FindPtr(location.Offset);
                        UNIT_ASSERT(data);
                        env.Save({ location.Offset, location.Size, NSharedCache::TSharedPageRef::MakePrivate(*data) });
                    }
                    ++indexFetches;
                }
                UNIT_ASSERT_C(indexFetches > 0, message);
                env.EnsureNoNeedPages();

                // The last key now misses a data page, while the first key misses an index page.
                // A single keys-loader pass queues both slots, but a fetch serves only one of them.
                TLoadStats stats;
                const auto partView = LoadBundlePart(bundlePart, false, false, stats, 0, cachedPart);
                CheckLoadedPart(bundlePart, partView, layout, message);
                UNIT_ASSERT_C(stats.FetchedSlots.contains(indexSlot), message);
                UNIT_ASSERT_C(stats.FetchedSlots.contains(dataSlot), message);
            }
        }
    }

    Y_UNIT_TEST(Abi) {
        for (bool zstd : { false, true }) {
            for (bool separate : { false, true }) {
                for (const auto& layout : IndexLayouts(separate)) {
                    const auto bundlePart = WriteBundlePart(layout, EIndex::V2, std::nullopt, {}, true, [=](NPage::TConf& conf) {
                        for (auto& group : conf.Groups) {
                            group.Codec = zstd ? NPage::ECodec::ZSTD : NPage::ECodec::Plain;
                            group.ForceCompression = zstd;
                        }
                    });
                    const auto root = ReadBundleRoot(bundlePart);
                    if (separate && !layout.GroupIndexesInDescriptor) {
                        UNIT_ASSERT_VALUES_EQUAL(root.GetEvol().GetTail(), 33u);
                    } else if (zstd) {
                        UNIT_ASSERT_VALUES_EQUAL(root.GetEvol().GetTail(), 32u);
                    } else if (separate) {
                        UNIT_ASSERT_VALUES_EQUAL(root.GetEvol().GetTail(), 31u);
                    } else {
                        UNIT_ASSERT_LT(root.GetEvol().GetTail(), 31u);
                    }
                    const auto& metadata = root.GetLayout();
                    UNIT_ASSERT_VALUES_EQUAL(metadata.HasSeparateDescriptorCollection(), separate);
                    UNIT_ASSERT_VALUES_EQUAL(metadata.GetSeparateDescriptorCollection(), separate);
                    UNIT_ASSERT_VALUES_EQUAL(metadata.HasKeyIndexInDescriptor(), separate || layout.KeyIndexInDescriptor);
                    UNIT_ASSERT_VALUES_EQUAL(metadata.HasGroupIndexesInDescriptor(), separate || layout.GroupIndexesInDescriptor);
                    UNIT_ASSERT_VALUES_EQUAL(metadata.GetKeyIndexInDescriptor(), layout.KeyIndexInDescriptor);
                    UNIT_ASSERT_VALUES_EQUAL(metadata.GetGroupIndexesInDescriptor(), layout.GroupIndexesInDescriptor);
                }
            }
        }
    }

    void CheckVersionedGroupIndexPlacement(bool legacy) {
        for (bool zstd : { false, true }) {
            const ui32 evolution = legacy ? (zstd ? 32u : 31u) : 33u;
            for (bool keyInDescriptor : { false, true }) {
                const TPartLayout layout{
                    .SeparateDescriptorCollection = true,
                    .KeyIndexInDescriptor = keyInDescriptor,
                    .GroupIndexesInDescriptor = false,
                    .LegacyGroupIndexPlacement = legacy,
                };
                for (auto index : AllIndexes) {
                    const auto message = TStringBuilder() << Describe(layout, index) << " evolution " << evolution;
                    // The fixture uses the actual pre-33 placement, not just an old ABI label on new pages.
                    // Below, collection numbers are checked independently of the shared slot mapper.
                    const auto bundlePart = WriteBundlePart(layout, index, std::nullopt, [=](NProto::TRoot& root) {
                        if (legacy) {
                            root.MutableEvol()->SetHead(evolution);
                        }
                    }, false, [=](NPage::TConf& conf) {
                        conf.SmallEdge = conf.LargeEdge = Max<ui32>();
                        for (auto& group : conf.Groups) {
                            group.Codec = zstd ? NPage::ECodec::ZSTD : NPage::ECodec::Plain;
                            group.ForceCompression = zstd;
                        }
                    });
                    const auto root = ReadBundleRoot(bundlePart);
                    UNIT_ASSERT_VALUES_EQUAL_C(root.GetEvol().GetTail(), evolution, message);
                    if (legacy) {
                        UNIT_ASSERT_VALUES_EQUAL(root.GetEvol().GetHead(), evolution);
                    } else {
                        // Readers with a maximum ABI of 32 must reject this layout before accessing pages.
                        UNIT_ASSERT_GT(root.GetEvol().GetTail(), 32u);
                    }
                    UNIT_ASSERT_VALUES_EQUAL(bundlePart.Result.PageCollections.size(), 4u);
                    for (ui32 slot : xrange(4)) {
                        ui32 indexes = 0;
                        const auto& collection = bundlePart.Result.PageCollections[slot];
                        for (const auto* pages : { &collection.RegularPages, &collection.StickyPages }) {
                            for (const auto& page : *pages) {
                                indexes += NPage::IsIndexPage(page.Location.Type);
                            }
                        }
                        const bool expected = slot == (keyInDescriptor ? 0u : 1u)
                            || (legacy ? slot >= 2 : slot == 1);
                        UNIT_ASSERT_VALUES_EQUAL_C(indexes > 0, expected, message << " slot " << slot);
                    }
                    for (bool readV2 : { false, true }) {
                        TActorSystemStub actorSystem;
                        actorSystem.AppData.FeatureFlags.SetEnableDataTiering(false);
                        actorSystem.AppData.FeatureFlags.SetEnableLocalDBBtreeIndex(true);
                        actorSystem.AppData.FeatureFlags.SetEnableLocalDBFlatIndex(true);
                        actorSystem.AppData.FeatureFlags.SetEnableLocalDBBtreeIndexV2(readV2);
                        TLoadStats stats;
                        const auto partView = LoadBundlePart(bundlePart, false, false, stats, 0, {}, true, true);
                        UNIT_ASSERT_C(partView->Slots.GetLayout() == layout, message);
                        UNIT_ASSERT_VALUES_EQUAL(partView->GroupsCount, 3u);
                        UNIT_ASSERT_VALUES_EQUAL(partView->HistoricGroupsCount, 3u);
                        for (ui32 group : xrange(3)) {
                            const ui32 indexSlot = group == 0 ? (keyInDescriptor ? 0u : 1u)
                                : (legacy ? group + 1 : 1u);
                            UNIT_ASSERT_VALUES_EQUAL_C(partView->IndexSlot(NPage::TGroupId(group)), indexSlot, message);
                            UNIT_ASSERT_VALUES_EQUAL_C(partView->IndexSlot(NPage::TGroupId(group, true)), indexSlot, message);
                        }
                        if (index == EIndex::V2WithV1Shadow) {
                            for (ui32 slot : xrange(4)) {
                                const bool hasIndex = slot == (keyInDescriptor ? 0u : 1u)
                                    || (legacy ? slot >= 2 : slot == 1);
                                UNIT_ASSERT_VALUES_EQUAL_C(
                                    partView->GetPageCollection(slot)->SkipBTreeIndexV1Shadow(), readV2 && hasIndex, message);
                            }
                        }
                        CheckBundleHistoryReads(bundlePart, partView);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(LegacyGroupIndexPlacement31And32) {
        CheckVersionedGroupIndexPlacement(true);
    }

    Y_UNIT_TEST(SharedGroupIndexPlacement33) {
        CheckVersionedGroupIndexPlacement(false);
    }

    Y_UNIT_TEST(WrongPageCollectionsCount) {
        for (const auto& layout : {SeparateLayouts.front(), SeparateLayouts.back()}) {
            const auto bundlePart = WriteBundlePart(layout, EIndex::V2, std::nullopt);

            TLoadStats stats;
            UNIT_ASSERT_EXCEPTION_CONTAINS(LoadBundlePart(bundlePart, true, false, stats, /* dropSlots */ 1),
                yexception, "invalid layout");
        }
    }

    Y_UNIT_TEST(DescriptorFlagMustMatchPageCollections) {
        for (bool separate : { false, true }) {
            const TPartLayout layout{ .SeparateDescriptorCollection = separate };
            const auto bundlePart = WriteBundlePart(layout, EIndex::V2, std::nullopt, [=](NProto::TRoot& root) {
                root.MutableLayout()->SetSeparateDescriptorCollection(!separate);
            });
            TLoadStats stats;
            UNIT_ASSERT_EXCEPTION_CONTAINS(LoadBundlePart(bundlePart, true, false, stats),
                yexception, "invalid layout");
        }
    }
}

namespace {
    NWriter::TConf DescriptorChannelWriterConf(ui8 mainChannel) {
        NWriter::TConf conf;
        conf.Groups.resize(2);
        conf.Groups[0].Channel = mainChannel;
        conf.Groups[0].Cache = NPage::ECache::Ever;
        conf.Groups[0].CacheMode = NPage::ECacheMode::TryKeepInMemory;
        conf.Groups[0].MaxBlobSize = 1234;
        conf.Groups[1].Channel = 5;
        return conf;
    }

    void CheckDescriptorChannel(ui8 mainChannel) {
        for (EIndex index : AllIndexes) {
            NPage::TConf indexConf;
            SetIndex(indexConf, index);
            for (auto placement : SeparateLayouts) {
                auto conf = indexConf;
                conf.Layout = placement;
                conf.Layout.SeparateDescriptorCollection = false;
                auto writer = DescriptorChannelWriterConf(mainChannel);

                const bool separate = mainChannel != 1;
                placement.SeparateDescriptorCollection = separate;
                const auto message = Describe(placement, index) + " main channel " + ToString(ui32(mainChannel));
                UNIT_ASSERT_VALUES_EQUAL_C(NWriter::ApplyDescriptorChannel(conf, writer, 1), separate, message);
                UNIT_ASSERT_C(conf.Layout == placement, message);
                UNIT_ASSERT_VALUES_EQUAL_C(conf.WriteFlatIndex, indexConf.WriteFlatIndex, message);
                UNIT_ASSERT_VALUES_EQUAL_C(conf.WriteBTreeIndexV1, indexConf.WriteBTreeIndexV1, message);
                UNIT_ASSERT_VALUES_EQUAL_C(conf.WriteBTreeIndexV2, indexConf.WriteBTreeIndexV2, message);

                // The descriptor inherits cache and blob settings of the main group.
                UNIT_ASSERT_VALUES_EQUAL_C(writer.Groups.size(), separate ? 3u : 2u, message);
                UNIT_ASSERT_VALUES_EQUAL_C(ui32(writer.Groups[0].Channel), 1u, message);
                UNIT_ASSERT_C(writer.Groups[0].Cache == NPage::ECache::Ever, message);
                UNIT_ASSERT_C(writer.Groups[0].CacheMode == NPage::ECacheMode::TryKeepInMemory, message);
                UNIT_ASSERT_VALUES_EQUAL_C(writer.Groups[0].MaxBlobSize, 1234u, message);
                UNIT_ASSERT_VALUES_EQUAL_C(ui32(writer.Groups[separate ? 1 : 0].Channel), ui32(mainChannel), message);
                UNIT_ASSERT_VALUES_EQUAL_C(ui32(writer.Groups.back().Channel), 5u, message);
            }
        }
    }
}

Y_UNIT_TEST_SUITE(TDescriptorChannel) {

    Y_UNIT_TEST(SameChannel) {
        CheckDescriptorChannel(1);
    }

    Y_UNIT_TEST(OtherChannel) {
        CheckDescriptorChannel(2);
    }
}

}
}
