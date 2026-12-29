#include <flat_page_other.h>
#include <flat_part_loader.h>
#include <flat_sausage_packet.h>
#include <flat_sausage_record.h>
#include <flat_store_hotdog.h>
#include <shared_cache_counters.h>
#include <shared_cache_events.h>
#include <shared_sausagecache.h>

#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/tablet_flat/flat_executor.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/testlib/helpers.h>

namespace NKikimr::NPageCollection {

using namespace NSharedCache;
using namespace NActors;

namespace {

TSharedData MakeMeta(char value) {
    TRecord record(0);
    record.Push(TLogoBlobID(1, 1, 1, 1, 16, 0));
    record.Push(ui32(NTable::NPage::EPage::DataPage), TString(16, value));
    return record.Finish();
}

TIntrusiveConstPtr<TPageCollection> MakeGlobsSource(
    const TSharedData& globs,
    TStringBuf data = {}) {
    TRecord record(0);
    record.Push(TLogoBlobID(1, 1, 2, 1, globs.size(), 0));
    record.Push(ui32(NTable::NPage::EPage::Globs), globs.Slice());
    if (data) {
        record.Push(TLogoBlobID(1, 1, 3, 1, data.size(), 0));
        record.Push(ui32(NTable::NPage::EPage::DataPage), data);
    }
    auto raw = record.Finish();
    const TLargeGlobId id(0, TLogoBlobID(1, 1, 4, 1, raw.size(), 0));
    return MakeIntrusiveConst<TPageCollection>(id, std::move(raw));
}

struct TCacheFixture {
    TTestBasicRuntime Runtime;
    TActorId Cache;
    THolder<TSharedPageCacheCounters> Counters;

    TCacheFixture() {
        Runtime.Initialize(TAppPrepare().Unwrap());
        TSharedCacheConfig config;
        config.SetMemoryLimit(1_MB);
        Cache = Runtime.Register(CreateSharedPageCache(config, Runtime.GetDynamicCounters()));
        TDispatchOptions bootstrap;
        bootstrap.FinalEvents.emplace_back(TEvents::TSystem::Bootstrap, 1);
        Runtime.DispatchEvents(bootstrap);
        Counters = MakeHolder<TSharedPageCacheCounters>(
            GetServiceCounters(Runtime.GetDynamicCounters(), "tablets")
                ->GetSubgroup("type", "S_CACHE"));
    }

    TEvResult::TPtr Lookup(
        TActorId owner,
        TVector<TIntrusiveConstPtr<IPageCollection>> metadata,
        ui64 cookie)
    {
        Runtime.Send(new IEventHandle(
            Cache, owner, new TEvRequest(EPriority::Fast, std::move(metadata), cookie)));
        auto reply = Runtime.GrabEdgeEventRethrow<TEvResult>(owner, TDuration::Seconds(5));
        UNIT_ASSERT(reply);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Cookie, cookie);
        UNIT_ASSERT(reply->Get()->Pages.empty());
        return reply;
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TSharedPageCollectionMetadata) {
    Y_UNIT_TEST(RawBundleStartsWithRootMetadataLookup) {
        NTable::NProto::TRoot root;
        root.SetEpoch(42);
        const auto body = root.SerializeAsString();
        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, body.size(), 0));
        record.Push(ui32(NTable::NPage::EPage::Schem2), body);
        record.PushInplace(0, body);
        auto raw = record.Finish();
        const TLargeGlobId rootId(0, TLogoBlobID(1, 1, 2, 1, raw.size(), 0));

        NTable::TPartComponents components{ .Epoch = NTable::TEpoch::Max() };
        components.PageCollectionComponents.push_back({ rootId, raw });
        components.PageCollectionComponents.push_back(
            {
                TLargeGlobId(0, TLogoBlobID(1, 1, 3, 1, raw.size(), 0)),
                raw,
            });
        NKikimrExecutorFlat::TBundle bundle;
        NTabletFlatExecutor::TPageCollectionProtoHelper(true).Do(&bundle, components);
        UNIT_ASSERT_VALUES_EQUAL(bundle.GetEpoch(), 42);
        bundle.ClearEpoch();
        auto loaded =
            NTabletFlatExecutor::TPageCollectionProtoHelper::MakePageCollectionComponents(bundle);
        UNIT_ASSERT_VALUES_EQUAL(loaded.GetEpoch().ToProto(), 42);
        UNIT_ASSERT_VALUES_EQUAL(
            loaded.PageCollectionComponents[0].RawMeta.ToString(), raw.ToString());

        NTable::TLoader loader(std::move(loaded));
        auto fetch = loader.Run({ .ShareMetadata = true });
        UNIT_ASSERT(fetch.Pages.empty());
        UNIT_ASSERT_VALUES_EQUAL(fetch.MetadataCollections.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fetch.MetadataCollections.front()->Label(), rootId.Lead);
    }

    Y_UNIT_TEST(ActorSharesDescriptorsUntilLastOwnerDetaches) {
        TCacheFixture fixture;
        const auto owner1 = fixture.Runtime.AllocateEdgeActor();
        const auto owner2 = fixture.Runtime.AllocateEdgeActor();
        const auto raw = MakeMeta('x');
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 2, 1, raw.size(), 0));
        auto first = MakeIntrusiveConst<TPageCollection>(id, raw);
        auto second = MakeIntrusiveConst<TPageCollection>(id, TSharedData::Copy(raw));
        auto other = MakeIntrusiveConst<TPageCollection>(
            TLargeGlobId(0, TLogoBlobID(1, 1, 3, 1, raw.size(), 0)), TSharedData::Copy(raw));

        auto firstReply = fixture.Lookup(owner1, { first }, 1);
        UNIT_ASSERT(firstReply->Get()->SharedCollections.at(0) == first);
        auto secondReply = fixture.Lookup(owner2, { second, other }, 2);
        UNIT_ASSERT(secondReply->Get()->PageCollection == second);
        UNIT_ASSERT(secondReply->Get()->SharedCollections.at(0) == first);
        UNIT_ASSERT(secondReply->Get()->SharedCollections.at(1) == other);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counters->MetadataBytes->Val(),
            first->GetMetadataMemoryUsage() + other->GetMetadataMemoryUsage());

        fixture.Runtime.Send(
            new IEventHandle(fixture.Cache, owner1, new TEvDetach(first->Label())));
        UNIT_ASSERT(fixture.Lookup(owner2, { second }, 3)->Get()->SharedCollections.at(0) == first);

        fixture.Runtime.Send(new IEventHandle(fixture.Cache, owner2, new TEvUnregister()));
        fixture.Runtime.WaitFor(
            "metadata registrations released",
            [&] {
                return fixture.Counters->MetadataBytes->Val() == 0;
            },
            TDuration::Seconds(5));
        UNIT_ASSERT(
            fixture.Lookup(owner1, { second }, 4)->Get()->SharedCollections.at(0) == second);
    }

    Y_UNIT_TEST(LookupUsesTheFullCollectionIdentity) {
        TCacheFixture fixture;
        const auto owner = fixture.Runtime.AllocateEdgeActor();
        const auto raw = MakeMeta('x');
        const auto different = MakeMeta('y');
        const TLogoBlobID lead(1, 1, 2, 1, raw.size(), 0);
        auto first = MakeIntrusiveConst<TPageCollection>(TLargeGlobId(0, lead), raw);
        auto differentGroup = MakeIntrusiveConst<TPageCollection>(TLargeGlobId(1, lead), raw);
        auto differentContents =
            MakeIntrusiveConst<TPageCollection>(TLargeGlobId(0, lead), different);

        fixture.Lookup(owner, { first }, 1);
        auto reply = fixture.Lookup(owner, { differentGroup, differentContents }, 2);
        UNIT_ASSERT(reply->Get()->SharedCollections.at(0) == differentGroup);
        UNIT_ASSERT(reply->Get()->SharedCollections.at(1) == first);
        UNIT_ASSERT_VALUES_EQUAL(differentGroup->Glob(0).Group, 1u);
        UNIT_ASSERT(first->Verify(0, TString(16, 'x')));
        UNIT_ASSERT(differentContents->Verify(0, TString(16, 'y')));
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counters->MetadataBytes->Val(), first->GetMetadataMemoryUsage());
    }

    Y_UNIT_TEST(InMemoryOwnersShareAndReplaceTheCanonicalDescriptor) {
        TCacheFixture fixture;
        const auto firstOwner = fixture.Runtime.AllocateEdgeActor();
        const auto secondOwner = fixture.Runtime.AllocateEdgeActor();
        const auto timeout = TDuration::Seconds(5);

        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 100, 1), 0));
        const auto source = MakeGlobsSource(writer.Make());
        const auto duplicate = MakeIntrusiveConst<TPageCollection>(
            source->LargeGlobId, TSharedData::Copy(source->Meta.Raw));
        fixture.Lookup(firstOwner, { source }, 1);
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, secondOwner, new TEvAttach(duplicate, ECacheMode::TryKeepInMemory)));
        fixture.Runtime.WaitFor(
            "second owner attached",
            [&] {
                return fixture.Counters->PageCollectionOwners->Val() == 2;
            },
            timeout);
        UNIT_ASSERT_VALUES_EQUAL(duplicate.RefCount(), 1);

        auto id = source->LargeGlobId;
        ++id.Group;
        const auto replacement =
            MakeIntrusiveConst<TPageCollection>(id, TSharedData::Copy(source->Meta.Raw));
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, secondOwner, new TEvAttach(replacement, ECacheMode::TryKeepInMemory)));
        fixture.Runtime.WaitFor(
            "incompatible descriptor is replaced",
            [&] {
                return source.RefCount() == 1;
            },
            timeout);
        auto reply = fixture.Lookup(firstOwner, { replacement }, 2);
        UNIT_ASSERT(reply->Get()->SharedCollections.at(0) == replacement);
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counters->CollectionMetadataBytes->Val(),
            replacement->GetMetadataMemoryUsage());
    }

    Y_UNIT_TEST(OrdinaryReadsUseTheCanonicalDescriptorForIOAndReply) {
        TCacheFixture fixture;
        const auto owner = fixture.Runtime.AllocateEdgeActor();
        const auto reader = fixture.Runtime.AllocateEdgeActor();
        const auto timeout = TDuration::Seconds(5);
        const auto raw = MakeMeta('x');
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 2, 1, raw.size(), 0));
        const auto registered = MakeIntrusiveConst<TPageCollection>(id, raw);
        const auto duplicate = MakeIntrusiveConst<TPageCollection>(id, TSharedData::Copy(raw));
        fixture.Lookup(owner, { registered }, 1);

        TBlockEvents<NTabletFlatExecutor::NBlockIO::TEvFetch> fetches(fixture.Runtime);
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvRequest(EPriority::Fast, duplicate, { 0 }, 2)));
        fixture.Runtime.WaitFor(
            "ordinary read dispatched",
            [&] {
                return fetches.size() == 1;
            },
            timeout);
        UNIT_ASSERT(fetches.front()->Get()->PageCollection == registered);
        UNIT_ASSERT_VALUES_EQUAL(duplicate.RefCount(), 1);

        const auto& request = *fetches.front()->Get();
        constexpr ui64 noQueueCookie = 1;
        auto data = MakeHolder<NTabletFlatExecutor::NBlockIO::TEvData>(
            NKikimrProto::OK, request.PageCollection, request.Cookie);
        data->Pages.emplace_back(0, TSharedData::Copy(TString(16, 'x')));
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, fetches.front()->GetRecipientRewrite(), data.Release(), 0,
            noQueueCookie));
        auto reply = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, timeout);
        UNIT_ASSERT(reply && reply->Get()->Status == NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Cookie, 2);
        UNIT_ASSERT(reply->Get()->PageCollection == registered);
    }

    Y_UNIT_TEST(OrdinaryPageRequestFindsPublishedGlobsMetadata) {
        using NTable::NPage::TExtBlobs;
        TCacheFixture fixture;
        const auto reader = fixture.Runtime.AllocateEdgeActor();
        const auto metadataOwner = fixture.Runtime.AllocateEdgeActor();

        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 100, 1), 0));
        const auto raw = writer.Make();
        const auto source = MakeGlobsSource(raw);
        const auto blobs = MakeIntrusiveConst<TExtBlobs>(
            raw, TExtBlobs::CollectionLabel(source->Label()),
            TExtBlobs::TOrigin{ source->Label(), 0 });
        fixture.Lookup(metadataOwner, { blobs }, 1);

        TBlockEvents<NTabletFlatExecutor::NBlockIO::TEvFetch> fetches(fixture.Runtime);
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvRequest(EPriority::Fast, source, { 0 }, 2)));
        auto reply = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, TDuration::Seconds(5));
        UNIT_ASSERT(reply && reply->Get()->Status == NKikimrProto::OK);
        const TPinnedPageRef pinned(reply->Get()->Pages.at(0).Page);
        UNIT_ASSERT(pinned.GetData().data() == raw.data());
        UNIT_ASSERT(fetches.empty());
    }

    Y_UNIT_TEST_TWIN(GlobsPromotionDiscardsSupersededV1Failure, CancelGlobs) {
        using NTable::NPage::TExtBlobs;
        TCacheFixture fixture;
        const auto reader = fixture.Runtime.AllocateEdgeActor();
        const auto dataReader = fixture.Runtime.AllocateEdgeActor();
        const auto metadataOwner = fixture.Runtime.AllocateEdgeActor();
        const auto timeout = TDuration::Seconds(5);

        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 100, 1), 0));
        const auto raw = writer.Make();
        const TString dataBody(16, 'x');
        const auto source = MakeGlobsSource(raw, dataBody);
        const auto blobs = MakeIntrusiveConst<TExtBlobs>(
            raw, TExtBlobs::CollectionLabel(source->Label()),
            TExtBlobs::TOrigin{ source->Label(), 0 });

        TBlockEvents<NTabletFlatExecutor::NBlockIO::TEvFetch> fetches(fixture.Runtime);
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvRequest(EPriority::Fast, source, { 0 }, 1)));
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, dataReader, new TEvRequest(EPriority::Fast, source, { 1 }, 4)));
        fixture.Runtime.WaitFor(
            "both reads are in flight",
            [&] {
                return fetches.size() == 2;
            },
            timeout);
        const bool globsFirst = fetches.front()->Get()->Pages.front() == 0;
        const auto globsIO = fetches[globsFirst ? 0 : 1]->GetRecipientRewrite();
        const auto dataIO = fetches[globsFirst ? 1 : 0]->GetRecipientRewrite();

        TEvResult::TPtr original;
        if constexpr (CancelGlobs) {
            fixture.Runtime.Send(
                new IEventHandle(fixture.Cache, reader, new TEvDetach(source->Label())));
            original = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, timeout);
            UNIT_ASSERT(original && original->Get()->Status == NKikimrProto::RACE);
        }

        fixture.Lookup(metadataOwner, { blobs }, 2);
        if constexpr (!CancelGlobs) {
            original = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, timeout);
            UNIT_ASSERT(original && original->Get()->Status == NKikimrProto::OK);
        }
        UNIT_ASSERT_VALUES_EQUAL(original->Get()->Cookie, 1);

        constexpr ui64 noQueueCookie = 1;
        auto lateError = MakeHolder<NTabletFlatExecutor::NBlockIO::TEvData>(
            NKikimrProto::ERROR, source, raw.size());
        lateError->Pages.emplace_back(0, TSharedData{});
        fixture.Runtime.Send(
            new IEventHandle(fixture.Cache, globsIO, lateError.Release(), 0, noQueueCookie));
        fixture.Runtime.WaitFor(
            "superseded Globs fetch retires",
            [&] {
                return fixture.Counters->LoadInFlyPages->Val() == 1;
            },
            timeout);

        auto data = MakeHolder<NTabletFlatExecutor::NBlockIO::TEvData>(
            NKikimrProto::OK, source, dataBody.size());
        data->Pages.emplace_back(1, TSharedData::Copy(dataBody));
        fixture.Runtime.Send(
            new IEventHandle(fixture.Cache, dataIO, data.Release(), 0, noQueueCookie));
        auto dataReply = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(dataReader, timeout);
        UNIT_ASSERT(dataReply && dataReply->Get()->Status == NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(dataReply->Get()->Cookie, 4);

        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvRequest(EPriority::Fast, source, { 0 }, 3)));
        auto second = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, timeout);
        UNIT_ASSERT(second && second->Get()->Status == NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(second->Get()->Cookie, 3);
        const TPinnedPageRef pinned(second->Get()->Pages.at(0).Page);
        UNIT_ASSERT(pinned.GetData().data() == raw.data());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->PassiveBytes->Val(), sizeof(TPage));
        UNIT_ASSERT_VALUES_EQUAL(
            fixture.Counters->UsedBytes->Val(),
            2 * sizeof(TPage)
                + dataBody.size()
                + source->GetMetadataMemoryUsage()
                + blobs->GetMetadataMemoryUsage());
        UNIT_ASSERT_VALUES_EQUAL(fetches.size(), 2);
    }

    Y_UNIT_TEST(MixedFetchStillReportsDataFailureAfterGlobsPromotion) {
        using NTable::NPage::TExtBlobs;
        TCacheFixture fixture;
        const auto reader = fixture.Runtime.AllocateEdgeActor();
        const auto metadataOwner = fixture.Runtime.AllocateEdgeActor();
        const auto timeout = TDuration::Seconds(5);

        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 100, 1), 0));
        const auto raw = writer.Make();
        const TString dataBody(16, 'x');
        const auto source = MakeGlobsSource(raw, dataBody);
        const auto blobs = MakeIntrusiveConst<TExtBlobs>(
            raw, TExtBlobs::CollectionLabel(source->Label()),
            TExtBlobs::TOrigin{ source->Label(), 0 });

        constexpr ui64 requestCookie = 42;
        constexpr ui64 envelopeCookie = 99;
        const TVector<TPageId> pages{ 0, 1 };
        TBlockEvents<NTabletFlatExecutor::NBlockIO::TEvFetch> fetches(fixture.Runtime);
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvRequest(EPriority::Fast, source, pages, requestCookie), 0,
            envelopeCookie));
        fixture.Runtime.WaitFor(
            "mixed fetch is in flight",
            [&] {
                return fetches.size() == 1;
            },
            timeout);
        UNIT_ASSERT_VALUES_EQUAL(fetches.front()->Get()->Pages, pages);

        fixture.Lookup(metadataOwner, { blobs }, 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->PendingRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->SucceedRequests->Val(), 0);

        constexpr ui64 noQueueCookie = 1;
        auto error = MakeHolder<NTabletFlatExecutor::NBlockIO::TEvData>(
            NKikimrProto::ERROR, source, fetches.front()->Get()->Cookie);
        error->Pages.emplace_back(0, TSharedData{});
        error->Pages.emplace_back(1, TSharedData{});
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, fetches.front()->GetRecipientRewrite(), error.Release(), 0,
            noQueueCookie));
        auto reply = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, timeout);
        UNIT_ASSERT(reply && reply->Get()->Status == NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, envelopeCookie);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Cookie, requestCookie);
        UNIT_ASSERT(reply->Get()->Pages.empty());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->LoadInFlyBytes->Val(), 0);
    }

    Y_UNIT_TEST(GlobsPromotionKeepsAResidentPageInTheRegularTier) {
        using NTable::NPage::TExtBlobs;
        TCacheFixture fixture;
        const auto reader = fixture.Runtime.AllocateEdgeActor();
        const auto metadataOwner = fixture.Runtime.AllocateEdgeActor();
        const auto timeout = TDuration::Seconds(5);

        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 100, 1), 0));
        const auto raw = writer.Make();
        const auto source = MakeGlobsSource(raw);
        const auto blobs = MakeIntrusiveConst<TExtBlobs>(
            raw, TExtBlobs::CollectionLabel(source->Label()),
            TExtBlobs::TOrigin{ source->Label(), 0 });

        TBlockEvents<NTabletFlatExecutor::NBlockIO::TEvFetch> fetches(fixture.Runtime);
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvAttach(source, ECacheMode::TryKeepInMemory)));
        fixture.Runtime.WaitFor(
            "collection is attached in memory",
            [&] {
                return fixture.Counters->TargetInMemoryBytes->Val() > 0;
            },
            timeout);
        UNIT_ASSERT(fetches.empty());

        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, reader, new TEvRequest(EPriority::Fast, source, { 0 }, 1)));
        fixture.Runtime.WaitFor(
            "demand Globs read",
            [&] {
                return fetches.size() == 1;
            },
            timeout);
        constexpr ui64 noQueueCookie = 1;
        auto data = MakeHolder<NTabletFlatExecutor::NBlockIO::TEvData>(
            NKikimrProto::OK, source, raw.size());
        data->Pages.emplace_back(0, TSharedData::Copy(raw));
        fixture.Runtime.Send(new IEventHandle(
            fixture.Cache, fetches.front()->GetRecipientRewrite(), data.Release(), 0,
            noQueueCookie));
        auto reply = fixture.Runtime.GrabEdgeEventRethrow<TEvResult>(reader, timeout);
        UNIT_ASSERT(reply && reply->Get()->Status == NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->ActiveInMemoryBytes->Val(), 0);

        fixture.Lookup(metadataOwner, { blobs }, 2);
        const TPinnedPageRef pinned(reply->Get()->Pages.at(0).Page);
        UNIT_ASSERT(pinned.GetData().data() == raw.data());
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->ActiveBytes->Val(), sizeof(TPage));
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->EvictedPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(fetches.size(), 1);

        fixture.Runtime.Send(
            new IEventHandle(fixture.Cache, reader, new TEvAttach(source, ECacheMode::Regular)));
        fixture.Runtime.WaitFor(
            "collection leaves in-memory mode",
            [&] {
                return fixture.Counters->TargetInMemoryBytes->Val() == 0;
            },
            timeout);
    }
}

} // namespace NKikimr::NPageCollection
