#include <shared_cache_counters.h>
#include <shared_sausagecache_state.h>
#include <flat_page_blobs.h>
#include <flat_page_other.h>
#include <flat_sausage_packet.h>
#include <flat_sausage_record.h>
#include <shared_cache_events.h>
#include <shared_sausagecache.h>
#include <flat_bio_actor.h>
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <ydb/library/testlib/helpers.h>
#include <library/cpp/logger/stream.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/protos/bootstrap.pb.h>

#include <util/generic/algorithm.h>
#include <util/stream/str.h>

#include <array>
#include <limits>
#include <thread>

namespace NKikimr::NSharedCache {
using namespace NActors;
using namespace NTabletFlatExecutor;
using namespace NPageCollection;
using TMetadataCollections = TVector<TIntrusiveConstPtr<NPageCollection::IPageCollection>>;

static const ui64 NO_QUEUE_COOKIE = 1;
static const ui64 ASYNC_QUEUE_COOKIE = 2;
static const ui64 SCAN_QUEUE_COOKIE = 3;
static const ui64 TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE = 4;

static const ui64 PAGE_TOTAL_SIZE = sizeof(TPage) + 10;

static const ui64 DefaultMemoryLimit = 4 * PAGE_TOTAL_SIZE;

struct TFetch {
    ui64 Cookie;
    TIntrusiveConstPtr<IPageCollection> PageCollection;
    TVector<TPageLocation> Pages;

    TString DebugString() {
        TStringBuilder result;
        result << "PageCollection: " << PageCollection->Label();
        result << " Cookie: " << Cookie;
        result << " Pages: [";
        for (auto& page : Pages) {
            result << " " << page;
        }
        result << " ]";
        return result;
    }
};

static TPageLocation _P(ui32 id, EPage type = EPage::Undef) {
    return TPageLocation::FromPageIndex(id, 10, type, id + 1);
}

struct TPageCollectionMock : public IPageCollection {
    TPageCollectionMock(ui64 id, ui32 totalPages, ui64 memoryUsage = 0)
        : Id(1, 1, id)
        , TotalPages(totalPages)
        , MemoryUsage(memoryUsage)
    {}

    const TLogoBlobID& Label() const noexcept override {
        return Id;
    }

    ui32 Total() const noexcept override {
        return TotalPages;
    }

    TInfo Page(ui32 page) const override {
        auto type = page < PageTypes.size() ? PageTypes[page] : NTable::NPage::EPage::Undef;
        return { 10, ui32(type) };
    }

    TBorder Bounds(ui32 page) const override {
        return { Page(page).Size, { page, 0 }, { page, ui32(Page(page).Size) } };
    }

    TBorder Bounds(const TPageLocation& location) const override {
        return Bounds(location.Offset.AsPageIndex());
    }

    TGlobId Glob(ui32) const override {
        Y_TABLET_ERROR("Unexpected Glob(...) call");
    }

    bool Verify(ui32, TArrayRef<const char>) const override {
        Y_TABLET_ERROR("Unexpected Verify(...) call");
    }

    bool Verify(const TPageLocation& location, TArrayRef<const char> data) const override {
        return data.size() == location.Size;
    }

    size_t BackingSize() const noexcept override {
        return 10 * TotalPages;
    }

    TPageLocation GetLocation(ui32 pageId) const override {
        return TPageLocation::FromPageIndex(pageId, 10, EPage::Undef, pageId + 1);
    }

    ui64 GetMetadataMemoryUsage() const noexcept override {
        return MemoryUsage;
    }

    TVector<NTable::NPage::EPage> PageTypes;

private:
    TLogoBlobID Id;
    ui32 TotalPages;
    const ui64 MemoryUsage;
};

struct TLargePageCollectionMock : TPageCollectionMock {
    TLargePageCollectionMock()
        : TPageCollectionMock(1, 1) {}

    size_t BackingSize() const noexcept override {
        return 2 * PAGE_TOTAL_SIZE - sizeof(TPage);
    }

    TInfo Page(ui32) const override {
        return { BackingSize(), ui32(EPage::Undef) };
    }

    TPageLocation GetLocation(ui32 pageId) const override {
        return TPageLocation::FromPageIndex(pageId, BackingSize(), EPage::Undef, pageId + 1);
    }
};

struct TExecutorMock : public TActorBootstrapped<TExecutorMock> {
public:
    TExecutorMock(std::deque<NSharedCache::TEvResult::TPtr>& results)
        : Results(results)
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NSharedCache::TEvResult, Handle);
        }
    }

    void Handle(NSharedCache::TEvResult::TPtr& ev) {
        Results.push_back(ev);
    }

    std::deque<NSharedCache::TEvResult::TPtr>& Results;
};

struct TRecordingMemoryConsumer : public NMemory::IMemoryConsumer {
    void SetReport(NMemory::TConsumerReport report) override {
        Report = report;
    }

    NMemory::TConsumerReport Report;
};

struct TSharedPageCacheMock {
    static TSharedCacheConfig DefaultConfig() {
        TSharedCacheConfig config;
        config.SetMemoryLimit(DefaultMemoryLimit);
        config.SetAsyncQueueInFlyLimit(19); // 2 in-fly pages
        config.SetInMemoryInFlyLimit(10 * PAGE_TOTAL_SIZE);
        return config;
    }

    TSharedPageCacheMock(const TSharedCacheConfig& config = DefaultConfig(), bool enableSchedule = false,
            IOutputStream* log = nullptr) {
        if (log) {
            Runtime.SetLogBackend(new TStreamLogBackend(log));
        }
        TAutoPtr<TAppPrepare> app = new TAppPrepare();
        Runtime.Initialize(app->Unwrap());
        Runtime.SetLogPriority(NKikimrServices::TABLET_EXECUTOR, NLog::PRI_TRACE);
        Runtime.SetLogPriority(NKikimrServices::TABLET_SAUSAGECACHE, NLog::PRI_TRACE);

        ActorId = Runtime.Register(CreateSharedPageCache(config, Runtime.GetDynamicCounters()));
        if (enableSchedule) {
            Runtime.EnableScheduleForActor(ActorId);
        }

        TDispatchOptions options;
        options.FinalEvents.emplace_back(NActors::TEvents::TSystem::Bootstrap, 1);
        Runtime.DispatchEvents(options);

        Sender1 = Runtime.Register(new TExecutorMock(Results));
        Sender2 = Runtime.Register(new TExecutorMock(Results));

        Fetches = MakeHolder<TBlockEvents<NBlockIO::TEvFetch>>(Runtime);

        Counters = MakeHolder<TSharedPageCacheCounters>(GetServiceCounters(Runtime.GetDynamicCounters(), "tablets")->GetSubgroup("type", "S_CACHE"));
    }

    TSharedPageCacheMock& Wakeup() {
        auto wakeup = NActors::NewEvent<TKikimrEvents::TEvWakeup>(static_cast<ui64>(EWakeupTag::DoGCManual));
        Send(Sender1, wakeup);

        TWaitForFirstEvent<TKikimrEvents::TEvWakeup> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& SetMemoryConsumer(TIntrusivePtr<NMemory::IMemoryConsumer> consumer) {
        Send(Sender1, NActors::NewEvent<NMemory::TEvConsumerRegistered>(std::move(consumer)));
        TWaitForFirstEvent<NMemory::TEvConsumerRegistered> waiter(Runtime);
        waiter.Wait();
        return *this;
    }

    TSharedPageCacheMock& SetLimit(ui64 limitBytes) {
        auto limit = NActors::NewEvent<NMemory::TEvConsumerLimit>(limitBytes);
        Send(Sender1, limit);

        TWaitForFirstEvent<NMemory::TEvConsumerLimit> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& UpdateConfig(const NKikimrConfig::TAppConfig& appConfig) {
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        request->Record.MutableConfig()->CopyFrom(appConfig);
        Send(Sender1, request.Release());

        TWaitForFirstEvent<NConsole::TEvConsole::TEvConfigNotificationRequest> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& Request(TActorId sender, TIntrusiveConstPtr<TPageCollectionMock> collection, TVector<TPageLocation> locations, EPriority priority = EPriority::Fast) {
        auto request = NActors::NewEvent<TEvRequest>(priority, collection, std::move(locations), ++RequestId);
        Send(sender, request, RequestId);

        TWaitForFirstEvent<TEvRequest> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    static bool MatchesReplyCookie(EPriority priority, ui64 eventCookie) {
        switch (priority) {
            case EPriority::None:
            case EPriority::Fast:
                return eventCookie == NO_QUEUE_COOKIE;
            case EPriority::Bkgr:
                return eventCookie == ASYNC_QUEUE_COOKIE;
            case EPriority::Low:
                return eventCookie == SCAN_QUEUE_COOKIE;
            case EPriority::Bulk:
                return eventCookie == SCAN_QUEUE_COOKIE
                    || eventCookie == TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE;
        }
        return false;
    }

    THashMap<TActorId, TVector<TPageLocation>> TakeFetchActors(
        TIntrusiveConstPtr<IPageCollection> collection,
        const TVector<TPageLocation>& locations,
        ui64 eventCookie = NO_QUEUE_COOKIE)
    {
        const auto& id = collection->Label();
        auto* pending = PendingFetches.FindPtr(id);
        UNIT_ASSERT_C(pending, "No checked fetches for " << id);
        UNIT_ASSERT_C(!locations.empty(), "Empty reply for " << id);
        THashSet<TPageOffset> requested;
        for (const auto& location : locations) {
            UNIT_ASSERT_C(
                requested.insert(location.Offset).second,
                "Repeated reply offset " << location.Offset);
        }

        THashMap<TActorId, TVector<TPageLocation>> groups;
        THashSet<TPageOffset> matched;
        const auto requestedPage = [&](const TPageLocation& page) {
            return requested.contains(page.Offset);
        };
        for (const auto& fetch : *pending) {
            if (!MatchesReplyCookie(fetch.Priority, eventCookie)
                || !AllOf(fetch.Pages, requestedPage))
            {
                continue;
            }
            for (const auto& page : fetch.Pages) {
                UNIT_ASSERT_C(
                    matched.insert(page.Offset).second,
                    "Ambiguous reply for " << id << " at " << page.Offset);
            }
            UNIT_ASSERT(groups.emplace(fetch.Actor, fetch.Pages).second);
        }
        UNIT_ASSERT_C(
            matched.size() == requested.size(),
            "Reply for "
                << id
                << " with cookie "
                << eventCookie
                << " must match complete checked fetches");
        EraseIf(*pending, [&](const auto& fetch) {
            return groups.contains(fetch.Actor);
        });
        if (pending->empty()) {
            PendingFetches.erase(id);
        }
        return groups;
    }

    TSharedPageCacheMock& Provide(TIntrusiveConstPtr<TPageCollectionMock> collection, TVector<TPageLocation> locations,
        ui64 eventCookie = NO_QUEUE_COOKIE) { // event cookie -> queue type
        for (const auto& [sender, pages] : TakeFetchActors(collection, locations, eventCookie)) {
            auto data = NActors::NewEvent<NBlockIO::TEvData>(
                NKikimrProto::OK, collection, pages.size() * 10); // fetch cookie -> requested size
            for (const auto& loc : pages) {
                data->Pages.emplace_back(loc.Offset, TSharedData::Copy(TString(10, 'x')));
            }
            Send(sender, data, eventCookie);
        }

        // TODO: why this broke everything?
        // TWaitForFirstEvent<NBlockIO::TEvData> waiter(Runtime);
        // waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& Fail(TIntrusiveConstPtr<TPageCollectionMock> collection, TVector<TPageLocation> locations,
        ui64 eventCookie = NO_QUEUE_COOKIE) {
        for (const auto& [sender, pages] : TakeFetchActors(collection, locations, eventCookie)) {
            auto data = NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::ERROR, collection, pages.size() * 10);
            for (const auto& location : pages) {
                data->Pages.emplace_back(location.Offset, TSharedData{});
            }
            Send(sender, data, eventCookie);
        }

        return *this;
    }

    TSharedPageCacheMock& Attach(TActorId sender, TIntrusiveConstPtr<TPageCollectionMock> collection,
        ECacheMode cacheMode = ECacheMode::Regular, TVector<TEvAttach::TBtreeSeed> btreeSeeds = {},
        bool replayStickyWalk = false) {
        auto attach = NActors::NewEvent<TEvAttach>(collection, cacheMode, std::move(btreeSeeds), replayStickyWalk);
        Send(sender, attach);

        TWaitForFirstEvent<TEvAttach> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& Detach(TActorId sender, TIntrusiveConstPtr<TPageCollectionMock> collection) {
        auto detach = NActors::NewEvent<TEvDetach>(collection->Label());
        Send(sender, detach);

        TWaitForFirstEvent<TEvDetach> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& Unregister(TActorId sender) {
        auto unregister = NActors::NewEvent<TEvUnregister>();
        Send(sender, unregister);

        TWaitForFirstEvent<TEvUnregister> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& CheckFetches(const TVector<TFetch>& expected) {
        if (expected.empty()) {
            Runtime.SimulateSleep(TDuration::Seconds(1));
        } else {
            Runtime.WaitFor(TStringBuilder() << "fetches #" << RequestId, 
                [&]{return Fetches->size() >= expected.size();}, TDuration::Seconds(5));
        }

        TVector<TFetch> actual;
        for (auto& f : *Fetches) {
            auto &fetch = *f->Get();
            actual.push_back({fetch.Cookie, fetch.PageCollection, fetch.Pages});
            PendingFetches[fetch.PageCollection->Label()].push_back(
                { f->GetRecipientRewrite(), fetch.Priority, fetch.Pages });
        }
        Fetches->clear();

        Cerr << "Checking fetches#" << RequestId << Endl;
        CheckFetches(expected, actual);

        return *this;
    }

    THashMap<TPageId, TSharedPageRef> CheckResults(TVector<TFetch> expected, NKikimrProto::EReplyStatus status = NKikimrProto::OK) {
        if (expected.empty()) {
            Runtime.SimulateSleep(TDuration::Seconds(1));
        } else {
            Runtime.WaitFor(TStringBuilder() << "results #" << RequestId, 
                [&]{return Results.size() >= expected.size();}, TDuration::Seconds(5));
        }
        
        TVector<TFetch> actual;
        THashMap<TPageId, TSharedPageRef> pages;
        for (auto& r : Results) {
            UNIT_ASSERT_VALUES_EQUAL(r->Get()->Status, status);
            auto& result = *r->Get();
            actual.push_back(TFetch{result.Cookie, result.PageCollection, {}});
            for (auto& p : r->Get()->Pages) {
                actual.back().Pages.push_back(r->Get()->PageCollection->GetLocation(p.Offset.AsPageIndex()));
                pages.emplace(p.Offset.AsPageIndex(), p.Page);
            }
        }
        Results.clear();
        
        Cerr << "Checking results#" << RequestId << Endl;
        CheckFetches(expected, actual);

        return pages;
    }

    void CheckFetches(TVector<TFetch> expected, TVector<TFetch> actual) {
        // blocked results to different senders may be reordered, sort them before check:
        auto cmp = [](const auto& l, const auto& r){
            if (l.PageCollection->Label() != r.PageCollection->Label()) {
                return l.PageCollection->Label() < r.PageCollection->Label();
            }
            if (l.Cookie != r.Cookie) {
                return l.Cookie < r.Cookie;
            }
            return l.Pages < r.Pages;
        };
        Sort(expected, cmp);
        Sort(actual, cmp);
        // pages within a single fetch may also be in any order (e.g. from THashSet iteration)
        for (auto& f : expected) Sort(f.Pages);
        for (auto& f : actual) Sort(f.Pages);

        Cerr << "Expected:" << Endl;
        for (auto f : expected) {
            Cerr << "  " << f.DebugString() << Endl;
        }
        Cerr << "Actual:" << Endl;
        for (auto f : actual) {
            Cerr << "  " << f.DebugString() << Endl;
        }

        UNIT_ASSERT_VALUES_EQUAL(actual.size(), expected.size());
        for (auto i : xrange(expected.size())) {
            UNIT_ASSERT_VALUES_EQUAL(actual[i].PageCollection->Label(), expected[i].PageCollection->Label());
            UNIT_ASSERT_VALUES_EQUAL(actual[i].Pages, expected[i].Pages);
            UNIT_ASSERT_VALUES_EQUAL(actual[i].Cookie, expected[i].Cookie);
        }
    }

    void Send(TActorId sender, IEventBase* ev, ui64 cookie = 0) {
        Runtime.Send(IEventHandle::Create(ActorId, sender, ev, 0, cookie), 0, true);
    }

    TTestActorRuntime Runtime;
    TActorId ActorId;
    ui64 RequestId = 0;
    THolder<TSharedPageCacheCounters> Counters;

    THolder<TBlockEvents<NBlockIO::TEvFetch>> Fetches;
    std::deque<NSharedCache::TEvResult::TPtr> Results;

    struct TCheckedFetch {
        TActorId Actor;
        EPriority Priority;
        TVector<TPageLocation> Pages;
    };

    THashMap<TLogoBlobID, TVector<TCheckedFetch>> PendingFetches;

    TActorId Sender1;
    TActorId Sender2;
    TIntrusiveConstPtr<TPageCollectionMock> Collection1 = new TPageCollectionMock(1, 100);
    TIntrusiveConstPtr<TPageCollectionMock> Collection2 = new TPageCollectionMock(2, 100);
};

Y_UNIT_TEST_SUITE(TSharedCacheMetadataMemory) {
    Y_UNIT_TEST(MetaLookupReusesRegisteredCoreAndRetainsOwner) {
        TSharedPageCacheMock sharedCache;
        TRecord record(0);
        auto raw = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, raw.size(), 0), raw.size());
        TIntrusiveConstPtr<NPageCollection::TPageCollection> registered = new NPageCollection::TPageCollection(id, raw);
        const auto owner = sharedCache.Runtime.AllocateEdgeActor();
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        sharedCache.Send(owner, NActors::NewEvent<TEvAttach>(registered, ECacheMode::Regular));
        TWaitForFirstEvent<TEvAttach> attached(sharedCache.Runtime);
        attached.Wait();
        const i64 bytes = sharedCache.Counters->MetadataBytes->Val();

        auto duplicate = TSharedData::Copy(raw.data(), raw.size());
        TIntrusiveConstPtr<NPageCollection::TPageCollection> candidate =
            new NPageCollection::TPageCollection(id, duplicate);
        sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ candidate }, 77), 99);
        auto response = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 99);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Cookie, 77);
        UNIT_ASSERT(response->Get()->PageCollection.Get() == candidate.Get());
        UNIT_ASSERT(response->Get()->SharedCollections.at(0).Get() == registered.Get());
        UNIT_ASSERT(response->Get()->Pages.empty());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), bytes);
        sharedCache.Unregister(owner);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
        sharedCache.Unregister(reader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);
        UNIT_ASSERT(
            response->Get()->SharedCollections.at(0)->GetMetadataBuffer().data() == raw.data());
    }

    Y_UNIT_TEST(MetaLookupMissRegistersUntilUnregister) {
        TSharedPageCacheMock sharedCache;
        TRecord record(0);
        auto raw = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, raw.size(), 0), raw.size());
        TIntrusiveConstPtr<NPageCollection::TPageCollection> candidate = new NPageCollection::TPageCollection(id, raw);
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ candidate }, 0));
        auto response = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
        UNIT_ASSERT(response->Get()->PageCollection.Get() == candidate.Get());
        UNIT_ASSERT(response->Get()->SharedCollections.at(0).Get() == candidate.Get());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->MetadataBytes->Val(), candidate->GetMetadataMemoryUsage());
        sharedCache.Unregister(reader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);
        UNIT_ASSERT(response->Get()->SharedCollections.at(0).Get() == candidate.Get());
    }

    Y_UNIT_TEST(MetaLookupConcurrentMissesShareTheFirstRegisteredCollection) {
        TSharedPageCacheMock sharedCache;
        TRecord record(0);
        auto raw = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, raw.size(), 0), raw.size());
        auto first = MakeIntrusiveConst<NPageCollection::TPageCollection>(id, raw);
        auto second =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, TSharedData::Copy(raw.data(), raw.size()));
        const auto firstReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto secondReader = sharedCache.Runtime.AllocateEdgeActor();

        // Both lookups precede any ordinary page request or attachment
        sharedCache.Send(firstReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ first }, 77), 99);
        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ second }, 78), 100);
        auto firstReply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(firstReader);
        auto secondReply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(firstReply->Cookie, 99);
        UNIT_ASSERT_VALUES_EQUAL(secondReply->Cookie, 100);
        UNIT_ASSERT_VALUES_EQUAL(firstReply->Get()->Cookie, 77);
        UNIT_ASSERT_VALUES_EQUAL(secondReply->Get()->Cookie, 78);
        UNIT_ASSERT(firstReply->Get()->PageCollection.Get() == first.Get());
        UNIT_ASSERT(secondReply->Get()->PageCollection.Get() == second.Get());
        UNIT_ASSERT(firstReply->Get()->SharedCollections.at(0).Get() == first.Get());
        UNIT_ASSERT(secondReply->Get()->SharedCollections.at(0).Get() == first.Get());
        UNIT_ASSERT(firstReply->Get()->Pages.empty());
        UNIT_ASSERT(secondReply->Get()->Pages.empty());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->MetadataBytes->Val(), first->GetMetadataMemoryUsage());

        sharedCache.Unregister(firstReader);
        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ second }, 79));
        auto repeated = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT(repeated->Get()->SharedCollections.at(0).Get() == first.Get());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        sharedCache.Unregister(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);

        // Once the registry entry expires a later load can register a new descriptor
        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ second }, 80));
        auto fresh = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT(fresh->Get()->SharedCollections.at(0).Get() == second.Get());
        sharedCache.Unregister(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
    }

    Y_UNIT_TEST(MetaLookupSharesGlobsAcrossOwners) {
        TSharedPageCacheMock sharedCache;
        auto raw = NTable::NPage::TExtBlobsWriter{}.Make(true);
        const TLogoBlobID id(1, 1, 10, 1, 0, 1);
        auto first = MakeIntrusiveConst<NTable::NPage::TExtBlobs>(raw, id);
        auto second = MakeIntrusiveConst<NTable::NPage::TExtBlobs>(
            TSharedData::Copy(raw.data(), raw.size()), id);
        const auto firstReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto secondReader = sharedCache.Runtime.AllocateEdgeActor();

        sharedCache.Send(firstReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ first }, 1));
        auto firstReply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(firstReader);
        UNIT_ASSERT(firstReply->Get()->SharedCollections.at(0).Get() == first.Get());

        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ second }, 2));
        auto secondReply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT(secondReply->Get()->PageCollection.Get() == second.Get());
        UNIT_ASSERT(secondReply->Get()->SharedCollections.at(0).Get() == first.Get());
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->MetadataBytes->Val(), first->GetMetadataMemoryUsage());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        sharedCache.Unregister(firstReader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        sharedCache.Unregister(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
    }

    Y_UNIT_TEST(EquivalentOrdinaryAttachChargesCanonicalDescriptor) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        TSharedPageCacheMock sharedCache(config);
        const TString body(10, 'x');
        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, body.size(), 0));
        record.Push(ui32(EPage::DataPage), body);
        auto raw = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, raw.size(), 0), raw.size());
        auto first = MakeIntrusiveConst<NPageCollection::TPageCollection>(id, raw);
        auto second = MakeIntrusiveConst<NPageCollection::TPageCollection>(
            id, TSharedData::Copy(raw.data(), raw.size()));
        const auto firstReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto secondReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto location = first->GetLocation(0);
        auto saved = THolder<TEvSaveCompactedPages>(NActors::NewEvent<TEvSaveCompactedPages>(first));
        auto page = MakeIntrusive<TPage>(
            location.Offset, location.Size, location.Type, location.Crc32, nullptr);
        page->ProvideBody(TSharedData::Copy(body.data(), body.size()));
        saved->Pages.push_back(std::move(page));
        sharedCache.Send(firstReader, saved.Release());
        TWaitForFirstEvent<TEvSaveCompactedPages> staged(sharedCache.Runtime);
        staged.Wait();

        sharedCache.Send(firstReader, NActors::NewEvent<TEvAttach>(first, ECacheMode::Regular));
        TWaitForFirstEvent<TEvAttach> attached(sharedCache.Runtime);
        attached.Wait();
        sharedCache.Send(secondReader, NActors::NewEvent<TEvAttach>(second, ECacheMode::TryKeepInMemory));
        auto preload = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(preload->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(preload->Get()->Pages.size(), 1);
        UNIT_ASSERT(preload->Get()->PageCollection.Get() == first.Get());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->MetadataBytes->Val(), first->GetMetadataMemoryUsage());

        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ second }, 0));
        auto response = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT(response->Get()->PageCollection.Get() == second.Get());
        UNIT_ASSERT(response->Get()->SharedCollections.at(0).Get() == first.Get());

        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, second, TVector<TPageLocation>{ location }));
        auto hit = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(hit->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(hit->Get()->Pages.size(), 1);
        UNIT_ASSERT(hit->Get()->PageCollection.Get() == first.Get());
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->MetadataBytes->Val(), first->GetMetadataMemoryUsage());
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST_TWIN(MetaLookupChecksStorageGroup, ChangeDataGroup) {
        TSharedPageCacheMock sharedCache;
        TRecord record(0);
        auto raw = record.Finish();
        const TPageCollectionId id{ { 0, TLogoBlobID(1, 1, 10, 1, raw.size(), 0), raw.size() }, 0 };
        TIntrusiveConstPtr<NPageCollection::TPageCollection> registered =
            new NPageCollection::TPageCollection(id, raw);
        const auto owner = sharedCache.Runtime.AllocateEdgeActor();
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        sharedCache.Send(owner, NActors::NewEvent<TEvAttach>(registered, ECacheMode::Regular));
        TWaitForFirstEvent<TEvAttach> attached(sharedCache.Runtime);
        attached.Wait();
        const ui64 registeredBytes = registered->GetMetadataMemoryUsage();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), registeredBytes);
        {
            auto candidateId = id;
            if (ChangeDataGroup) {
                ++candidateId.DataGroup;
            } else {
                ++candidateId.LargeGlobId.Group;
            }
            auto candidate = MakeIntrusiveConst<NPageCollection::TPageCollection>(
                candidateId, TSharedData::Copy(raw.data(), raw.size()));
            sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ candidate }, 0));
            auto response = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
            UNIT_ASSERT(response->Get()->SharedCollections.at(0).Get() == candidate.Get());
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), registeredBytes);

            // The scan's ownership handoff must preserve the same collision fallback
            const auto parent = sharedCache.Runtime.AllocateEdgeActor();
            sharedCache.Send(parent, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ candidate }, 0));
            auto handoff = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(parent);
            UNIT_ASSERT(handoff->Get()->SharedCollections.at(0).Get() == candidate.Get());
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), registeredBytes);
            sharedCache.Unregister(parent);
        }
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), registeredBytes);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);

        auto matching = MakeIntrusiveConst<NPageCollection::TPageCollection>(id, raw);
        sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ matching }, 0));
        auto original = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
        UNIT_ASSERT(original->Get()->SharedCollections.at(0).Get() == registered.Get());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
        sharedCache.Unregister(reader);
        sharedCache.Unregister(owner);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
    }

    Y_UNIT_TEST(MetaLookupBatchPreservesOrderAndOwnership) {
        TSharedPageCacheMock sharedCache;
        TRecord record(0);
        const auto raw = record.Finish();
        const auto descriptor = [&](ui32 step, ui32 dataGroup) {
            const TPageCollectionId id{
                { 0, TLogoBlobID(1, 1, step, 1, raw.size(), 0), raw.size() },
                dataGroup,
            };
            return MakeIntrusiveConst<NPageCollection::TPageCollection>(id, raw);
        };
        const auto registered = descriptor(10, 0);
        const auto registeredOtherGroup = descriptor(11, 0);
        const auto owner = sharedCache.Runtime.AllocateEdgeActor();
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        sharedCache.Send(
            owner, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ registered, registeredOtherGroup }));
        sharedCache.Runtime.GrabEdgeEvent<TEvResult>(owner);

        const auto matching = descriptor(10, 0);
        const auto newCollection = descriptor(12, 0);
        const auto mismatching = descriptor(11, 1);
        sharedCache.Send(
            reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ matching, newCollection, mismatching }, 42),
            89);
        const auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
        UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, 89);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Cookie, 42);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(reply->Get()->Pages.empty());
        UNIT_ASSERT(reply->Get()->PageCollection.Get() == matching.Get());
        const auto& collections = reply->Get()->SharedCollections;
        UNIT_ASSERT_VALUES_EQUAL(collections.size(), 3);
        UNIT_ASSERT(collections[0].Get() == registered.Get());
        UNIT_ASSERT(collections[1].Get() == newCollection.Get());
        UNIT_ASSERT(collections[2].Get() == mismatching.Get());
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);
        sharedCache.Unregister(reader);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(RequestOutlivesCollectionTeardown) {
        THashMap<TLogoBlobID, TCollection> collections;
        TRequest request;
        auto descriptor = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u, ui64{ 100 });
        const auto id = descriptor->Label();
        auto& collection = collections[id];
        collection.Id = id;
        collection.PageCollection = descriptor;
        request.PageCollection = descriptor;
        collection.AddRequest(request);
        collection.PageCollection = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u, ui64{ 200 });
        collections.erase(id);
        UNIT_ASSERT(!request.CollectionOwner);
        UNIT_ASSERT(request.PageCollection.Get() == descriptor.Get());
        request.ReleaseCollection();
    }
}

Y_UNIT_TEST_SUITE(TBlockIO_Actor) {
    Y_UNIT_TEST(PoisonRepliesToActiveRead) {
        for (bool globs : { false, true }) {
            TTestBasicRuntime runtime;
            runtime.Initialize(TAppPrepare().Unwrap());
            const auto sender = runtime.AllocateEdgeActor();
            const auto proxy = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakeBlobStorageProxyID(1), proxy);

            TRecord record(1);
            record.Push(TLogoBlobID(1, 1, 1, 1, 10, 0));
            record.Push(ui32(globs ? EPage::Globs : EPage::DataPage), TString(10, 'x'));
            auto raw = record.Finish();
            const TLargeGlobId id(1, TLogoBlobID(1, 1, 2, 1, raw.size(), 0), raw.size());
            auto collection = MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(raw));
            const ui64 eventCookie = 42;
            const ui64 requestCookie = 10;
            const auto bioActor = runtime.Register(new NBlockIO::TBlockIO({}, eventCookie));
            runtime.Send(IEventHandle::Create(bioActor, sender,
                NActors::NewEvent<NBlockIO::TEvFetch>(EPriority::Fast, collection, TVector<NKikimr::NTable::NPage::TPageLocation>{ collection->GetLocation(0) }, requestCookie)));
            auto read = runtime.GrabEdgeEvent<TEvBlobStorage::TEvGet>(proxy, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(read->Sender, bioActor);

            runtime.Send(IEventHandle::Create(bioActor, sender, new TEvents::TEvPoison()));
            auto result = runtime.GrabEdgeEvent<NBlockIO::TEvData>(sender, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::ERROR);
            UNIT_ASSERT_VALUES_EQUAL(result->Cookie, eventCookie);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Cookie, requestCookie);
            UNIT_ASSERT(result->Get()->PageCollection == collection);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Pages.size(), 1);
            UNIT_ASSERT(!result->Get()->Pages[0].Data);
        }
    }
}

Y_UNIT_TEST_SUITE(TSharedPageCache_Actor) {

    Y_UNIT_TEST(Request_Basics) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
    }

    Y_UNIT_TEST(Request_Failed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(4), _P(5)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(5), _P(6)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(6), _P(7)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{20, sharedCache.Collection2, {_P(4), _P(5)}},
            TFetch{20, sharedCache.Collection1, {_P(5), _P(6)}},
            TFetch{20, sharedCache.Collection2, {_P(6), _P(7)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 9);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 9);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Fail(sharedCache.Collection1, { _P(1), _P(2), _P(3) });
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}},
            TFetch{3, sharedCache.Collection1, {}}
        }, NKikimrProto::ERROR);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4); // TODO: should be 2?

        sharedCache.Provide(sharedCache.Collection1, {_P(5), _P(6)});
        sharedCache.CheckResults({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2); // TODO: should be 1?
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Provide(sharedCache.Collection2, {_P(6), _P(7)});
        sharedCache.Provide(sharedCache.Collection2, {_P(4), _P(5)});
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection2, {_P(6), _P(7)}},
            TFetch{2, sharedCache.Collection2, {_P(4), _P(5)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);
    }

    Y_UNIT_TEST(Request_Queue) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1), _P(2), _P(3)}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(1), _P(2)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 8);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(3), _P(4)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(3), _P(4)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            // TODO: shouldn't we finish with Collection1 page 5?
            TFetch{20, sharedCache.Collection2, {_P(1), _P(2)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection2, {_P(1), _P(2)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(3)}},
            TFetch{10, sharedCache.Collection1, {_P(5)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection2, { _P(3) }, ASYNC_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection1, { _P(5) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {_P(1), _P(2), _P(3)}},
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 2);
    }

    Y_UNIT_TEST(Request_Queue_BulkFetchesPendingBackgroundPage) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetAsyncQueueInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);
        const auto page = _P(1);
        const auto blocker = _P(0);

        sharedCache.Request(
            sharedCache.Sender1, sharedCache.Collection2, { blocker }, EPriority::Bkgr);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { blocker } } });
        sharedCache.Request(
            sharedCache.Sender1, sharedCache.Collection1, { page }, EPriority::Bkgr);
        sharedCache.CheckFetches({});

        sharedCache.Request(
            sharedCache.Sender2, sharedCache.Collection1, { page }, EPriority::Bulk);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { page } } });
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.CheckResults({ TFetch{ 2, sharedCache.Collection1, {} } }, NKikimrProto::RACE);

        sharedCache.Provide(sharedCache.Collection1, { page }, SCAN_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 3, sharedCache.Collection1, { page } } });
        sharedCache.Provide(sharedCache.Collection2, { blocker }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { blocker } } });
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(Request_Queue_Failed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(2)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(3)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(4)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(5)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(6)}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(1)}},
            TFetch{10, sharedCache.Collection1, {_P(2)}},
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Fail(sharedCache.Collection1, { _P(1) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}},
            TFetch{2, sharedCache.Collection1, {}},
            TFetch{3, sharedCache.Collection1, {}},
            TFetch{5, sharedCache.Collection1, {}},
        }, NKikimrProto::ERROR);
        sharedCache.CheckFetches({
            // page 2 is still in-fly
            TFetch{10, sharedCache.Collection2, {_P(4)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4); // TODO: should be 2

        sharedCache.Provide(sharedCache.Collection1, {_P(2)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(6)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2); // TODO: should be 1
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Provide(sharedCache.Collection2, {_P(6)}, ASYNC_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection2, {_P(4)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{6, sharedCache.Collection2, {_P(6)}},
            TFetch{4, sharedCache.Collection2, {_P(4)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);
    }

    Y_UNIT_TEST(Request_Queue_Fast) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5)}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(1), _P(2)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(6)}, EPriority::Fast);
        sharedCache.CheckFetches({
            TFetch{50, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(6)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 10);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(6)});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(6)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(5)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {_P(5)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.SetLimit(0).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
    }

    Y_UNIT_TEST(Request_Sequential) {
        TSharedPageCacheMock sharedCache;
        
        {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
            sharedCache.CheckFetches({
                TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

            sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
            sharedCache.CheckResults({
                TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        }

        {
            sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1), _P(2)});
            sharedCache.CheckFetches({
                TFetch{20, sharedCache.Collection2, {_P(1), _P(2)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

            sharedCache.Provide(sharedCache.Collection2, {_P(1), _P(2)});
            sharedCache.CheckResults({
                TFetch{2, sharedCache.Collection2, {_P(1), _P(2)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        }
    }

    Y_UNIT_TEST(Request_Cached) {
        TSharedPageCacheMock sharedCache;
        
        for (TPageId pageId : xrange(1, 8)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {_P(pageId)}}
            });

            sharedCache.Provide(sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckResults({
                TFetch{pageId, sharedCache.Collection1, {_P(pageId)}}
            });
        }

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5), _P(6), _P(7)});
            sharedCache.CheckFetches({
                TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 10);

            sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
            sharedCache.CheckResults({
                TFetch{8, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5), _P(6), _P(7)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 5);
        }
    }

    Y_UNIT_TEST(Request_Different_Collections) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1), _P(2)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{20, sharedCache.Collection2, {_P(1), _P(2)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Provide(sharedCache.Collection2, {_P(1), _P(2)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection2, {_P(1), _P(2)}}
        });
    }

    Y_UNIT_TEST(Request_Different_Pages) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(4), _P(5)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{20, sharedCache.Collection1, {_P(4), _P(5)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Provide(sharedCache.Collection1, {_P(4), _P(5)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(4), _P(5)}}
        });
    }

    Y_UNIT_TEST(Request_Different_Pages_Reversed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(4), _P(5)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{20, sharedCache.Collection1, {_P(4), _P(5)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(4), _P(5)});
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection1, {_P(4), _P(5)}},
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
    }

    Y_UNIT_TEST(Request_Subset) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(2)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(1), _P(2)}}
        });
    }

    Y_UNIT_TEST(Request_Subset_Shuffled) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(3), _P(1)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(3), _P(1)}}
        });
    }

    Y_UNIT_TEST(Request_Superset) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Provide(sharedCache.Collection1, {_P(4)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)}}
        });
    }

    Y_UNIT_TEST(Request_Superset_Reversed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(4)});
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)}}
        });
    }

    Y_UNIT_TEST(Request_Crossing) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(3), _P(4)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Provide(sharedCache.Collection1, {_P(4)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(3), _P(4)}}
        });
    }

    Y_UNIT_TEST(Request_Crossing_Reversed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(3), _P(4)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(4)});
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(3), _P(4)}}
        });
    }

    Y_UNIT_TEST(Request_Crossing_Shuffled) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(4), _P(3)});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.Provide(sharedCache.Collection1, {_P(4)});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}},
            TFetch{2, sharedCache.Collection1, {_P(4), _P(3)}}
        });
    }

    Y_UNIT_TEST(Attach_Basics) {
        TSharedPageCacheMock sharedCache;
        
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        // call again
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);
    }

    Y_UNIT_TEST(Attach_Request) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
    }

    Y_UNIT_TEST(Detach_Basics) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection2);
        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        // call again
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Detach(sharedCache.Sender2, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);
    }

    Y_UNIT_TEST(Metadata_AttachmentLifetime) {
        TSharedPageCacheMock sharedCache;
        const i64 usage = 104;
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, usage);
        const auto& counters = *sharedCache.Counters;
        const auto check = [&](i64 attached, i64 detached, ui64 detachedCollections) {
            UNIT_ASSERT_VALUES_EQUAL(counters.CollectionMetadataBytes->Val(), attached + detached);
            UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), detached);
            UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), detachedCollections);
        };

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(1) } } });
        sharedCache.Provide(sharedCache.Collection1, { _P(1) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(1) } } });
        check(usage, 0, 0);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1);
        check(usage, 0, 0);
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        check(usage, 0, 0);
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        check(usage, 0, 0);
        sharedCache.Detach(sharedCache.Sender2, sharedCache.Collection1);
        check(0, usage, 1);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        check(usage, 0, 0);
        sharedCache.Unregister(sharedCache.Sender1);
        check(0, usage, 1);
        sharedCache.Unregister(sharedCache.Sender1);
        check(0, usage, 1);

        sharedCache.SetLimit(0).Wakeup();
        check(0, 0, 0);
    }

    Y_UNIT_TEST(Metadata_DescriptorReplacementDuringRead) {
        TSharedPageCacheMock sharedCache;
        const i64 original = 104;
        const i64 replacement = 192;
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, original);
        const TIntrusiveConstPtr<TPageCollectionMock> reloaded = new TPageCollectionMock(1, 100, replacement);
        const auto& counters = *sharedCache.Counters;
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, original + PAGE_TOTAL_SIZE);
        sharedCache.Attach(sharedCache.Sender2, reloaded);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, replacement + PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), replacement);
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.CollectionMetadataBytes->Val(), replacement);
        sharedCache.Provide(sharedCache.Collection1, { _P(1) });
        sharedCache.Runtime.WaitFor("metadata read result", [&] {
            return !sharedCache.Results.empty();
        }, TDuration::Seconds(5));
        UNIT_ASSERT(sharedCache.Results.front()->Get()->PageCollection.Get() == sharedCache.Collection1.Get());
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, replacement + PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), replacement);
        sharedCache.Unregister(sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(counters.CollectionMetadataBytes->Val(), replacement);
        sharedCache.Unregister(sharedCache.Sender2);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), replacement);
        sharedCache.SetLimit(0).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(counters.CollectionMetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
    }

    Y_UNIT_TEST_TWIN(Metadata_PreloadReservationReportedOnAttach, ReserveActivePages) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        if (!ReserveActivePages) {
            config.SetActivePagesReservationPercent(0);
        }
        TSharedPageCacheMock sharedCache(config);
        auto collection =
            MakeIntrusiveConst<TPageCollectionMock>(ui64{ 1 }, ui32{ 1 }, ui64{ 104 });
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);

        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory);
        const auto& counters = *sharedCache.Counters;
        const ui64 metadataBytes = collection->GetMetadataMemoryUsage();
        const ui64 usedBytes = metadataBytes + PAGE_TOTAL_SIZE;
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), metadataBytes);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), usedBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, usedBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, usedBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.MetadataBytes, metadataBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, 0);
        sharedCache.CheckFetches({ TFetch{ 10, collection, { _P(0) } } });
        sharedCache.Provide(collection, { _P(0) }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, collection, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, usedBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, usedBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.MetadataBytes, metadataBytes);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(Metadata_PreloadCanFinishWithReplacedDescriptor) {
        for (bool fail : { false, true }) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetMemoryLimit(4096);
            TSharedPageCacheMock sharedCache(config);
            sharedCache.Collection1 = new TPageCollectionMock(1, 1, 104);
            const TIntrusiveConstPtr<TPageCollectionMock> replacement = new TPageCollectionMock(1, 1, 192);

            sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
            sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(0) } } });
            sharedCache.Attach(sharedCache.Sender2, replacement, ECacheMode::TryKeepInMemory);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 192);
            sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
            sharedCache.Detach(sharedCache.Sender2, replacement);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 192);

            if (fail) {
                sharedCache.Fail(sharedCache.Collection1, { _P(0) }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            } else {
                sharedCache.Provide(sharedCache.Collection1, { _P(0) }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            }
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), fail ? 0 : 192);
            sharedCache.SetLimit(0).Wakeup();
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        }
    }

    Y_UNIT_TEST(Metadata_CancelledRequestsRetainFetchesUntilLastError) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = new TPageCollectionMock(1, 2, 104);
        const TIntrusiveConstPtr<TPageCollectionMock> replacement = new TPageCollectionMock(1, 2, 192);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(0) });
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(1) });
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { _P(0) } },
            TFetch{ 10, sharedCache.Collection1, { _P(1) } },
        });
        sharedCache.Attach(sharedCache.Sender2, replacement);
        sharedCache.Unregister(sharedCache.Sender1);
        sharedCache.CheckResults({
                                     TFetch{ 1, sharedCache.Collection1, {} },
                                     TFetch{ 2, sharedCache.Collection1, {} },
                                 }, NKikimrProto::RACE);
        sharedCache.Unregister(sharedCache.Sender2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 192);

        sharedCache.Fail(sharedCache.Collection1, { _P(0) });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 192);
        sharedCache.Fail(sharedCache.Collection1, { _P(1) });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 0);
    }

    Y_UNIT_TEST(Metadata_QueuedFetchCanUseRetiredDescriptor) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        config.SetAsyncQueueInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = new TPageCollectionMock(1, 2, 104);
        const TIntrusiveConstPtr<TPageCollectionMock> replacement = new TPageCollectionMock(1, 2, 192);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(0), _P(1) }, EPriority::Bkgr);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(0) } } });
        sharedCache.Attach(sharedCache.Sender2, replacement);
        sharedCache.Provide(sharedCache.Collection1, { _P(0) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 192);
        sharedCache.Provide(sharedCache.Collection1, { _P(1) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(0), _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 192);
    }

    Y_UNIT_TEST(Metadata_GlobsReplyKeepsOversizedPage) {
        NTable::NPage::TExtBlobsWriter writer;
        for (ui32 i = 0; i < 128; ++i) {
            writer.Put(TGlobId(TLogoBlobID(1, 1, i + 1, 1, 100, 1), 1));
        }
        auto raw = writer.Make();
        const ui64 bodyBytes = raw.size();
        const ui64 pageBytes = sizeof(TPage) + bodyBytes;
        UNIT_ASSERT_GT(pageBytes, DefaultMemoryLimit);

        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, bodyBytes, 0));
        record.Push(ui32(EPage::Globs), raw.Slice());
        auto rawSource = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, rawSource.size(), 0), rawSource.size());
        const auto source =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(rawSource));
        const auto location = source->GetLocation(0);

        TSharedPageCacheMock sharedCache;
        const auto firstReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto secondReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto& counters = *sharedCache.Counters;
        sharedCache.Send(firstReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, source, TVector<TPageLocation>{ location }));
        sharedCache.CheckFetches({ TFetch{ bodyBytes, source, { location } } });
        const auto fetchActors = sharedCache.TakeFetchActors(source, { location });
        UNIT_ASSERT_VALUES_EQUAL(fetchActors.size(), 1);
        auto result = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::OK, source, bodyBytes));
        result->Pages.emplace_back(location.Offset, std::move(raw));
        sharedCache.Send(fetchActors.begin()->first, result.Release(), NO_QUEUE_COOKIE);
        const auto first = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(firstReader);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Pages.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), pageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            counters.UsedBytes->Val(), pageBytes + source->GetMetadataMemoryUsage());

        sharedCache.Send(secondReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, source, TVector<TPageLocation>{ location }));
        sharedCache.CheckFetches({});
        const auto second = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(secondReader);
        UNIT_ASSERT_VALUES_EQUAL(second->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(second->Get()->Pages.size(), 1);
        const TPinnedPageRef firstBody(first->Get()->Pages.front().Page);
        const TPinnedPageRef secondBody(second->Get()->Pages.front().Page);
        UNIT_ASSERT(firstBody.GetData().data() == secondBody.GetData().data());
        UNIT_ASSERT_VALUES_EQUAL(counters.CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), pageBytes);
    }

    Y_UNIT_TEST_TWIN(Metadata_GlobsPromotionAndIndependentExpiry, PromoteDuringFetch) {
        using TExtBlobs = NTable::NPage::TExtBlobs;

        NTable::NPage::TExtBlobsWriter writer;
        for (ui32 i = 0; i < 512; ++i) {
            writer.Put(TGlobId(TLogoBlobID(1, 1, i + 1, 1, 100, 1), 1));
        }
        auto raw = writer.Make();
        const char* const bufferAddress = raw.data();
        const ui64 bodyBytes = raw.size();
        const ui64 pageBytes = sizeof(TPage) + bodyBytes;

        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, bodyBytes, 0));
        record.Push(ui32(EPage::Globs), raw.Slice());
        auto rawSource = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, rawSource.size(), 0), rawSource.size());
        const auto source =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(rawSource));
        const auto location = source->GetLocation(0);
        const ui64 sourceBytes = source->GetMetadataMemoryUsage();
        const auto pseudoLabel = TExtBlobs::CollectionLabel(source->Label());

        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4 * pageBytes);
        config.SetActivePagesReservationPercent(50);
        TSharedPageCacheMock sharedCache(config);
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        const auto metadataOwner = sharedCache.Runtime.AllocateEdgeActor();
        const auto& counters = *sharedCache.Counters;
        const auto requestGlobs = [&](EPriority priority = EPriority::Fast) {
            sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(priority, source, TVector<NKikimr::NTable::NPage::TPageLocation>{ location }));
        };
        const auto receiveGlobs = [&] {
            auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Pages.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Pages.front().Offset, location.Offset);
            return NSharedCache::TPinnedPageRef(reply->Get()->Pages.front().Page).GetData();
        };
        const auto attachMetadata = [&](TSharedData body, bool retainsPage) {
            auto descriptor = MakeIntrusiveConst<TExtBlobs>(
                std::move(body), pseudoLabel, TExtBlobs::TOrigin{ source->Label(), location });
            sharedCache.Send(metadataOwner, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ descriptor }, 0));
            auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(metadataOwner);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->SharedCollections.size(), 1);
            UNIT_ASSERT(
                reply->Get()->SharedCollections.at(0)->GetMetadataBuffer().data() == bufferAddress);
            UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), retainsPage ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.ActiveBytes->Val(), retainsPage ? sizeof(TPage) : 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), retainsPage ? 0 : 1);
            UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), retainsPage ? 0 : sizeof(TPage));
            UNIT_ASSERT_VALUES_EQUAL(
                counters.MetadataBytes->Val(),
                sourceBytes + reply->Get()->SharedCollections.at(0)->GetMetadataMemoryUsage());
            UNIT_ASSERT_VALUES_EQUAL(
                counters.UsedBytes->Val(),
                counters.MetadataBytes->Val()
                    + counters.LoadInFlyBytes->Val()
                    + counters.ActiveBytes->Val()
                    + counters.PassiveBytes->Val());
        };
        const auto detach = [&](const TActorId& owner, const TLogoBlobID& label) {
            sharedCache.Send(owner, NActors::NewEvent<TEvDetach>(label));
            TWaitForFirstEvent<TEvDetach> waiter(sharedCache.Runtime);
            waiter.Wait();
        };
        const auto checkRegularPage = [&] {
            UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(counters.ActiveBytes->Val(), pageBytes);
            UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), sourceBytes);
            UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), sourceBytes + pageBytes);
        };

        const auto takeFetchActor = [&](ui64 fetchType) {
            sharedCache.CheckFetches({ TFetch{ bodyBytes, source, { location } } });
            const auto fetchActors = sharedCache.TakeFetchActors(source, { location }, fetchType);
            UNIT_ASSERT_VALUES_EQUAL(fetchActors.size(), 1);
            return fetchActors.begin()->first;
        };
        const auto failGlobs = [&](const TActorId& fetchActor) {
            auto failed = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::ERROR, source, bodyBytes));
            failed->Pages.emplace_back(location.Offset, TSharedData{});
            sharedCache.Send(fetchActor, failed.Release(), NO_QUEUE_COOKIE);
            sharedCache.CheckFetches({});
        };

        requestGlobs(PromoteDuringFetch ? EPriority::Fast : EPriority::Bkgr);
        const auto fetchActor =
            takeFetchActor(PromoteDuringFetch ? NO_QUEUE_COOKIE : ASYNC_QUEUE_COOKIE);
        if (PromoteDuringFetch) {
            attachMetadata(std::move(raw), false);
            UNIT_ASSERT(receiveGlobs().data() == bufferAddress);
        } else {
            // A foreground request sends a second fetch for the in-flight async page
            requestGlobs();
            const auto duplicateFetchActor = takeFetchActor(NO_QUEUE_COOKIE);
            auto result = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::OK, source, bodyBytes));
            result->Pages.emplace_back(location.Offset, TSharedData::Copy(raw.data(), raw.size()));
            sharedCache.Send(fetchActor, result.Release(), ASYNC_QUEUE_COOKIE);
            const auto body = receiveGlobs();
            UNIT_ASSERT(body.data() != bufferAddress);
            UNIT_ASSERT(receiveGlobs().data() == body.data());
            UNIT_ASSERT(body.IsShared());
            const auto evictedPages = counters.EvictedPages->Val();
            attachMetadata(std::move(raw), true);
            UNIT_ASSERT(body.IsPrivate());
            failGlobs(duplicateFetchActor);

            detach(metadataOwner, pseudoLabel);
            checkRegularPage();
            UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), evictedPages);
            requestGlobs();
            auto cachedBody = receiveGlobs();
            UNIT_ASSERT(cachedBody.data() == bufferAddress);
            sharedCache.CheckFetches({});
            attachMetadata(std::move(cachedBody), true);
        }

        requestGlobs();
        UNIT_ASSERT(receiveGlobs().data() == bufferAddress);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), PromoteDuringFetch ? 0 : 1);

        const ui64 metadataBytes = counters.MetadataBytes->Val() - sourceBytes;
        detach(reader, source->Label());
        if (PromoteDuringFetch) {
            UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 2);
            // The superseded fetch pins the source descriptor until its reply arrives
            failGlobs(fetchActor);
        } else {
            // Evict the retained page while its body is still charged to metadata
            UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 2);
            sharedCache.SetLimit(bodyBytes / 2).Wakeup();
            sharedCache.SetLimit(config.GetMemoryLimit());
        }
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), metadataBytes);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), metadataBytes);

        // A fresh source entry finds the live metadata without issuing another read
        requestGlobs();
        const auto cachedBody = receiveGlobs();
        UNIT_ASSERT(cachedBody.data() == bufferAddress);
        sharedCache.CheckFetches({});
        detach(metadataOwner, pseudoLabel);
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), sourceBytes);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), sourceBytes);
        UNIT_ASSERT_VALUES_EQUAL(cachedBody.size(), bodyBytes);
        UNIT_ASSERT(cachedBody.IsPrivate());

        detach(reader, source->Label());
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 0);
        requestGlobs();
        sharedCache.CheckFetches({ TFetch{ bodyBytes, source, { location } } });
    }

    Y_UNIT_TEST(Metadata_GlobsHitSharesBodyAfterUnpin) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 100, 1), 1));
        auto raw = writer.Make();
        const char* const canonicalAddress = raw.data();
        const ui64 bodyBytes = raw.size();
        const ui64 pageBytes = sizeof(TPage) + bodyBytes;

        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, bodyBytes, 0));
        record.Push(ui32(EPage::Globs), raw.Slice());
        auto rawSource = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, rawSource.size(), 0), rawSource.size());
        const auto source =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(rawSource));
        const auto location = source->GetLocation(0);
        const auto pseudoLabel = TExtBlobs::CollectionLabel(source->Label());
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        TSharedPageCacheMock sharedCache(config);
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        const auto metadataOwner = sharedCache.Runtime.AllocateEdgeActor();
        const auto& counters = *sharedCache.Counters;
        const auto requestGlobs = [&] {
            sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, source, TVector<TPageLocation>{ location }));
        };

        requestGlobs();
        sharedCache.CheckFetches({ TFetch{ bodyBytes, source, { location } } });
        const auto fetchActors = sharedCache.TakeFetchActors(source, { location });
        UNIT_ASSERT_VALUES_EQUAL(fetchActors.size(), 1);
        auto fetched = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::OK, source, bodyBytes));
        fetched->Pages.emplace_back(location.Offset, TSharedData::Copy(raw.data(), raw.size()));
        sharedCache.Send(fetchActors.begin()->first, fetched.Release(), NO_QUEUE_COOKIE);

        {
            const auto first = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
            UNIT_ASSERT_VALUES_EQUAL(first->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(first->Get()->Pages.size(), 1);
            const auto& page = first->Get()->Pages.front().Page;
            TPinnedPageRef pinned(page);
            const char* const fetchedAddress = pinned.GetData().data();
            UNIT_ASSERT(fetchedAddress != canonicalAddress);
            UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 1);

            {
                auto descriptor = MakeIntrusiveConst<TExtBlobs>(
                    std::move(raw), pseudoLabel, TExtBlobs::TOrigin{ source->Label(), location });
                sharedCache.Send(metadataOwner, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ descriptor }));
                const auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(metadataOwner);
                UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            }
            UNIT_ASSERT(TPinnedPageRef(page).GetData().data() == fetchedAddress);
            UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), pageBytes);
            UNIT_ASSERT_VALUES_EQUAL(
                counters.UsedBytes->Val(), counters.MetadataBytes->Val() + pageBytes);

            pinned.Drop();
            requestGlobs();
            sharedCache.CheckFetches({});
            const auto hit = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
            UNIT_ASSERT_VALUES_EQUAL(hit->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(hit->Get()->Pages.size(), 1);
            const auto& hitPage = hit->Get()->Pages.front().Page;
            UNIT_ASSERT(hitPage.GetHandle() == page.GetHandle());
            UNIT_ASSERT(TPinnedPageRef(hitPage).GetData().data() == canonicalAddress);
            UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), sizeof(TPage));
            UNIT_ASSERT_VALUES_EQUAL(
                counters.UsedBytes->Val(), counters.MetadataBytes->Val() + sizeof(TPage));

            sharedCache.Send(metadataOwner, NActors::NewEvent<TEvDetach>(pseudoLabel));
            TWaitForFirstEvent<TEvDetach> detached(sharedCache.Runtime);
            detached.Wait();
            UNIT_ASSERT_VALUES_EQUAL(
                counters.MetadataBytes->Val(), source->GetMetadataMemoryUsage());
            UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), pageBytes);
        }
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), source->GetMetadataMemoryUsage());
    }

    Y_UNIT_TEST(Metadata_MixedReadKeepsGlobsAfterMetadataDetach) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        NTable::NPage::TExtBlobsWriter writer;
        for (ui32 i = 0; i < 128; ++i) {
            writer.Put(TGlobId(TLogoBlobID(1, 1, i + 1, 1, 100, 1), 1));
        }
        auto raw = writer.Make();
        const char* const bufferAddress = raw.data();
        const ui64 globsPageBytes = sizeof(TPage) + raw.size();
        UNIT_ASSERT_GT(globsPageBytes, DefaultMemoryLimit);

        const TString dataBody(10, 'x');
        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, raw.size(), 0));
        record.Push(ui32(EPage::Globs), raw.Slice());
        record.Push(TLogoBlobID(1, 1, 2, 1, dataBody.size(), 0));
        record.Push(ui32(EPage::DataPage), dataBody);
        auto rawSource = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, rawSource.size(), 0), rawSource.size());
        const auto source =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(rawSource));
        const auto globs = source->GetLocation(0);
        const auto data = source->GetLocation(1);
        const auto pseudoLabel = TExtBlobs::CollectionLabel(source->Label());

        TSharedPageCacheMock sharedCache;
        const auto metadataOwner = sharedCache.Runtime.AllocateEdgeActor();
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        const auto otherReader = sharedCache.Runtime.AllocateEdgeActor();
        const auto& counters = *sharedCache.Counters;
        {
            auto descriptor = MakeIntrusiveConst<TExtBlobs>(
                std::move(raw), pseudoLabel, TExtBlobs::TOrigin{ source->Label(), globs });
            sharedCache.Send(metadataOwner, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ descriptor }));
            const auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(metadataOwner);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
        }

        sharedCache.Send(reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, source, TVector<TPageLocation>{ globs, data }));
        sharedCache.CheckFetches({ TFetch{ data.Size, source, { data } } });
        const auto fetchActors = sharedCache.TakeFetchActors(source, { data });
        UNIT_ASSERT_VALUES_EQUAL(fetchActors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PendingRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), sizeof(TPage));

        sharedCache.Send(metadataOwner, NActors::NewEvent<TEvDetach>(pseudoLabel));
        TWaitForFirstEvent<TEvDetach> detached(sharedCache.Runtime);
        detached.Wait();
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), source->GetMetadataMemoryUsage());
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), globsPageBytes);
        UNIT_ASSERT_VALUES_EQUAL(
            counters.UsedBytes->Val(),
            source->GetMetadataMemoryUsage() + globsPageBytes + PAGE_TOTAL_SIZE);

        sharedCache.Send(otherReader, NActors::NewEvent<TEvRequest>(EPriority::Fast, source, TVector<TPageLocation>{ globs }));
        sharedCache.CheckFetches({});
        {
            const auto otherReply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(otherReader);
            UNIT_ASSERT_VALUES_EQUAL(otherReply->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(otherReply->Get()->Pages.size(), 1);
            UNIT_ASSERT(
                TPinnedPageRef(otherReply->Get()->Pages.front().Page).GetData().data()
                == bufferAddress);

            auto result = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::OK, source, data.Size));
            result->Pages.emplace_back(
                data.Offset, TSharedData::Copy(dataBody.data(), dataBody.size()));
            sharedCache.Send(fetchActors.begin()->first, result.Release(), NO_QUEUE_COOKIE);
            const auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Pages.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Pages.front().Offset, globs.Offset);
            UNIT_ASSERT(
                TPinnedPageRef(reply->Get()->Pages.front().Page).GetData().data() == bufferAddress);
        }
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(counters.PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassiveBytes->Val(), 0);
    }

    Y_UNIT_TEST(Metadata_MixedFetchFailsAfterGlobsPromotion) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        NTable::NPage::TExtBlobsWriter writer;
        writer.Put(TGlobId(TLogoBlobID(1, 1, 1, 1, 10, 1), 1));
        auto raw = writer.Make();
        const TString dataBody(10, 'x');

        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, raw.size(), 0));
        record.Push(ui32(EPage::Globs), raw.Slice());
        record.Push(TLogoBlobID(1, 1, 2, 1, dataBody.size(), 0));
        record.Push(ui32(EPage::DataPage), dataBody);
        auto rawSource = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, rawSource.size(), 0), rawSource.size());
        const auto source =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(rawSource));
        const auto globsLocation = source->GetLocation(0);
        const auto dataLocation = source->GetLocation(1);
        const TVector<TPageLocation> locations{ globsLocation, dataLocation };
        const ui64 totalBytes = globsLocation.Size + dataLocation.Size;

        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        TSharedPageCacheMock sharedCache(config);
        const auto reader = sharedCache.Runtime.AllocateEdgeActor();
        const auto metadataOwner = sharedCache.Runtime.AllocateEdgeActor();
        const ui64 requestCookie = 42;
        const ui64 envelopeCookie = 99;
        sharedCache.Send(
            reader, NActors::NewEvent<TEvRequest>(EPriority::Fast, source, locations, requestCookie),
            envelopeCookie);
        sharedCache.CheckFetches({ TFetch{ totalBytes, source, locations } });
        const auto fetchActors = sharedCache.TakeFetchActors(source, locations);
        UNIT_ASSERT_VALUES_EQUAL(fetchActors.size(), 1);

        auto descriptor = MakeIntrusiveConst<TExtBlobs>(
            std::move(raw), TExtBlobs::CollectionLabel(source->Label()),
            TExtBlobs::TOrigin{ source->Label(), globsLocation });
        sharedCache.Send(metadataOwner, NActors::NewEvent<TEvRequest>(EPriority::Fast, TMetadataCollections{ descriptor }, 0));
        auto promoted = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(metadataOwner);
        UNIT_ASSERT_VALUES_EQUAL(promoted->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(promoted->Get()->SharedCollections.at(0).Get() == descriptor.Get());
        const auto& counters = *sharedCache.Counters;
        UNIT_ASSERT_VALUES_EQUAL(counters.PendingRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.SucceedRequests->Val(), 0);

        auto failed = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::ERROR, source, totalBytes));
        failed->Pages.emplace_back(globsLocation.Offset, TSharedData{});
        failed->Pages.emplace_back(dataLocation.Offset, TSharedData{});
        sharedCache.Send(fetchActors.begin()->first, failed.Release(), NO_QUEUE_COOKIE);
        auto reply = sharedCache.Runtime.GrabEdgeEvent<TEvResult>(reader);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::ERROR);
        UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Cookie, requestCookie);
        UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, envelopeCookie);
        UNIT_ASSERT(reply->Get()->Pages.empty());
        UNIT_ASSERT_VALUES_EQUAL(counters.PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), 0);
    }

    Y_UNIT_TEST(Metadata_EvictsDetachedGlobsWithCachedExternalValue) {
        using TExtBlobs = NTable::NPage::TExtBlobs;
        NTable::NPage::TExtBlobsWriter writer;
        for (ui32 i = 0; i < 128; ++i) {
            writer.Put(TGlobId(TLogoBlobID(1, 1, i + 1, 1, 10, 1), 1));
        }
        auto raw = writer.Make();

        TRecord record(0);
        record.Push(TLogoBlobID(1, 1, 1, 1, raw.size(), 0));
        record.Push(ui32(EPage::Globs), raw.Slice());
        auto rawSource = record.Finish();
        const TLargeGlobId id(0, TLogoBlobID(1, 1, 10, 1, rawSource.size(), 0), rawSource.size());
        const auto source =
            MakeIntrusiveConst<NPageCollection::TPageCollection>(id, std::move(rawSource));
        const auto pseudoLabel = TExtBlobs::CollectionLabel(source->Label());
        auto pseudo = MakeIntrusiveConst<TExtBlobs>(
            raw, pseudoLabel, TExtBlobs::TOrigin{ source->Label(), source->GetLocation(0) });
        const ui64 sourceBytes = source->GetMetadataMemoryUsage();
        const ui64 pseudoBytes = pseudo->GetMetadataMemoryUsage();
        const ui64 limitBytes = raw.size() / 2;
        UNIT_ASSERT_GT(limitBytes / 2, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_GT(pseudoBytes, limitBytes);

        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(sourceBytes + pseudoBytes + 4 * PAGE_TOTAL_SIZE);
        config.SetActivePagesReservationPercent(50);
        TSharedPageCacheMock sharedCache(config);
        const auto attach = [&](const TActorId& owner,
                                TIntrusiveConstPtr<IPageCollection> descriptor)
        {
            sharedCache.Send(owner, NActors::NewEvent<TEvAttach>(std::move(descriptor), ECacheMode::Regular));
            TWaitForFirstEvent<TEvAttach> waiter(sharedCache.Runtime);
            waiter.Wait();
        };
        const auto detach = [&](const TActorId& owner, const TLogoBlobID& label) {
            sharedCache.Send(owner, NActors::NewEvent<TEvDetach>(label));
            TWaitForFirstEvent<TEvDetach> waiter(sharedCache.Runtime);
            waiter.Wait();
        };
        attach(sharedCache.Sender1, source);
        attach(sharedCache.Sender2, pseudo);

        const auto location = pseudo->GetLocation(0);
        sharedCache.Send(
            sharedCache.Sender2, NActors::NewEvent<TEvRequest>(EPriority::Fast, pseudo, TVector<TPageLocation>{ location }, 1));
        sharedCache.CheckFetches({ TFetch{ 10, pseudo, { location } } });
        const auto fetchActors = sharedCache.TakeFetchActors(pseudo, { location });
        UNIT_ASSERT_VALUES_EQUAL(fetchActors.size(), 1);
        auto data = THolder<NBlockIO::TEvData>(NActors::NewEvent<NBlockIO::TEvData>(NKikimrProto::OK, pseudo, location.Size));
        data->Pages.emplace_back(location.Offset, TSharedData::Copy("0123456789", 10));
        sharedCache.Send(fetchActors.begin()->first, data.Release(), NO_QUEUE_COOKIE);
        auto pages = sharedCache.CheckResults({ TFetch{ 1, pseudo, { location } } });
        TPinnedPageRef pinned(pages.at(0));
        detach(sharedCache.Sender1, source->Label());
        detach(sharedCache.Sender2, pseudoLabel);
        pseudo.Reset();

        const auto& counters = *sharedCache.Counters;
        sharedCache.SetLimit(limitBytes).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), pseudoBytes);

        pinned.Drop();
        pages.clear();
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 0);
        UNIT_ASSERT(raw.IsPrivate());
    }

    Y_UNIT_TEST(Metadata_ExpiryUpdatesConsumption) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetActivePagesReservationPercent(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, 300);
        sharedCache.Collection2 = new TPageCollectionMock(2, 100, 200);
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(1) } } });
        sharedCache.Provide(sharedCache.Collection1, { _P(1) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(1) } } });
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->DetachedPageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CollectionMetadataBytes->Val(), 200);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, 200 + PAGE_TOTAL_SIZE);
        sharedCache.Provide(sharedCache.Collection2, { _P(1) });
        sharedCache.CheckResults({ TFetch{ 2, sharedCache.Collection2, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, 200 + PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(Metadata_ExpiryPreservesOtherCollections) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetActivePagesReservationPercent(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, 200);
        sharedCache.Collection2 = new TPageCollectionMock(2, 0, 200);
        TIntrusiveConstPtr<TPageCollectionMock> other = new TPageCollectionMock(3, 100, 50);
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(1) } } });
        sharedCache.Provide(sharedCache.Collection1, { _P(1) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(1) } } });
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.Request(sharedCache.Sender1, other, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, other, { _P(1) } } });
        sharedCache.Provide(other, { _P(1) });
        sharedCache.CheckResults({ TFetch{ 2, other, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, 250 + 2 * PAGE_TOTAL_SIZE);
        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection2, ECacheMode::TryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->DetachedPageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, 250 + PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(Metadata_RespectsExistingPageReservation) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetActivePagesReservationPercent(100);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, 100);
        sharedCache.Collection2 = new TPageCollectionMock(2, 100, 80);
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(1), _P(2) });
        sharedCache.CheckFetches({ TFetch{ 20, sharedCache.Collection1, { _P(1), _P(2) } } });
        sharedCache.Provide(sharedCache.Collection1, { _P(1), _P(2) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(1), _P(2) } } });
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, 180 + 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
    }

    Y_UNIT_TEST(Metadata_AttachedFootprintCountsTowardPageReservation) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(8 * PAGE_TOTAL_SIZE);
        config.SetActivePagesReservationPercent(50);
        TSharedPageCacheMock sharedCache(config);
        const ui64 metadataBytes = 3 * PAGE_TOTAL_SIZE;
        sharedCache.Collection1 = new TPageCollectionMock(1, 2, metadataBytes);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(0), _P(1) });
        sharedCache.CheckFetches({ TFetch{ 20, sharedCache.Collection1, { _P(0), _P(1) } } });
        sharedCache.Provide(sharedCache.Collection1, { _P(0), _P(1) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(0), _P(1) } } });
        const auto& counters = *sharedCache.Counters;
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 2);

        sharedCache.SetLimit(4 * PAGE_TOTAL_SIZE).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollectionOwners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), metadataBytes);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActiveBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 4 * PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST_TWIN(Metadata_ReclaimsDetachedFootprintBelowPageReservation, PinPage) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        config.SetActivePagesReservationPercent(50);
        TSharedPageCacheMock sharedCache(config);
        const ui64 metadataBytes = DefaultMemoryLimit + 100;
        sharedCache.Collection2 = new TPageCollectionMock(2, 1, metadataBytes);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { _P(0) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(0) } } });
        sharedCache.Provide(sharedCache.Collection1, { _P(0) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(0) } } });

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { _P(0) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });
        sharedCache.Provide(sharedCache.Collection2, { _P(0) });
        auto pages = sharedCache.CheckResults({ TFetch{ 2, sharedCache.Collection2, { _P(0) } } });
        TPinnedPageRef pinned;
        if (PinPage) {
            pinned = TPinnedPageRef(pages.at(0));
        } else {
            pages.clear();
        }
        sharedCache.Detach(sharedCache.Sender2, sharedCache.Collection2);

        auto& counters = *sharedCache.Counters;
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), metadataBytes);
        sharedCache.SetLimit(DefaultMemoryLimit).Wakeup();
        if (PinPage) {
            UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(
                counters.DetachedCollectionMetadataBytes->Val(), metadataBytes);
            pinned.Drop();
            pages.clear();
            sharedCache.Wakeup();
        }
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);

        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(Metadata_PinnedExcessTerminatesGC) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, DefaultMemoryLimit + 100);
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, DefaultMemoryLimit + 100);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, DefaultMemoryLimit + 100);
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
    }

    Y_UNIT_TEST(Metadata_SaveBeforeAttach) {
        TSharedPageCacheMock sharedCache;
        const i64 usage = 104;
        sharedCache.Collection1 = new TPageCollectionMock(1, 100, usage);
        const auto& counters = *sharedCache.Counters;
        sharedCache.Send(sharedCache.Sender1, NActors::NewEvent<TEvSaveCompactedPages>(sharedCache.Collection1));
        {
            TWaitForFirstEvent<TEvSaveCompactedPages> waiter(sharedCache.Runtime);
            waiter.Wait();
        }
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);

        auto saved = THolder<TEvSaveCompactedPages>(NActors::NewEvent<TEvSaveCompactedPages>(sharedCache.Collection1));
        auto page = MakeIntrusive<TPage>(_P(1).Offset, size_t{ 10 }, EPage::Undef, ui32{ 2 }, nullptr);
        page->ProvideBody(TSharedData::Copy("0123456789", 10));
        saved->Pages.push_back(std::move(page));
        sharedCache.Send(sharedCache.Sender1, saved.Release());
        TWaitForFirstEvent<TEvSaveCompactedPages> waiter(sharedCache.Runtime);
        waiter.Wait();
        UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.CollectionMetadataBytes->Val(), usage);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), usage);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.CollectionMetadataBytes->Val(), usage);
    }

    Y_UNIT_TEST(Detach_Cached) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);
    }

    Y_UNIT_TEST(Detach_Expired) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(1)});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {_P(1)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)});
        sharedCache.CheckFetches({
            TFetch{50, sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(Detach_InFly) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1)});
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(2)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(3)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(1)}},
            TFetch{10, sharedCache.Collection2, {_P(2)}},
            TFetch{10, sharedCache.Collection1, {_P(3)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}}
        }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1)});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection1, {_P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(3)});
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {_P(1), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(2)});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {_P(2)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
    }

    Y_UNIT_TEST(Detach_Queued) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(6), _P(7)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(10), _P(11), _P(12)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(5), _P(9), _P(10)}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(1), _P(2)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}},
            TFetch{2, sharedCache.Collection1, {}}
        }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(5), _P(9)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(5), _P(9)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(10)}},
            TFetch{10, sharedCache.Collection2, {_P(10)}},
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(10)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {_P(1), _P(5), _P(9), _P(10)}}
        });
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(11)}}
        });

        sharedCache.Provide(sharedCache.Collection2, {_P(10)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(12)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(11)}, ASYNC_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection2, {_P(12)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection2, {_P(10), _P(11), _P(12)}},
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);
    }

    Y_UNIT_TEST(Unregister_Basics) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection2);
        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Unregister(sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        // call again
        sharedCache.Unregister(sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Unregister(sharedCache.Sender2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);
    }

    Y_UNIT_TEST(Unregister_Cached) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Unregister(sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);
    }

    Y_UNIT_TEST(Unregister_Expired) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Unregister(sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(1)});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {_P(1)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)});
        sharedCache.CheckFetches({
            TFetch{50, sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection2, {_P(2), _P(3), _P(4), _P(5), _P(6)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(Unregister_InFly) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1)});
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(2)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1)});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(3)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(1)}},
            TFetch{10, sharedCache.Collection2, {_P(2)}},
            TFetch{10, sharedCache.Collection1, {_P(3)}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Unregister(sharedCache.Sender1);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}},
            TFetch{2, sharedCache.Collection2, {}}
        }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {_P(1)});
        sharedCache.Provide(sharedCache.Collection2, {_P(2)});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection1, {_P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(3)});
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {_P(1), _P(3)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(Unregister_Queued) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4), _P(5)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(6), _P(7)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(10), _P(11), _P(12)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {_P(1), _P(5), _P(9), _P(10)}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(1), _P(2)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 3);

        sharedCache.Unregister(sharedCache.Sender1);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}},
            TFetch{2, sharedCache.Collection1, {}},
            TFetch{3, sharedCache.Collection2, {}}
        }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(5), _P(9)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(5), _P(9)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(10)}},
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(10)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {_P(1), _P(5), _P(9), _P(10)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(Unregister_Queued_Pending) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection2 = new TPageCollectionMock(2, 100, 104);
        const ui64 metadataBytes = sharedCache.Collection2->GetMetadataMemoryUsage();

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(10), _P(11)}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(12)}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(1)}},
            TFetch{10, sharedCache.Collection2, {_P(10)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 2);

        sharedCache.Unregister(sharedCache.Sender2);
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {}},
            TFetch{3, sharedCache.Collection2, {}}
        }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {_P(1)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1)}},
        });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Provide(sharedCache.Collection2, {_P(10)}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({});
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), metadataBytes);
        sharedCache.Collection2.Reset();
        sharedCache.SetLimit(0).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->MetadataBytes->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_ReportsPreloadAndActiveBytes) {
        struct TRecordingMemoryConsumer : public NMemory::IMemoryConsumer {
            void SetReport(NMemory::TConsumerReport report) override {
                Report = report;
            }

            NMemory::TConsumerReport Report;
        };

        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        config.SetActivePagesReservationPercent(50);
        TSharedPageCacheMock sharedCache(config);
        const auto collection = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);
        auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.Send(sharedCache.Sender1, NActors::NewEvent<NMemory::TEvConsumerRegistered>(consumer));
        TWaitForFirstEvent<NMemory::TEvConsumerRegistered> registered(sharedCache.Runtime);
        registered.Wait();

        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, 0);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.ActivePagesReservationPercent, 50u);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.LimitCap, config.GetMemoryLimit());

        sharedCache.CheckFetches({ TFetch{ 10, collection, { _P(0) } } });
        sharedCache.Provide(collection, { _P(0) }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, collection, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(InMemory_Basics) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_Preemption) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 onePageSize = sizeof(TPage) + 10;
        ui64 collection1TotalSize = 4 * onePageSize;

        // request not in-memory page
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(1)}},
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(1)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection2, {_P(1)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        // load in-memory collection
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
        
        // not in-memory page should be loaded again
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(1)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {_P(1)}},
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(1)});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {_P(1)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        // in-fly pages can preempt in-memory pages
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize - onePageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_NotEnoughMemory) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);
        ui64 collection1TotalSize = 6 * PAGE_TOTAL_SIZE;
        ui64 collection1FitInMemory = 4 * PAGE_TOTAL_SIZE;

        // only 4 pages should be in memory cache
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1FitInMemory);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3), _P(4), _P(5)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 2);
    }

    Y_UNIT_TEST(InMemory_PreloadMakesRoomForMetadataOverhead) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4 * PAGE_TOTAL_SIZE);
        config.SetActivePagesReservationPercent(50);
        config.SetTryKeepInMemoryMaxRatio(0.5);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);
        sharedCache.Collection2 = MakeIntrusiveConst<TPageCollectionMock>(2ul, 3u, ui64{ 1 });
        const TVector<TPageLocation> regularPages{ _P(0), _P(1), _P(2) };
        const auto& counters = *sharedCache.Counters;

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, regularPages);
        sharedCache.CheckFetches({ TFetch{ 30, sharedCache.Collection2, regularPages } });
        sharedCache.Provide(sharedCache.Collection2, regularPages);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, regularPages } });
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 3 * PAGE_TOTAL_SIZE + 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);

        sharedCache.Attach(
            sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 1);
        sharedCache.Provide(sharedCache.Collection1, { _P(0) }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, sharedCache.Collection1, { _P(0) } } });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(counters.ActiveInMemoryBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 3 * PAGE_TOTAL_SIZE + 1);
    }

    Y_UNIT_TEST_TWIN(InMemory_PreloadGCRespectsReservation, ReservationBlocksPreload) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4 * PAGE_TOTAL_SIZE);
        config.SetActivePagesReservationPercent(ReservationBlocksPreload ? 75 : 50);
        config.SetTryKeepInMemoryMaxRatio(0.5);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TLargePageCollectionMock>();
        const ui64 metadataBytes =
            ReservationBlocksPreload ? 2 * PAGE_TOTAL_SIZE : 5 * PAGE_TOTAL_SIZE / 2;
        TVector<TPageLocation> regularPages{ _P(0) };
        if (ReservationBlocksPreload) {
            regularPages.push_back(_P(1));
        }
        sharedCache.Collection2 = MakeIntrusiveConst<TPageCollectionMock>(
            2ul, static_cast<ui32>(regularPages.size()), metadataBytes);
        const auto& counters = *sharedCache.Counters;

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, regularPages);
        sharedCache.CheckFetches(
            { TFetch{ 10 * regularPages.size(), sharedCache.Collection2, regularPages } });
        sharedCache.Provide(sharedCache.Collection2, regularPages);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, regularPages } });
        const auto initialUsage = metadataBytes + PAGE_TOTAL_SIZE * regularPages.size();
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), initialUsage);

        sharedCache.Attach(
            sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), initialUsage);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);

        if (!ReservationBlocksPreload) {
            sharedCache.Detach(sharedCache.Sender2, sharedCache.Collection2);
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), initialUsage);
            UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);

            sharedCache.SetLimit(0).Wakeup();
            UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
            sharedCache.SetLimit(4 * PAGE_TOTAL_SIZE);
            const auto location = sharedCache.Collection1->GetLocation(0);
            sharedCache.CheckFetches(
                { TFetch{ location.Size, sharedCache.Collection1, { location } } });
            UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(counters.PageCollections->Val(), 1);
            UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        }
    }

    Y_UNIT_TEST(InMemory_PreloadWaitsForDetachedFetchToReleaseMetadata) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4 * PAGE_TOTAL_SIZE);
        config.SetActivePagesReservationPercent(25);
        config.SetTryKeepInMemoryMaxRatio(0.5);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TLargePageCollectionMock>();
        const auto detachedCollection =
            MakeIntrusiveConst<TPageCollectionMock>(3ul, 1u, 2 * PAGE_TOTAL_SIZE);
        const auto page = _P(0);
        const auto& counters = *sharedCache.Counters;

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { page });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { page } } });
        sharedCache.Provide(sharedCache.Collection2, { page });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { page } } });

        sharedCache.Request(sharedCache.Sender2, detachedCollection, { page });
        sharedCache.CheckFetches({ TFetch{ 10, detachedCollection, { page } } });
        sharedCache.Detach(sharedCache.Sender2, detachedCollection);
        sharedCache.CheckResults({ TFetch{ 2, detachedCollection, {} } }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(
            counters.DetachedCollectionMetadataBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), PAGE_TOTAL_SIZE);

        sharedCache.Attach(
            sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 4 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);

        sharedCache.Fail(detachedCollection, { page });
        const auto preload = sharedCache.Collection1->GetLocation(0);
        sharedCache.CheckFetches({ TFetch{ preload.Size, sharedCache.Collection1, { preload } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_MaxRatioPreservesRegularCapacity) {
        for (ui32 collectionPages : {1u, 4u}) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetTryKeepInMemoryMaxRatio(0.5);
            TSharedPageCacheMock sharedCache(config);
            sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, collectionPages);

            const ui32 inMemoryPages = Min(collectionPages, 2u);
            TVector<TPageLocation> inMemoryLocations;
            TVector<TPageLocation> regularLocations;
            for (ui32 i : xrange(inMemoryPages)) {
                inMemoryLocations.push_back(_P(i));
            }
            for (ui32 i : xrange(4 - inMemoryPages)) {
                regularLocations.push_back(_P(i));
            }

            sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, regularLocations);
            sharedCache.CheckFetches({TFetch{10 * regularLocations.size(), sharedCache.Collection2, regularLocations}});
            sharedCache.Provide(sharedCache.Collection2, regularLocations);
            sharedCache.CheckResults({TFetch{1, sharedCache.Collection2, regularLocations}});

            sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
            sharedCache.CheckFetches({TFetch{10 * inMemoryLocations.size(), sharedCache.Collection1, inMemoryLocations}});
            sharedCache.Provide(sharedCache.Collection1, inMemoryLocations, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, inMemoryLocations}});
            sharedCache.CheckFetches({});

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), inMemoryPages * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collectionPages * PAGE_TOTAL_SIZE);

            // Unused in-memory capacity stays available to regular pages, and a full in-memory
            // tier does not displace the regular pages that fit in the remaining capacity.
            sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, regularLocations);
            sharedCache.CheckFetches({});
            sharedCache.CheckResults({TFetch{2, sharedCache.Collection2, regularLocations}});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), regularLocations.size());
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), regularLocations.size());
        }
    }

    Y_UNIT_TEST(InMemory_MaxRatioBoundaries) {
        struct TCase {
            ui64 MemoryLimit;
            double Ratio;
            ui32 PreloadedPages;
        };
        for (const auto& test : {
                TCase{4 * PAGE_TOTAL_SIZE, 0.0, 0},
                TCase{2 * PAGE_TOTAL_SIZE - 1, 0.5, 0},
                TCase{2 * PAGE_TOTAL_SIZE, 0.5, 1},
                TCase{4 * PAGE_TOTAL_SIZE, 0.875, 3}}) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetMemoryLimit(test.MemoryLimit);
            config.SetTryKeepInMemoryMaxRatio(test.Ratio);
            TSharedPageCacheMock sharedCache(config);
            sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);

            sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
            TVector<TPageLocation> locations;
            for (ui32 i : xrange(test.PreloadedPages)) {
                locations.push_back(_P(i));
            }
            if (locations) {
                sharedCache.CheckFetches({TFetch{10 * locations.size(), sharedCache.Collection1, locations}});
                sharedCache.Provide(sharedCache.Collection1, locations, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
                sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, locations}});
            }
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), test.PreloadedPages * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);

            if (test.Ratio == 0.0) {
                // Disabling in-memory retention must not prevent demand reads from completing.
                sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(3)});
                sharedCache.CheckFetches({TFetch{10, sharedCache.Collection1, {_P(3)}}});
                sharedCache.Provide(sharedCache.Collection1, {_P(3)});
                sharedCache.CheckResults({TFetch{1, sharedCache.Collection1, {_P(3)}}});
                sharedCache.Wakeup();
                sharedCache.CheckFetches({});
                UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
            }
        }
    }

    Y_UNIT_TEST(InMemory_MaxRatioConfigUpdate) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(8 * PAGE_TOTAL_SIZE);
        config.SetTryKeepInMemoryMaxRatio(0.5);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.25);
        sharedCache.UpdateConfig(appConfig);
        // Total usage is below the unchanged cache limit; tier eviction must still happen.
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 8 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});

        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.75);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(4), _P(5)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(4), _P(5)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(4), _P(5)}}});
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 6 * PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(InMemory_MaxRatioMemoryLimitUpdate) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(8 * PAGE_TOTAL_SIZE);
        config.SetTryKeepInMemoryMaxRatio(0.5);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.SetLimit(4 * PAGE_TOTAL_SIZE);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{20, sharedCache.Collection1, {_P(0), _P(1)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1)}}});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 2 * PAGE_TOTAL_SIZE);

        sharedCache.SetLimit(8 * PAGE_TOTAL_SIZE);
        sharedCache.CheckFetches({TFetch{20, sharedCache.Collection1, {_P(2), _P(3)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(2), _P(3)}}});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 4 * PAGE_TOTAL_SIZE);

        sharedCache.SetLimit(6 * PAGE_TOTAL_SIZE);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 6 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(InMemory_MaxRatioIncludesPendingPreload) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(8 * PAGE_TOTAL_SIZE);
        config.SetTryKeepInMemoryMaxRatio(0.5);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        // There is room in the overall cache, but these four pending pages already fill the tier.
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.25);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});

        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(2), _P(3)}}});
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_MaxRatioInvalidConfigAtStartup) {
        for (double ratio : {-0.1, 1.1, std::numeric_limits<double>::infinity(), std::numeric_limits<double>::quiet_NaN()}) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetTryKeepInMemoryMaxRatio(ratio);
            TSharedPageCacheMock sharedCache(config);
            sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
            sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        }
    }

    Y_UNIT_TEST(InMemory_MaxRatioInvalidConfigUpdate) {
        for (bool bootstrap : {false, true}) {
            TSharedPageCacheMock sharedCache;
            NKikimrConfig::TAppConfig appConfig;
            auto* config = bootstrap
                ? appConfig.MutableBootstrapConfig()->MutableSharedCacheConfig()
                : appConfig.MutableSharedCacheConfig();
            config->SetTryKeepInMemoryMaxRatio(0.5);
            sharedCache.UpdateConfig(appConfig);

            config->SetTryKeepInMemoryMaxRatio(std::numeric_limits<double>::quiet_NaN());
            config->SetMemoryLimit(2 * PAGE_TOTAL_SIZE);
            sharedCache.UpdateConfig(appConfig);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 2 * PAGE_TOTAL_SIZE);

            // The new two-page cache still uses the last valid ratio of 0.5.
            sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
            sharedCache.CheckFetches({TFetch{10, sharedCache.Collection1, {_P(0)}}});
            sharedCache.Provide(sharedCache.Collection1, {_P(0)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0)}}});

            config->ClearTryKeepInMemoryMaxRatio();
            sharedCache.UpdateConfig(appConfig);
            sharedCache.CheckFetches({TFetch{10, sharedCache.Collection1, {_P(1)}}});
            sharedCache.Provide(sharedCache.Collection1, {_P(1)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(1)}}});
        }
    }

    Y_UNIT_TEST(InMemory_StaleBtreeSeed) {
        // A seed that references a collection which is not attached (its part is already gone)
        // must not wedge the walk and must not try to fetch anything.
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 2u);
        auto missing = MakeIntrusiveConst<TPageCollectionMock>(2ul, 2u);

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = missing->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0);
        seed.LevelCount = 1;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, {seed});
        sharedCache.CheckFetches({});

        // The collection itself stays usable.
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(0)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(0)}}
        });
    }

    Y_UNIT_TEST(InMemory_StickyWalksAreOwnerSpecific) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);
        TBlockEvents<TEvStickyCollectionPages> stickyPages(sharedCache.Runtime);

        TEvAttach::TBtreeSeed regularSeed;
        regularSeed.IndexCollectionId = sharedCache.Collection1->Label();
        regularSeed.DataCollectionId = sharedCache.Collection1->Label();
        regularSeed.Root = _P(0, EPage::DataPage);
        regularSeed.LevelCount = 0;
        regularSeed.QueueDataPages = false;

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1, ECacheMode::Regular, { regularSeed });

        auto stickySeed = regularSeed;
        stickySeed.QueueDataPages = true;
        stickySeed.Sticky = true;
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { stickySeed });

        sharedCache.Runtime.WaitFor("sticky pages for their owner", [&] {
            return !stickyPages.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->GetRecipientRewrite(), sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->Get()->Locations, TVector<TPageLocation>{ stickySeed.Root });
        stickyPages.clear();

        // Reattaching the non-sticky owner must not replace the sticky owner's intent.
        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1, ECacheMode::Regular, { regularSeed });
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { stickySeed });
        sharedCache.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(stickyPages.empty());
    }

    Y_UNIT_TEST(StickyWalkReplaysIdenticalSeedsOnReattach) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);
        TBlockEvents<TEvStickyCollectionPages> stickyPages(sharedCache.Runtime);

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0, EPage::DataPage);
        seed.Sticky = true;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { seed });
        sharedCache.Runtime.WaitFor("initial sticky notification", [&] {
            return !stickyPages.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.size(), 1u);

        // Boot can discard this notification before the owner's private cache is recreated.
        stickyPages.clear();
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { seed });
        sharedCache.Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(stickyPages.empty());

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { seed }, true);
        sharedCache.Runtime.WaitFor("replayed sticky notification", [&] {
            return !stickyPages.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->GetRecipientRewrite(), sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->Get()->CollectionId, seed.DataCollectionId);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->Get()->Locations, TVector<TPageLocation>{ seed.Root });
    }

    Y_UNIT_TEST(InMemory_IndexOnlyDropKeepsOtherOwnerWalk) {
        TSharedPageCacheMock sharedCache;
        auto indexCollection = MakeIntrusive<TPageCollectionMock>(1ul, 1u);
        indexCollection->PageTypes = { EPage::Skip };
        sharedCache.Collection1 = indexCollection;
        sharedCache.Collection2 = MakeIntrusiveConst<TPageCollectionMock>(2ul, 2u);
        TBlockEvents<TEvStickyCollectionPages> stickyPages(sharedCache.Runtime);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});

        TEvAttach::TBtreeSeed indexOnlySeed;
        indexOnlySeed.IndexCollectionId = sharedCache.Collection1->Label();
        indexOnlySeed.DataCollectionId = sharedCache.Collection2->Label();
        indexOnlySeed.Root = _P(0, EPage::DataPage);
        indexOnlySeed.LevelCount = 0;
        indexOnlySeed.QueueDataPages = false;
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection2, ECacheMode::Regular, { indexOnlySeed });

        auto stickySeed = indexOnlySeed;
        stickySeed.Root = _P(1, EPage::DataPage);
        stickySeed.QueueDataPages = true;
        stickySeed.Sticky = true;
        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection2, ECacheMode::Regular, { stickySeed });
        sharedCache.Runtime.WaitFor("first sticky walk", [&] {
            return !stickyPages.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->GetRecipientRewrite(), sharedCache.Sender2);
        stickyPages.clear();

        // The main collection leaving the in-memory tier invalidates the mixed run. The following
        // authoritative group attach withdraws Sender1's obsolete index-only seed and must re-arm
        // Sender2's still-valid sticky walk.
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection2, ECacheMode::Regular);
        sharedCache.Runtime.WaitFor("re-armed sticky walk", [&] {
            return !stickyPages.empty();
        });
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->GetRecipientRewrite(), sharedCache.Sender2);
        UNIT_ASSERT_VALUES_EQUAL(stickyPages.front()->Get()->Locations, TVector<TPageLocation>{ stickySeed.Root });
    }

    Y_UNIT_TEST(InMemory_ChangedWalkDrainsParallelFetches) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);

        auto makeSeed = [&](ui32 root) {
            TEvAttach::TBtreeSeed seed;
            seed.IndexCollectionId = sharedCache.Collection1->Label();
            seed.DataCollectionId = sharedCache.Collection1->Label();
            seed.Root = _P(root, EPage::BTreeIndexV2);
            seed.LevelCount = 1;
            seed.QueueDataPages = false;
            return seed;
        };

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular,
            { makeSeed(0), makeSeed(1), makeSeed(2), makeSeed(3), makeSeed(4) });
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { _P(0, EPage::BTreeIndexV2) } },
            TFetch{ 10, sharedCache.Collection1, { _P(1, EPage::BTreeIndexV2) } },
        });

        // Root 2 is also needed by a queued reader; root 4 belongs only to the cancelled walk.
        sharedCache.Request(
            sharedCache.Sender2, sharedCache.Collection1, { _P(2, EPage::BTreeIndexV2) }, EPriority::Bkgr);
        sharedCache.CheckFetches({});

        // A direct reader takes ownership of Pending root 3 immediately and bypasses the async limit.
        sharedCache.Request(
            sharedCache.Sender2, sharedCache.Collection1, { _P(3, EPage::BTreeIndexV2) }, EPriority::Fast);
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { _P(3, EPage::BTreeIndexV2) } },
        });

        // The replacement is held until both physical fetches of the cancelled generation drain.
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { makeSeed(5) });
        sharedCache.CheckFetches({});

        sharedCache.Provide(sharedCache.Collection1, { _P(3, EPage::BTreeIndexV2) }, NO_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{ 2, sharedCache.Collection1, { _P(3) } },
        });

        sharedCache.Provide(sharedCache.Collection1, { _P(0, EPage::BTreeIndexV2) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { _P(2, EPage::BTreeIndexV2) } },
        });

        sharedCache.Provide(sharedCache.Collection1, { _P(2, EPage::BTreeIndexV2) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{ 1, sharedCache.Collection1, { _P(2) } },
        });
        sharedCache.CheckFetches({});

        sharedCache.Provide(sharedCache.Collection1, { _P(1, EPage::BTreeIndexV2) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { _P(5, EPage::BTreeIndexV2) } },
        });
    }

    Y_UNIT_TEST(InMemory_CancelledWalkDropsUnsentPages) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetAsyncQueueInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);

        // Occupy the async queue, so the walk below cannot submit its root.
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { _P(0) }, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection2, { _P(0) } },
        });

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0, EPage::BTreeIndexV2);
        seed.LevelCount = 1;
        seed.QueueDataPages = false;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { seed });
        sharedCache.CheckFetches({});

        // Withdrawing the walk must erase its unsent bodyless page, so the final detach can expire
        // the collection even while the unrelated fetch remains in flight.
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, {});
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_WalkResumesAfterQueuedIndexReadIsCancelled) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetAsyncQueueInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);

        sharedCache.Request(
            sharedCache.Sender2, sharedCache.Collection2, { _P(0) }, EPriority::Bkgr);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection2->Label();
        seed.Root = _P(0, EPage::BTreeIndexV2);
        seed.LevelCount = 1;
        seed.QueueDataPages = false;
        sharedCache.Request(
            sharedCache.Sender1, sharedCache.Collection1, { seed.Root }, EPriority::Bkgr);
        sharedCache.Attach(
            sharedCache.Sender2, sharedCache.Collection2, ECacheMode::Regular, { seed });
        sharedCache.CheckFetches({});

        sharedCache.Unregister(sharedCache.Sender1);
        sharedCache.CheckResults({ TFetch{ 2, sharedCache.Collection1, {} } }, NKikimrProto::RACE);
        sharedCache.Provide(sharedCache.Collection2, { _P(0) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { _P(0) } } });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { seed.Root } } });
        sharedCache.Provide(sharedCache.Collection1, { seed.Root }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({});
    }

    Y_UNIT_TEST_TWIN(Metadata_QueuedWalkCompletedByFastRequest, KeepAttached) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetAsyncQueueInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = new TPageCollectionMock(1, 1, 104);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { _P(0) }, EPriority::Bkgr);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });
        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0, EPage::BTreeIndexV2);
        seed.LevelCount = 1;
        seed.QueueDataPages = false;
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, { seed });
        sharedCache.CheckFetches({});
        // Complete the walk through a foreground fetch while its own request is still queued
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { seed.Root });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { seed.Root } } });
        sharedCache.Provide(sharedCache.Collection1, { seed.Root });
        sharedCache.CheckResults({ TFetch{ 2, sharedCache.Collection1, { _P(0) } } });
        if (!KeepAttached) {
            sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        }
        sharedCache.SetLimit(PAGE_TOTAL_SIZE).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->PageCollections->Val(), KeepAttached ? 2 : 1);
        UNIT_ASSERT_VALUES_EQUAL(
            sharedCache.Counters->CollectionMetadataBytes->Val(), KeepAttached ? 104 : 0);
        if (KeepAttached) {
            // Recreate the pending page before the completed walk's queued request is processed
            sharedCache.Request(
                sharedCache.Sender1, sharedCache.Collection1, { seed.Root }, EPriority::Bkgr);
            sharedCache.CheckFetches({});
        }

        sharedCache.Provide(sharedCache.Collection2, { _P(0) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { _P(0) } } });
        if (KeepAttached) {
            sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { seed.Root } } });
            sharedCache.Provide(sharedCache.Collection1, { seed.Root }, ASYNC_QUEUE_COOKIE);
            sharedCache.CheckResults({ TFetch{ 3, sharedCache.Collection1, { _P(0) } } });
        }
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(InMemory_ModeChangeWaitsForOldRegularIndexFetch) {
        TSharedPageCacheMock sharedCache;
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 2u);
        collection->PageTypes = { EPage::Skip, EPage::Skip };
        sharedCache.Collection1 = collection;

        TEvAttach::TBtreeSeed regularSeed;
        regularSeed.IndexCollectionId = collection->Label();
        regularSeed.DataCollectionId = collection->Label();
        regularSeed.Root = _P(0, EPage::BTreeIndexV2);
        regularSeed.LevelCount = 1;
        regularSeed.QueueDataPages = false;
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::Regular, { regularSeed });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { regularSeed.Root } } });

        auto inMemorySeed = regularSeed;
        inMemorySeed.Root = _P(1, EPage::DataPage);
        inMemorySeed.LevelCount = 0;
        inMemorySeed.QueueDataPages = true;
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory, { inMemorySeed });
        sharedCache.CheckFetches({});

        // The old response finishes its cancelled run; only then can the new seed queue its page.
        sharedCache.Provide(collection, { regularSeed.Root }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { inMemorySeed.Root } } });
        sharedCache.Provide(collection, { inMemorySeed.Root }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST_TWIN(InMemory_LastOwnerRemovalCancelsQueuedWalk, SplitCollections) {
        for (bool unregister : { false, true }) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetAsyncQueueInFlyLimit(0);
            TSharedPageCacheMock sharedCache(config);
            sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u, ui64{ 104 });

            // Keep the walk root queued with no fetch in flight for its collection.
            sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { _P(0) }, EPriority::Bkgr);
            sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });

            const auto& dataCollection =
                SplitCollections ? sharedCache.Collection2 : sharedCache.Collection1;
            const auto dataOwner = SplitCollections ? sharedCache.Sender2 : sharedCache.Sender1;
            TEvAttach::TBtreeSeed seed;
            seed.IndexCollectionId = sharedCache.Collection1->Label();
            seed.DataCollectionId = dataCollection->Label();
            seed.Root = _P(0, EPage::BTreeIndexV2);
            seed.LevelCount = 1;
            seed.Sticky = true;
            if (SplitCollections) {
                sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1);
            }
            sharedCache.Attach(dataOwner, dataCollection, ECacheMode::Regular, { seed });
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);

            if (unregister) {
                sharedCache.Unregister(sharedCache.Sender1);
            } else {
                sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
            }
            if (SplitCollections) {
                // The data owner's walk keeps its detached index collection until cancellation
                UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
                sharedCache.Attach(dataOwner, dataCollection, ECacheMode::Regular);
            }
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);

            sharedCache.Provide(sharedCache.Collection2, { _P(0) }, ASYNC_QUEUE_COOKIE);
            sharedCache.CheckFetches({});
        }
    }

    Y_UNIT_TEST(InMemory_IndexWalkWaitsForCacheCapacity) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        TSharedPageCacheMock sharedCache(config);
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 5u);
        collection->PageTypes = { EPage::Undef, EPage::Undef, EPage::Undef, EPage::Undef, EPage::Skip };
        sharedCache.Collection1 = collection;

        // Fill the cache without exposing the V2 index root through metadata preload.
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({ TFetch{ 40, sharedCache.Collection1, { _P(0), _P(1), _P(2), _P(3) } } });
        sharedCache.Provide(collection, { _P(0), _P(1), _P(2), _P(3) }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, sharedCache.Collection1, { _P(0), _P(1), _P(2), _P(3) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveBytes->Val(), DefaultMemoryLimit);

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = collection->Label();
        seed.DataCollectionId = collection->Label();
        seed.Root = _P(4, EPage::BTreeIndexV2);
        seed.LevelCount = 1;
        seed.QueueDataPages = false;
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory, { seed });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 0);

        sharedCache.SetLimit(5 * PAGE_TOTAL_SIZE);
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetMemoryLimit(5 * PAGE_TOTAL_SIZE);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { seed.Root } } });
        sharedCache.Provide(collection, { seed.Root }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, sharedCache.Collection1, { _P(4) } } });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_CancelledPreloadClearsOnModeExit) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE - 1);
        TSharedPageCacheMock sharedCache(config);
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 1u);
        collection->PageTypes = { EPage::Skip };
        sharedCache.Collection1 = collection;

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0, EPage::BTreeIndexV2);
        seed.LevelCount = 1;
        seed.QueueDataPages = false;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory, { seed });
        sharedCache.CheckFetches({});

        // Cancellation leaves the queued root for in-memory preload; leaving the mode clears it.
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory, {});
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, {});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);

        // Keep the collection alive: the loader's missing-collection cleanup cannot hide a stale queue.
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_QueuedDataPagesLoadAfterWalkCompletes) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE - 1);
        TSharedPageCacheMock sharedCache(config);

        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 1u);
        collection->PageTypes = { EPage::Skip };
        sharedCache.Collection1 = collection;

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0, EPage::DataPage);
        seed.LevelCount = 0;
        seed.QueueDataPages = true;

        // The walk finishes traversal, but its data page cannot be submitted under the initial limit.
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory, { seed });
        sharedCache.CheckFetches({});

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { seed.Root } },
        });

        sharedCache.Provide(sharedCache.Collection1, { seed.Root }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(InMemory_FailedBtreeIndexFetch) {
        // The tree page cannot be read, so the walk must give up instead of re-requesting it.
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0);
        seed.LevelCount = 2;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular, {seed});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(0)}}
        });

        sharedCache.Fail(sharedCache.Collection1, { _P(0) }, ASYNC_QUEUE_COOKIE);

        sharedCache.Wakeup();
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(InMemory_FailedPreloadFetch) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(PAGE_TOTAL_SIZE);
        config.SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 1u);
        collection->PageTypes = { EPage::Skip };
        sharedCache.Collection1 = collection;

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = sharedCache.Collection1->Label();
        seed.DataCollectionId = sharedCache.Collection1->Label();
        seed.Root = _P(0, EPage::DataPage);
        seed.LevelCount = 0;
        seed.QueueDataPages = true;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory, { seed });
        sharedCache.CheckFetches({
            TFetch{ 10, sharedCache.Collection1, { seed.Root } },
        });

        sharedCache.Fail(sharedCache.Collection1, { seed.Root }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);

        sharedCache.CheckResults(
            { TFetch{ 0, sharedCache.Collection1, {} } },
            NKikimrProto::ERROR);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);

        sharedCache.Unregister(sharedCache.Sender1);

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetInMemoryInFlyLimit(0);
        sharedCache.UpdateConfig(appConfig);

        // A new in-memory collection with no resident pages must not inherit the failed page's reservation.
        auto emptyCollection = MakeIntrusive<TPageCollectionMock>(3ul, 1u);
        emptyCollection->PageTypes = { EPage::Skip };
        sharedCache.Attach(sharedCache.Sender1, emptyCollection, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, { _P(0) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });
        sharedCache.Provide(sharedCache.Collection2, { _P(0) });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_ResidentSinglePageV2ChangesTier) {
        TSharedPageCacheMock sharedCache;
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 1u);
        collection->PageTypes = { EPage::Skip };
        sharedCache.Collection1 = collection;
        const auto dataPage = _P(0, EPage::DataPage);

        sharedCache.Request(sharedCache.Sender1, collection, { dataPage });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { dataPage } } });
        sharedCache.Provide(collection, { dataPage });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection1, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);

        TEvAttach::TBtreeSeed seed;
        seed.IndexCollectionId = collection->Label();
        seed.DataCollectionId = collection->Label();
        seed.Root = dataPage;
        seed.LevelCount = 0;
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory, { seed });
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({ TFetch{ 0, sharedCache.Collection1, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), PAGE_TOTAL_SIZE);

        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::Regular);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_ResidentV1ShadowDoesNotReserveMemory) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(2 * PAGE_TOTAL_SIZE);
        config.SetInMemoryInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 2u);
        collection->PageTypes = { EPage::BTreeIndex, EPage::Skip };
        const auto shadow = _P(0, EPage::BTreeIndex);

        sharedCache.Request(sharedCache.Sender1, collection, { shadow });
        sharedCache.CheckFetches({ TFetch{ 10, collection, { shadow } } });
        sharedCache.Provide(collection, { shadow }, NO_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, collection, { _P(0) } } });

        const TEvAttach::TBtreeSeed seed{
            .IndexCollectionId = collection->Label(),
            .DataCollectionId = sharedCache.Collection2->Label(),
            .Root = _P(1, EPage::BTreeIndexV2),
            .LevelCount = 1,
        };
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory, { seed });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);

        // The V1 shadow and the second page both fit in the regular tier
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, { _P(0) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });
        sharedCache.Provide(sharedCache.Collection2, { _P(0) }, NO_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 2, sharedCache.Collection2, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);

        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::Regular);
        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory, { seed });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        sharedCache.SetLimit(0);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        sharedCache.Detach(sharedCache.Sender1, collection);

        // After eviction, the empty in-memory collection must leave room for a regular page
        sharedCache.SetLimit(PAGE_TOTAL_SIZE);
        auto emptyCollection = MakeIntrusive<TPageCollectionMock>(3ul, 1u);
        emptyCollection->PageTypes = { EPage::Skip };
        sharedCache.Attach(sharedCache.Sender1, emptyCollection, ECacheMode::TryKeepInMemory);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, { _P(1) });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(1) } } });
        sharedCache.Provide(sharedCache.Collection2, { _P(1) }, NO_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 3, sharedCache.Collection2, { _P(1) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_SkipExcludedPagesOnly) {
        // The V1 index is eligible for preload because its page is not marked as excluded.
        TSharedPageCacheMock sharedCache;
        auto collection = MakeIntrusive<TPageCollectionMock>(1ul, 4u);
        collection->PageTypes = {EPage::BTreeIndex, EPage::Skip, EPage::DataPage, EPage::DataPage};
        sharedCache.Collection1 = collection;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(0), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(InMemory_IndexAttachUsesSelectedTreeVersions) {
        using EVersion = TEvAttach::TBtreeSeed::EVersion;
        for (const bool needsV1 : { false, true }) {
            TSharedPageCacheMock sharedCache;
            auto index = MakeIntrusive<TPageCollectionMock>(1ul, 3u);
            index->PageTypes = { EPage::BTreeIndex, EPage::Skip, EPage::DataPage };
            sharedCache.Collection1 = index;

            TVector<TEvAttach::TBtreeSeed> seeds{ {
                .IndexCollectionId = index->Label(),
                .DataCollectionId = sharedCache.Collection2->Label(),
                .Root = _P(1, EPage::BTreeIndexV2),
                .LevelCount = 1,
            } };
            TVector<TPageLocation> expected{ _P(2) };
            if (needsV1) {
                auto v1 = seeds.front();
                v1.Root = _P(0, EPage::BTreeIndex);
                v1.Version = EVersion::V1;
                seeds.push_back(v1);
                expected.insert(expected.begin(), _P(0));
            }

            // The data collection has not attached or registered the walk yet.
            sharedCache.Attach(
                sharedCache.Sender1, index, ECacheMode::TryKeepInMemory, std::move(seeds));
            sharedCache.CheckFetches({ TFetch{ expected.size() * 10, index, expected } });
            sharedCache.Provide(index, expected, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({ TFetch{ 0, index, expected } });
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(
                sharedCache.Counters->ActiveInMemoryBytes->Val(),
                expected.size() * PAGE_TOTAL_SIZE);
        }
    }

    Y_UNIT_TEST_TWIN(InMemory_CancelledIndexReadRequeuesOnlySelectedVersion, NeedsV1) {
        struct TTypedIndexCollection : TPageCollectionMock {
            using TPageCollectionMock::TPageCollectionMock;

            TPageLocation GetLocation(ui32 pageId) const override {
                return _P(pageId, static_cast<EPage>(Page(pageId).Type));
            }
        };

        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetAsyncQueueInFlyLimit(0);
        config.SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE - 1);
        TSharedPageCacheMock sharedCache(config);
        auto index = MakeIntrusive<TTypedIndexCollection>(1ul, 2u);
        index->PageTypes = { EPage::BTreeIndex, EPage::Skip };
        const auto location = index->GetLocation(0);

        sharedCache.Request(
            sharedCache.Sender2, sharedCache.Collection2, { _P(0) }, EPriority::Bkgr);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { _P(0) } } });

        using EVersion = TEvAttach::TBtreeSeed::EVersion;
        TEvAttach::TBtreeSeed seed{
            .IndexCollectionId = index->Label(),
            .DataCollectionId = sharedCache.Collection2->Label(),
            .Root = NeedsV1 ? location : _P(1, EPage::BTreeIndexV2),
            .LevelCount = 1,
            .Version = NeedsV1 ? EVersion::V1 : EVersion::V2,
        };
        sharedCache.Attach(sharedCache.Sender1, index, ECacheMode::TryKeepInMemory, { seed });
        sharedCache.Request(sharedCache.Sender2, index, { location }, EPriority::Bkgr);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 1);

        sharedCache.Detach(sharedCache.Sender2, index);
        sharedCache.CheckResults({ TFetch{ 2, index, {} } }, NKikimrProto::RACE);
        sharedCache.Provide(sharedCache.Collection2, { _P(0) }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { _P(0) } } });
        sharedCache.CheckFetches({});

        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetInMemoryInFlyLimit(PAGE_TOTAL_SIZE);
        sharedCache.UpdateConfig(appConfig);
        if (NeedsV1) {
            sharedCache.CheckFetches({ TFetch{ 10, index, { location } } });
            sharedCache.Provide(index, { location }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({ TFetch{ 0, index, { location } } });
        }
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(InMemory_EvictedV1ReadIsPreloadedForExistingOwners) {
        TSharedPageCacheMock sharedCache;
        auto index = MakeIntrusive<TPageCollectionMock>(1ul, 2u);
        index->PageTypes = { EPage::BTreeIndex, EPage::Skip };
        const auto v1Root = _P(0, EPage::BTreeIndex);

        const TEvAttach::TBtreeSeed v2{
            .IndexCollectionId = index->Label(),
            .DataCollectionId = sharedCache.Collection2->Label(),
            .Root = _P(1, EPage::BTreeIndexV2),
            .LevelCount = 1,
        };
        auto v1 = v2;
        v1.Root = v1Root;
        v1.Version = TEvAttach::TBtreeSeed::EVersion::V1;

        sharedCache.Attach(sharedCache.Sender1, index, ECacheMode::TryKeepInMemory, { v2 });
        sharedCache.Attach(sharedCache.Sender2, index, ECacheMode::TryKeepInMemory, { v1 });
        sharedCache.CheckFetches({});

        sharedCache.Request(sharedCache.Sender2, index, { v1Root });
        sharedCache.CheckFetches({ TFetch{ 10, index, { v1Root } } });
        sharedCache.Provide(index, { v1Root }, NO_QUEUE_COOKIE);
        sharedCache.CheckResults({ TFetch{ 1, index, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), PAGE_TOTAL_SIZE);

        sharedCache.SetLimit(0).Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        sharedCache.SetLimit(DefaultMemoryLimit);
        sharedCache.CheckFetches({ TFetch{ 10, index, { v1Root } } });
        sharedCache.Provide(index, { v1Root }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, index, { _P(0) } }, TFetch{ 0, index, { _P(0) } } });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(ConfigUpdate_PartialBootstrapPreservesBootstrapSharedCacheConfig) {
        TSharedPageCacheMock sharedCache;

        const ui64 bootstrapSharedCacheLimit = 2 * PAGE_TOTAL_SIZE;
        sharedCache.Runtime.GetAppData().BootstrapConfig.MutableSharedCacheConfig()->SetMemoryLimit(bootstrapSharedCacheLimit);

        NKikimrConfig::TAppConfig update;
        auto* tablet = update.MutableBootstrapConfig()->AddTablet();
        tablet->MutableInfo()->SetTabletID(1);

        sharedCache.UpdateConfig(update);

        UNIT_ASSERT_VALUES_EQUAL_C(
            sharedCache.Counters->ConfigLimitBytes->Val(),
            bootstrapSharedCacheLimit,
            "Partial bootstrap update should preserve bootstrap-level shared cache config");
    }

    Y_UNIT_TEST(InMemory_Enabling) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(2)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(2)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(2)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(2)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(0), _P(1), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(2)}},       // already in cache
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(3)}}, // preloaded
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_Enabling_AllRequested) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
            return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
        });
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 0);
        UNIT_ASSERT(continuations.empty());

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_Disabling) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_Detach) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Detach(sharedCache.Sender2, sharedCache.Collection1);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_Unregister) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Unregister(sharedCache.Sender1);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Unregister(sharedCache.Sender2);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_MoveEvictedToInMemory) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 2u);
        ui64 fetchNo = 1;
        ui64 cacheHits = 0;

        // request and hold collection#1 page refs
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1)});
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(0), _P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1)});
        auto collection1Pages = sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {_P(0), _P(1)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        auto ensurePageInCache = [&](auto pageId) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(pageId)});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection2, {_P(pageId)}}
            });
            sharedCache.Provide(sharedCache.Collection2, {_P(pageId)});
            sharedCache.CheckResults({
                TFetch{fetchNo++, sharedCache.Collection2, {_P(pageId)}}
            });

            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(pageId)});
            sharedCache.CheckFetches({});
            sharedCache.CheckResults({
                TFetch{fetchNo++, sharedCache.Collection2, {_P(pageId)}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), ++cacheHits);
        };

        // request 4 pages from collection#2 to preempt collection#1 pages
        for (TPageId pageId : xrange(4)) {
            ensurePageInCache(pageId);
        }

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 2); // collection#1
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({}); // all collection#1 pages already loaded
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1)}}
        });
        collection1Pages.clear(); // release refs and allow collection#1 pages eviction

        // request next 4 pages from collection#2 to try preempt collection#1 pages 
        for (TPageId pageId : xrange(4, 8)) {
            ensurePageInCache(pageId);
        }

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1)});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits += 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_MoveEvictedToRegular) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 2u);
        ui64 collection1TotalSize = 2 * PAGE_TOTAL_SIZE;

        sharedCache.Collection2 = MakeIntrusiveConst<TPageCollectionMock>(2ul, 4u);
        ui64 collection2TotalSize = 4 * PAGE_TOTAL_SIZE;

        ui64 fetchNo = 1;
        ui64 cacheHits = 0;
        ui64 cacheMisses = 0;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(0), _P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1)}}
        });
        sharedCache.CheckFetches({});

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0), _P(1)});
        sharedCache.CheckFetches({});
        auto collection1Pages = sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {_P(0), _P(1)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits += 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), cacheMisses);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);

        // after loading collection#2 to InMemory, all collection#1 pages should be evicted
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection2, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection2, {_P(0), _P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(0), _P(1)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection2, {_P(0), _P(1)}}
        });

        // collection#1 pages has reads and prioritized, read collection#2 again to evict their pages
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {_P(0), _P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection2, {_P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(2), _P(3)});
        sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection2, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits += 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), cacheMisses += 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize + collection2TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 2 * PAGE_TOTAL_SIZE);

        // all evicted collection#1 pages should be moved to Regular
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular);
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});

        // should reload collection2 pages after collection1 pages will be unused
        collection1Pages.clear(); // unuse
        sharedCache.Wakeup();
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection2, {_P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection2, {_P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection2, {_P(2), _P(3)}}
        });

        // all collection#1 pages should be GC'ed and loaded again
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(0)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(0)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0)});
        sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {_P(0)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), ++cacheMisses);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection2TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);

        // collection#1 page#1 should be loaded again
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1)});
        sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {_P(1)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), ++cacheMisses);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 2);
    }

    Y_UNIT_TEST(InMemory_ReloadPages) {
        ui64 pageSize = sizeof(TPage) + 10;
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(8 * pageSize);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.SetLimit(4 * pageSize);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);
        ui64 collection1TotalSize = 6 * pageSize;

        // only 4 pages should be in memory cache
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 4 * pageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 4 * pageSize);

        sharedCache.SetLimit(5 * pageSize);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(4)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(4)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 5 * pageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 5 * pageSize);

        sharedCache.SetLimit(3 * pageSize);
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * pageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 3 * pageSize);

        sharedCache.SetLimit(7 * pageSize);
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(0), _P(1), _P(5)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(5)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(5)}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 6 * pageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 7 * pageSize);
    }

    Y_UNIT_TEST(InMemory_ReloadPagesLimitedInFly) {
        ui64 pageSize = sizeof(TPage) + 10;
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(5 * pageSize);
        config.SetInMemoryInFlyLimit(2 * pageSize);
        TSharedPageCacheMock sharedCache(config);

        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 5u);
        ui64 collection1TotalSize = 5 * pageSize;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(0), _P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);

        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);

        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(4)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(4)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 5 * pageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 5 * pageSize);
    }

    Y_UNIT_TEST(InMemory_AttachRepeated) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        // Attach same collection again
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
    }

    Y_UNIT_TEST(GC_Manual) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(0);
        TSharedPageCacheMock sharedCache(config);
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);

        results.at(1).UnUse();
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 2);

        results.at(2).UnUse();
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 1);

        results.at(3).UnUse();
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
    }

    Y_UNIT_TEST(GC_Scheduled) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(0);
        TSharedPageCacheMock sharedCache(config, true);
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});

        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);

        results.at(1).UnUse();
        sharedCache.Runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 2);

        results.at(2).UnUse();
        sharedCache.Runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 1);

        results.at(3).UnUse();
        sharedCache.Runtime.SimulateSleep(TDuration::Seconds(20));
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
    }

    Y_UNIT_TEST(Evict_Active) {
        TSharedPageCacheMock sharedCache;
        ui64 fetchNo = 0;

        for (TPageId pageId : xrange(0, 10)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {_P(pageId)}}
            });

            sharedCache.Provide(sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {_P(pageId)}}
            });
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
    }

    Y_UNIT_TEST(Evict_Passive) {
        TSharedPageCacheMock sharedCache;
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);

        for (TPageId pageId : xrange(10, 20)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {_P(pageId)}}
            });

            sharedCache.Provide(sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {_P(pageId)}}
            });
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);

        // unuse pages
        results.clear();
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
    }

    Y_UNIT_TEST(IncrementFrequency_Active) {
        TSharedPageCacheMock sharedCache;
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        for (auto& [_, page] : results) {
            UNIT_ASSERT(page.IsUsed());
            UNIT_ASSERT(!page.UnUse()); // still used by shared cache
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        // touch page#2
        UNIT_ASSERT(results[2].Use());
        results[2].IncrementFrequency();
        results[2].IncrementFrequency();
        UNIT_ASSERT(!results[2].UnUse()); // still used by shared cache
        
        // touch page#3
        UNIT_ASSERT(results[3].Use());
        results[3].IncrementFrequency();
        results[3].IncrementFrequency();
        results[3].IncrementFrequency();
        UNIT_ASSERT(!results[3].UnUse()); // still used by shared cache

        for (TPageId pageId : xrange(10, 20)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {_P(pageId)}}
            });

            sharedCache.Provide(sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {_P(pageId)}}
            });
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        // pages #2 and #3 should be still in cache:
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {_P(1)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1)});
        sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
    }

    Y_UNIT_TEST(IncrementFrequency_Passive) {
        TSharedPageCacheMock sharedCache;
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        for (TPageId pageId : xrange(10, 20)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {_P(pageId)}}
            });

            sharedCache.Provide(sharedCache.Collection1, {_P(pageId)});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {_P(pageId)}}
            });
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);

        results[2].IncrementFrequency();
        results.clear();
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        // pages #2 should be still in cache:
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {_P(1), _P(3)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(3)});
        sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}
        });
    }

    Y_UNIT_TEST(InMemory_MaxRatioIncreaseEvictsRegularPagesIncrementally) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(6 * PAGE_TOTAL_SIZE);
        config.SetTryKeepInMemoryMaxRatio(0.0);
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 6u);

        const TVector<TPageLocation> regularPages = {_P(0), _P(1), _P(2)};
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, regularPages);
        sharedCache.CheckFetches({TFetch{30, sharedCache.Collection2, regularPages}});
        sharedCache.Provide(sharedCache.Collection2, regularPages);
        sharedCache.CheckResults({TFetch{1, sharedCache.Collection2, regularPages}});
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});

        TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
            return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
        });
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(1.0);
        sharedCache.UpdateConfig(appConfig);

        // Three free slots are available immediately. Only one occupied slot may be reclaimed per step.
        const TVector<TPageLocation> firstPreload = {_P(0), _P(1), _P(2), _P(3)};
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, firstPreload}});
        sharedCache.Provide(sharedCache.Collection1, firstPreload, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, firstPreload}});

        // A repeated notification while the continuation is blocked must not take another step.
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);

        for (ui32 pageId : {4u, 5u}) {
            continuations.Unblock(1);
            sharedCache.CheckFetches({TFetch{10, sharedCache.Collection1, {_P(pageId)}}});
            sharedCache.Provide(sharedCache.Collection1, {_P(pageId)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(pageId)}}});
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), (pageId + 1) * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), pageId - 2);
            UNIT_ASSERT_VALUES_EQUAL(continuations.size(), pageId == 4 ? 1 : 0);
        }
    }

    Y_UNIT_TEST(InMemory_MaxRatioIncrementalDecrease) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});

        TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
            return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
        });
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.0);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 1);

        // An ordinary request can use the released capacity while the next decrease is queued.
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(0)});
        sharedCache.CheckFetches({TFetch{10, sharedCache.Collection2, {_P(0)}}});
        sharedCache.Provide(sharedCache.Collection2, {_P(0)});
        sharedCache.CheckResults({TFetch{1, sharedCache.Collection2, {_P(0)}}});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {_P(0)});
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({TFetch{2, sharedCache.Collection2, {_P(0)}}});
        sharedCache.Wakeup();
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 1);

        for (ui32 remaining : {2u, 1u, 0u}) {
            continuations.Unblock(1);
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), remaining * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 4 - remaining);
            UNIT_ASSERT_VALUES_EQUAL(continuations.size(), remaining ? 1 : 0);
        }
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_PreloadUsesFinalRatioDuringIncrementalDecrease) {
        for (double ratio : {0.0, 0.25}) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
            TSharedPageCacheMock cache(config);
            auto regular = MakeIntrusive<TPageCollectionMock>(1ul, 4u);
            auto inMemory = MakeIntrusive<TPageCollectionMock>(2ul, 4u);
            const TVector<TPageLocation> pages = {_P(0), _P(1), _P(2), _P(3)};
            cache.Request(cache.Sender1, regular, pages);
            cache.CheckFetches({TFetch{40, regular, pages}});
            cache.Provide(regular, pages);
            auto pinned = cache.CheckResults({TFetch{1, regular, pages}});
            cache.Attach(cache.Sender2, inMemory, ECacheMode::TryKeepInMemory);
            cache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->PassivePages->Val(), 4);

            TBlockEvents<TKikimrEvents::TEvWakeup> continuations(cache.Runtime, [](const auto& ev) {
                return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
            });
            // The four pinned pages become reclaimable as the first decrease step runs.
            pinned.clear();
            NKikimrConfig::TAppConfig update;
            update.MutableSharedCacheConfig()->CopyFrom(config);
            update.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(ratio);
            cache.UpdateConfig(update);
            if (ratio > 0) {
                cache.CheckFetches({TFetch{10, inMemory, {_P(0)}}});
                cache.Provide(inMemory, {_P(0)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
                cache.CheckResults({TFetch{0, inMemory, {_P(0)}}});
            }
            cache.CheckFetches({});

            continuations.Stop().Unblock();
            cache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->ActiveInMemoryBytes->Val(), ratio > 0 ? PAGE_TOTAL_SIZE : 0);
        }
    }

    Y_UNIT_TEST(InMemory_MaxRatioUpdateDuringIncrementalDecrease) {
        for (double newRatio : {0.5, 1.0}) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
            TSharedPageCacheMock sharedCache(config);
            sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
            sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
            sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
            sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});

            TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
                return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
            });
            NKikimrConfig::TAppConfig appConfig;
            appConfig.MutableSharedCacheConfig()->CopyFrom(config);
            appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.0);
            sharedCache.UpdateConfig(appConfig);
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);

            appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(newRatio);
            sharedCache.UpdateConfig(appConfig);
            if (newRatio == 1.0) {
                // Increases apply immediately, even with a continuation for an older target.
                sharedCache.CheckFetches({TFetch{10, sharedCache.Collection1, {_P(0)}}});
                sharedCache.Provide(sharedCache.Collection1, {_P(0)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
                sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0)}}});
            } else {
                sharedCache.CheckFetches({});
                UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
            }

            continuations.Unblock(1);
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), newRatio == 1.0 ? 4 * PAGE_TOTAL_SIZE : 2 * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), newRatio == 1.0 ? 1 : 2);
            UNIT_ASSERT(continuations.empty());
        }
    }

    Y_UNIT_TEST(InMemory_MaxRatioModeChangeDuringIncrementalDecrease) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});

        TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
            return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
        });
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.0);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);

        // The remaining pages change tiers, so their former reservation must be released immediately.
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::Regular);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3)});
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({TFetch{1, sharedCache.Collection1, {_P(1), _P(2), _P(3)}}});
        continuations.Unblock(1);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 1);
        UNIT_ASSERT(continuations.empty());
    }

    Y_UNIT_TEST(GC_PreservesActiveReservationOnLimitDecrease) {
        for (bool capped : {false, true}) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetMemoryLimit(8 * PAGE_TOTAL_SIZE);
            if (capped) {
                config.SetTryKeepInMemoryMaxRatio(0.75);
            }
            TSharedPageCacheMock cache(config);
            auto regular = MakeIntrusive<TPageCollectionMock>(1ul, 8u);
            auto cold = MakeIntrusive<TPageCollectionMock>(2ul, 6u);
            const TVector<TPageLocation> pages = {_P(0), _P(1), _P(2), _P(3), _P(4), _P(5), _P(6), _P(7)};
            cache.Request(cache.Sender1, regular, pages);
            cache.CheckFetches({TFetch{80, regular, pages}});
            cache.Provide(regular, pages);
            auto pinned = cache.CheckResults({TFetch{1, regular, pages}});

            cache.Attach(cache.Sender2, cold, ECacheMode::TryKeepInMemory);
            cache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->ActivePages->Val(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->PassivePages->Val(), 6);

            // All eight pages are pinned. The two active pages already fit the 50% reservation.
            cache.SetLimit(6 * PAGE_TOTAL_SIZE);
            cache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->ActiveLimitBytes->Val(), 6 * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->ActivePages->Val(), 2);
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->PassivePages->Val(), 6);

            pinned.clear();
            cache.Wakeup();
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->PassivePages->Val(), 0);
            // Reread the original working set while replies for the cold collection are held.
            cache.Request(cache.Sender1, regular, pages);
            UNIT_ASSERT_VALUES_EQUAL(cache.Counters->CacheHitPages->Val(), 2);
        }
    }

    Y_UNIT_TEST(GC_ReportsBytesEvictedFromBothTiers) {
        TStringStream log;
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetTryKeepInMemoryMaxRatio(0.5);
        config.SetMaxLimitDecreaseStepBytes(0);
        TSharedPageCacheMock cache(config, false, &log);
        auto inMemory = MakeIntrusive<TPageCollectionMock>(1ul, 2u);
        auto regular = MakeIntrusive<TPageCollectionMock>(2ul, 2u);
        const TVector<TPageLocation> pages = {_P(0), _P(1)};

        cache.Attach(cache.Sender1, inMemory, ECacheMode::TryKeepInMemory);
        cache.CheckFetches({TFetch{20, inMemory, pages}});
        cache.Provide(inMemory, pages, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        cache.CheckResults({TFetch{0, inMemory, pages}});
        cache.Request(cache.Sender2, regular, pages);
        cache.CheckFetches({TFetch{20, regular, pages}});
        cache.Provide(regular, pages);
        cache.CheckResults({TFetch{1, regular, pages}});

        log.Clear();
        cache.SetLimit(2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(cache.Counters->EvictedBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        const TString expected = TStringBuilder() << "EvictedBytes: " << 2 * PAGE_TOTAL_SIZE
            << "B EvictedInMemoryBytes: " << PAGE_TOTAL_SIZE << "B";
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), expected);
    }

    Y_UNIT_TEST(InMemory_MaxRatioAndMemoryIncrementalDecrease) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});

        TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
            return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
        });
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableSharedCacheConfig()->CopyFrom(config);
        appConfig.MutableSharedCacheConfig()->SetMemoryLimit(2 * PAGE_TOTAL_SIZE);
        appConfig.MutableSharedCacheConfig()->SetTryKeepInMemoryMaxRatio(0.0);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 1);

        // A new controller limit updates the destination, without taking another step early.
        sharedCache.SetLimit(PAGE_TOTAL_SIZE);
        sharedCache.Wakeup();
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);

        for (ui32 remaining : {2u, 1u, 0u}) {
            continuations.Unblock(1);
            sharedCache.CheckFetches({});
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), Max(remaining, 1u) * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), remaining * PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 4 - remaining);
            UNIT_ASSERT_VALUES_EQUAL(continuations.size(), remaining ? 1 : 0);
        }
    }

    Y_UNIT_TEST(InMemory_ZeroDecreaseStep) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({TFetch{40, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});
        sharedCache.Provide(sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({TFetch{0, sharedCache.Collection1, {_P(0), _P(1), _P(2), _P(3)}}});

        TBlockEvents<TKikimrEvents::TEvWakeup> continuations(sharedCache.Runtime, [](const auto& ev) {
            return ev->Get()->Tag == static_cast<ui64>(EWakeupTag::DoLimitDecrease);
        });
        NKikimrConfig::TAppConfig appConfig;
        auto* update = appConfig.MutableSharedCacheConfig();
        update->CopyFrom(config);
        update->SetTryKeepInMemoryMaxRatio(0.75);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT(continuations.empty());

        update->SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        update->SetTryKeepInMemoryMaxRatio(0.0);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 2 * PAGE_TOTAL_SIZE);

        // The existing continuation owns the next step even if the step size changes.
        update->SetMaxLimitDecreaseStepBytes(0);
        update->SetMemoryLimit(PAGE_TOTAL_SIZE);
        sharedCache.UpdateConfig(appConfig);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(continuations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 2 * PAGE_TOTAL_SIZE);

        continuations.Unblock(1);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT(continuations.empty());
    }

    Y_UNIT_TEST(IncrementalGC) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)});
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)}}
        });
        sharedCache.Provide(sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)});
        sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {_P(1), _P(2), _P(3), _P(4)}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 0);

        // We'll need 3 wakeups to reach the target limit and evict extra pages.
        sharedCache.SetLimit(PAGE_TOTAL_SIZE);

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedBytes->Val(), 1 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->S3FIFOEvictOps->Val(), 1);

        {
            TWaitForFirstEvent<TKikimrEvents::TEvWakeup> waiter(sharedCache.Runtime);
            waiter.Wait();
        }

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 2);

        {
            TWaitForFirstEvent<TKikimrEvents::TEvWakeup> waiter(sharedCache.Runtime);
            waiter.Wait();
        }

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->EvictedPages->Val(), 3);
    }
}
}
