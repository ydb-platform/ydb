#include <shared_cache_counters.h>
#include <shared_cache_events.h>
#include <shared_sausagecache.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/testlib/actors/test_runtime.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/library/actors/testlib/test_runtime.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/core/protos/bootstrap.pb.h>

namespace NKikimr::NSharedCache {
using namespace NActors;
using namespace NTabletFlatExecutor;
using namespace NPageCollection;

static const ui64 NO_QUEUE_COOKIE = 1;
static const ui64 ASYNC_QUEUE_COOKIE = 2;
static const ui64 SCAN_QUEUE_COOKIE = 3;
static const ui64 TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE = 4;

static const ui64 PAGE_TOTAL_SIZE = sizeof(TPage) + 10;

static const ui64 DefaultMemoryLimit = 4 * PAGE_TOTAL_SIZE;

struct TFetch {
    ui64 Cookie;
    TIntrusiveConstPtr<IPageCollection> PageCollection;
    TVector<TPageId> Pages;

    TString DebugString() {
        TStringBuilder result;
        result << "PageCollection: " << PageCollection->Label();
        result << " Cookie: " << Cookie;
        result << " Pages: [";
        for (auto page : Pages) {
            result << " " << page;
        }
        result << " ]";
        return result;
    }
};

struct TPageCollectionMock : public IPageCollection {
    TPageCollectionMock(ui64 id, ui32 totalPages, ui64 metadataBytes = 0, ui64 pageBytes = 10)
        : Id(1, 1, id)
        , TotalPages(totalPages)
        , MetadataBytes(metadataBytes)
        , PageBytes(pageBytes) {}

    const TLogoBlobID& Label() const noexcept override {
        return Id;
    }

    ui32 Total() const noexcept override {
        return TotalPages;
    }

    TInfo Page(ui32 page) const override {
        Y_UNUSED(page);
        return { PageBytes, ui32(NTable::NPage::EPage::Undef) };
    }

    TBorder Bounds(ui32) const override {
        Y_TABLET_ERROR("Unexpected Bounds(...) call");
    }

    TGlobId Glob(ui32) const override {
        Y_TABLET_ERROR("Unexpected Glob(...) call");
    }

    bool Verify(ui32, TArrayRef<const char>) const override {
        Y_TABLET_ERROR("Unexpected Verify(...) call");
    }

    size_t BackingSize() const noexcept override {
        return PageBytes * TotalPages;
    }

    size_t GetMetadataMemoryUsage() const noexcept override {
        return MetadataBytes;
    }

private:
    TLogoBlobID Id;
    ui32 TotalPages;
    ui64 MetadataBytes;
    ui64 PageBytes;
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

    TSharedPageCacheMock(const TSharedCacheConfig& config = DefaultConfig(), bool enableSchedule = false) {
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
        auto wakeup = new TKikimrEvents::TEvWakeup(static_cast<ui64>(EWakeupTag::DoGCManual));
        Send(Sender1, wakeup);

        TWaitForFirstEvent<TKikimrEvents::TEvWakeup> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    void SetMemoryConsumer(TIntrusivePtr<NMemory::IMemoryConsumer> consumer) {
        Send(Sender1, new NMemory::TEvConsumerRegistered(std::move(consumer)));
        TWaitForFirstEvent<NMemory::TEvConsumerRegistered> registered(Runtime);
        registered.Wait();
    }

    TSharedPageCacheMock& SetLimit(ui64 limitBytes) {
        auto limit = new NMemory::TEvConsumerLimit(limitBytes);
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

    TSharedPageCacheMock& Request(TActorId sender, TIntrusiveConstPtr<TPageCollectionMock> collection, TVector<TPageId> pages, EPriority priority = EPriority::Fast) {
        auto request = new TEvRequest(priority, collection, pages, ++RequestId);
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

    TSharedPageCacheMock& Reply(
        const TIntrusiveConstPtr<IPageCollection>& collection,
        TVector<TPageId> pages,
        ui64 eventCookie,
        NKikimrProto::EReplyStatus status) {
        THashSet<TPageId> requested(pages.begin(), pages.end());
        for (auto it = PendingFetches.begin(); it != PendingFetches.end() && requested;) {
            if (it->CollectionId != collection->Label()
                || !MatchesReplyCookie(it->Priority, eventCookie)
                || !AllOf(it->Pages, [&](TPageId pageId) {
                       return requested.contains(pageId);
                   })) {
                ++it;
                continue;
            }
            auto data = MakeHolder<NBlockIO::TEvData>(status, collection, it->Bytes);
            for (auto pageId : it->Pages) {
                requested.erase(pageId);
                auto body = status == NKikimrProto::OK
                    ? TSharedData::Copy(TString(collection->Page(pageId).Size, 'x'))
                    : TSharedData{};
                data->Pages.emplace_back(pageId, std::move(body));
            }
            Send(it->Actor, data.Release(), eventCookie);
            it = PendingFetches.erase(it);
        }
        UNIT_ASSERT_C(requested.empty(), "Reply must match a complete fetch from the cache");
        return *this;
    }

    TSharedPageCacheMock& Provide(
        TIntrusiveConstPtr<TPageCollectionMock> collection,
        TVector<TPageId> pages,
        ui64 eventCookie = NO_QUEUE_COOKIE) {
        return Reply(collection, std::move(pages), eventCookie, NKikimrProto::OK);
    }

    TSharedPageCacheMock& Attach(TActorId sender, TIntrusiveConstPtr<TPageCollectionMock> collection, ECacheMode cacheMode = ECacheMode::Regular) {
        auto attach = new TEvAttach(collection, cacheMode);
        Send(sender, attach);

        TWaitForFirstEvent<TEvAttach> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& Detach(TActorId sender, TIntrusiveConstPtr<TPageCollectionMock> collection) {
        auto detach = new TEvDetach(collection->Label());
        Send(sender, detach);

        TWaitForFirstEvent<TEvDetach> waiter(Runtime);
        waiter.Wait();

        return *this;
    }

    TSharedPageCacheMock& Unregister(TActorId sender) {
        auto unregister = new TEvUnregister();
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
            PendingFetches.push_back(
                {
                    f->GetRecipientRewrite(),
                    fetch.PageCollection->Label(),
                    fetch.Priority,
                    fetch.Cookie,
                    fetch.Pages,
                });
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
            for (auto p : r->Get()->Pages) {
                actual.back().Pages.push_back(p.PageId);
                pages.emplace(p.PageId, p.Page);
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
        Runtime.Send(new IEventHandle(ActorId, sender, ev, 0, cookie), 0, true);
    }

    TTestActorRuntime Runtime;
    TActorId ActorId;
    ui64 RequestId = 0;
    THolder<TSharedPageCacheCounters> Counters;

    THolder<TBlockEvents<NBlockIO::TEvFetch>> Fetches;
    struct TPendingFetch {
        TActorId Actor;
        TLogoBlobID CollectionId;
        EPriority Priority;
        ui64 Bytes;
        TVector<TPageId> Pages;
    };

    TVector<TPendingFetch> PendingFetches;
    std::deque<NSharedCache::TEvResult::TPtr> Results;

    TActorId Sender1;
    TActorId Sender2;
    TIntrusiveConstPtr<TPageCollectionMock> Collection1 = new TPageCollectionMock(1, 100);
    TIntrusiveConstPtr<TPageCollectionMock> Collection2 = new TPageCollectionMock(2, 100);
};

Y_UNIT_TEST_SUITE(TSharedPageCache_Actor) {
    Y_UNIT_TEST(ScanQueueCanFetchAPagePendingInTheBackgroundQueue) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetAsyncQueueInFlyLimit(0);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, { 1 }, EPriority::Bkgr);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { 1 } } });
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, { 1 }, EPriority::Bkgr);
        sharedCache.CheckFetches({});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, { 1 }, EPriority::Low);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { 1 } } });
        sharedCache.Provide(sharedCache.Collection1, { 1 }, SCAN_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection2, { 1 }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults(
            {
                TFetch{ 1, sharedCache.Collection2, { 1 } },
                TFetch{ 2, sharedCache.Collection1, { 1 } },
                TFetch{ 3, sharedCache.Collection1, { 1 } },
            });
        sharedCache.CheckFetches({});
    }

    Y_UNIT_TEST(PreloadWaitsForTheLastDetachedReadToReleaseMetadata) {
        constexpr ui64 preloadBodyBytes = 3 * PAGE_TOTAL_SIZE - sizeof(TPage);
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(5 * PAGE_TOTAL_SIZE);
        config.SetActivePagesReservationPercent(25);
        TSharedPageCacheMock sharedCache(config);
        sharedCache.Collection1 =
            MakeIntrusiveConst<TPageCollectionMock>(ui64{1}, 1u, ui64{0}, preloadBodyBytes);
        const auto detached = MakeIntrusiveConst<TPageCollectionMock>(ui64{3}, 2u, 2 * PAGE_TOTAL_SIZE);
        const auto& counters = *sharedCache.Counters;

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, { 0 });
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection2, { 0 } } });
        sharedCache.Provide(sharedCache.Collection2, { 0 });
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, { 0 } } });

        sharedCache.Request(sharedCache.Sender2, detached, { 0 });
        sharedCache.Request(sharedCache.Sender2, detached, { 1 });
        sharedCache.CheckFetches({ TFetch{ 10, detached, { 0 } }, TFetch{ 10, detached, { 1 } } });
        sharedCache.Detach(sharedCache.Sender2, detached);
        sharedCache.CheckResults(
            { TFetch{ 2, detached, {} }, TFetch{ 3, detached, {} } }, NKikimrProto::RACE);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            counters.DetachedCollectionMetadataBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 2);

        sharedCache.Attach(
            sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 5 * PAGE_TOTAL_SIZE);

        sharedCache.Reply(detached, { 0 }, NO_QUEUE_COOKIE, NKikimrProto::ERROR);
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            counters.DetachedCollectionMetadataBytes->Val(), 2 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 4 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);

        sharedCache.Reply(detached, { 1 }, NO_QUEUE_COOKIE, NKikimrProto::ERROR);
        sharedCache.CheckFetches({ TFetch{ preloadBodyBytes, sharedCache.Collection1, { 0 } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedPageCollections->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.DetachedCollectionMetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), 3 * PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 0);

        sharedCache.Provide(sharedCache.Collection1, { 0 }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, sharedCache.Collection1, { 0 } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(PreloadMakesRoomForMetadataOverhead) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);
        sharedCache.Collection2 = MakeIntrusiveConst<TPageCollectionMock>(2ul, 3u, 1u);
        const TVector<TPageId> regularPages{ 0, 1, 2 };
        const auto& counters = *sharedCache.Counters;

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, regularPages);
        sharedCache.CheckFetches({ TFetch{ 30, sharedCache.Collection2, regularPages } });
        sharedCache.Provide(sharedCache.Collection2, regularPages);
        sharedCache.CheckResults({ TFetch{ 1, sharedCache.Collection2, regularPages } });
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 3 * PAGE_TOTAL_SIZE + 1);

        sharedCache.Attach(
            sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({ TFetch{ 10, sharedCache.Collection1, { 0 } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.EvictedPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActivePages->Val(), 2);
        sharedCache.Provide(sharedCache.Collection1, { 0 }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, sharedCache.Collection1, { 0 } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.ActiveInMemoryBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), 3 * PAGE_TOTAL_SIZE + 1);
    }

    Y_UNIT_TEST(Metadata_PreloadReservationReportedOnAttach) {
        for (ui32 reservationPercent : { 0u, 50u }) {
            auto config = TSharedPageCacheMock::DefaultConfig();
            config.SetMemoryLimit(4096);
            config.SetActivePagesReservationPercent(reservationPercent);
            TSharedPageCacheMock sharedCache(config);
            constexpr ui64 metadataBytes = 104;
            const auto collection = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u, metadataBytes);
            const auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
            sharedCache.SetMemoryConsumer(consumer);

            sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory);
            const auto& counters = *sharedCache.Counters;
            const ui64 usedBytes = metadataBytes + PAGE_TOTAL_SIZE;
            UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), PAGE_TOTAL_SIZE);
            UNIT_ASSERT_VALUES_EQUAL(counters.MetadataBytes->Val(), metadataBytes);
            UNIT_ASSERT_VALUES_EQUAL(counters.UsedBytes->Val(), usedBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, usedBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, usedBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.MetadataBytes, metadataBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, 0);

            sharedCache.CheckFetches({ TFetch{ 10, collection, { 0 } } });
            sharedCache.Provide(collection, { 0 }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
            sharedCache.CheckResults({ TFetch{ 0, collection, { 0 } } });
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, usedBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, usedBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.MetadataBytes, metadataBytes);
            UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, PAGE_TOTAL_SIZE);
        }
    }

    Y_UNIT_TEST(InMemory_ReportsPreloadAndActiveBytes) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMemoryLimit(4096);
        config.SetActivePagesReservationPercent(50);
        TSharedPageCacheMock sharedCache(config);
        const auto collection = MakeIntrusiveConst<TPageCollectionMock>(1ul, 1u);
        const auto consumer = MakeIntrusive<TRecordingMemoryConsumer>();
        sharedCache.SetMemoryConsumer(consumer);

        sharedCache.Attach(sharedCache.Sender1, collection, ECacheMode::TryKeepInMemory);
        const auto& counters = *sharedCache.Counters;
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, 0);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.ActivePagesReservationPercent, 50u);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.LimitCap, config.GetMemoryLimit());

        sharedCache.CheckFetches({ TFetch{ 10, collection, { 0 } } });
        sharedCache.Provide(collection, { 0 }, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({ TFetch{ 0, collection, { 0 } } });
        UNIT_ASSERT_VALUES_EQUAL(counters.LoadInFlyBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(counters.ActiveBytes->Val(), PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Used, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Demand, PAGE_TOTAL_SIZE);
        UNIT_ASSERT_VALUES_EQUAL(consumer->Report.Reclaimable, PAGE_TOTAL_SIZE);
    }

    Y_UNIT_TEST(Request_Basics) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
    }

    Y_UNIT_TEST(Request_Failed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {4, 5});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {5, 6});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {6, 7});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{20, sharedCache.Collection2, {4, 5}},
            TFetch{20, sharedCache.Collection1, {5, 6}},
            TFetch{20, sharedCache.Collection2, {6, 7}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 9);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 9);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Reply(
            sharedCache.Collection1, { 1, 2, 3 }, NO_QUEUE_COOKIE, NKikimrProto::ERROR);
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

        sharedCache.Provide(sharedCache.Collection1, {5, 6});
        sharedCache.CheckResults({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2); // TODO: should be 1?
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Provide(sharedCache.Collection2, {6, 7});
        sharedCache.Provide(sharedCache.Collection2, {4, 5});
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection2, {6, 7}},
            TFetch{2, sharedCache.Collection2, {4, 5}}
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
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4, 5}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1, 2, 3}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {1, 2}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 8);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {3, 4}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {3, 4}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            // TODO: shouldn't we finish with Collection1 page 5?
            TFetch{20, sharedCache.Collection2, {1, 2}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection2, {1, 2}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {3}},
            TFetch{10, sharedCache.Collection1, {5}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection2, { 3 }, ASYNC_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection1, { 5 }, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {1, 2, 3}},
            TFetch{1, sharedCache.Collection1, {1, 2, 3, 4, 5}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 2);
    }

    Y_UNIT_TEST(Request_Queue_Failed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {2}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {3}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {4}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {5}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {6}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {1}},
            TFetch{10, sharedCache.Collection1, {2}},
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 6);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Reply(sharedCache.Collection1, { 1 }, ASYNC_QUEUE_COOKIE, NKikimrProto::ERROR);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {}},
            TFetch{2, sharedCache.Collection1, {}},
            TFetch{3, sharedCache.Collection1, {}},
            TFetch{5, sharedCache.Collection1, {}},
        }, NKikimrProto::ERROR);
        sharedCache.CheckFetches({
            // page 2 is still in-fly
            TFetch{10, sharedCache.Collection2, {4}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4); // TODO: should be 2

        sharedCache.Provide(sharedCache.Collection1, {2}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {6}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2); // TODO: should be 1
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 4);

        sharedCache.Provide(sharedCache.Collection2, {6}, ASYNC_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection2, {4}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{6, sharedCache.Collection2, {6}},
            TFetch{4, sharedCache.Collection2, {4}}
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
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4, 5}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {1, 2}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4, 6}, EPriority::Fast);
        sharedCache.CheckFetches({
            TFetch{50, sharedCache.Collection1, {1, 2, 3, 4, 6}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 10);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3, 4, 6});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection1, {1, 2, 3, 4, 6}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {1, 2}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {5}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

        sharedCache.Provide(sharedCache.Collection1, {5}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3, 4, 5}},
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
    }

    Y_UNIT_TEST(Request_Sequential) {
        TSharedPageCacheMock sharedCache;
        
        {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
            sharedCache.CheckFetches({
                TFetch{30, sharedCache.Collection1, {1, 2, 3}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

            sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
            sharedCache.CheckResults({
                TFetch{1, sharedCache.Collection1, {1, 2, 3}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        }

        {
            sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1, 2});
            sharedCache.CheckFetches({
                TFetch{20, sharedCache.Collection2, {1, 2}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 1);

            sharedCache.Provide(sharedCache.Collection2, {1, 2});
            sharedCache.CheckResults({
                TFetch{2, sharedCache.Collection2, {1, 2}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        }
    }

    Y_UNIT_TEST(Request_Cached) {
        TSharedPageCacheMock sharedCache;
        
        for (TPageId pageId : xrange(1, 8)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {pageId});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {pageId}}
            });

            sharedCache.Provide(sharedCache.Collection1, {pageId});
            sharedCache.CheckResults({
                TFetch{pageId, sharedCache.Collection1, {pageId}}
            });
        }

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4, 5, 6, 7});
            sharedCache.CheckFetches({
                TFetch{30, sharedCache.Collection1, {1, 2, 3}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 10);

            sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
            sharedCache.CheckResults({
                TFetch{8, sharedCache.Collection1, {1, 2, 3, 4, 5, 6, 7}}
            });

            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
            UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 5);
        }
    }

    Y_UNIT_TEST(Request_Different_Collections) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1, 2});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{20, sharedCache.Collection2, {1, 2}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.Provide(sharedCache.Collection2, {1, 2});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection2, {1, 2}}
        });
    }

    Y_UNIT_TEST(Request_Different_Pages) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {4, 5});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{20, sharedCache.Collection1, {4, 5}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.Provide(sharedCache.Collection1, {4, 5});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {4, 5}}
        });
    }

    Y_UNIT_TEST(Request_Different_Pages_Reversed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {4, 5});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{20, sharedCache.Collection1, {4, 5}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {4, 5});
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection1, {4, 5}},
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
        });
    }

    Y_UNIT_TEST(Request_Subset) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 2});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {1, 2}}
        });
    }

    Y_UNIT_TEST(Request_Subset_Shuffled) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {3, 1});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {3, 1}}
        });
    }

    Y_UNIT_TEST(Request_Superset) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 2, 3, 4});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{10, sharedCache.Collection1, {4}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.Provide(sharedCache.Collection1, {4});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {1, 2, 3, 4}}
        });
    }

    Y_UNIT_TEST(Request_Superset_Reversed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 2, 3, 4});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{10, sharedCache.Collection1, {4}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 7);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {4});
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {1, 2, 3, 4}}
        });
    }

    Y_UNIT_TEST(Request_Crossing) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {3, 4});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{10, sharedCache.Collection1, {4}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.Provide(sharedCache.Collection1, {4});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {3, 4}}
        });
    }

    Y_UNIT_TEST(Request_Crossing_Reversed) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {3, 4});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{10, sharedCache.Collection1, {4}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {4});
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {3, 4}}
        });
    }

    Y_UNIT_TEST(Request_Crossing_Shuffled) {
        TSharedPageCacheMock sharedCache;
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {4, 3});

        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}},
            TFetch{10, sharedCache.Collection1, {4}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 5);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 2);

        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.Provide(sharedCache.Collection1, {4});

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}},
            TFetch{2, sharedCache.Collection1, {4, 3}}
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
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {1, 2, 3});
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

    Y_UNIT_TEST(Detach_Cached) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Detach(sharedCache.Sender1, sharedCache.Collection1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {1}}
        });
        sharedCache.Provide(sharedCache.Collection2, {1});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {1}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {2, 3, 4, 5, 6});
        sharedCache.CheckFetches({
            TFetch{50, sharedCache.Collection2, {2, 3, 4, 5, 6}}
        });
        sharedCache.Provide(sharedCache.Collection2, {2, 3, 4, 5, 6});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection2, {2, 3, 4, 5, 6}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(Detach_InFly) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1});
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {2});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 3});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {1}},
            TFetch{10, sharedCache.Collection2, {2}},
            TFetch{10, sharedCache.Collection1, {3}},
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

        sharedCache.Provide(sharedCache.Collection1, {1});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection1, {1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {3});
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {1, 3}}
        });
        sharedCache.Provide(sharedCache.Collection2, {2});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {2}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4, 5}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {6, 7}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {10, 11, 12}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 5, 9, 10}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {1, 2}}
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

        sharedCache.Provide(sharedCache.Collection1, {1, 2}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {5, 9}}
        });
        sharedCache.Provide(sharedCache.Collection1, {5, 9}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {10}},
            TFetch{10, sharedCache.Collection2, {10}},
        });
        sharedCache.Provide(sharedCache.Collection1, {10}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {1, 5, 9, 10}}
        });
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {11}}
        });

        sharedCache.Provide(sharedCache.Collection2, {10}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {12}}
        });
        sharedCache.Provide(sharedCache.Collection2, {11}, ASYNC_QUEUE_COOKIE);
        sharedCache.Provide(sharedCache.Collection2, {12}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection2, {10, 11, 12}},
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
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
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
        
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Unregister(sharedCache.Sender1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 0);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {1}}
        });
        sharedCache.Provide(sharedCache.Collection2, {1});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {1}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {2, 3, 4, 5, 6});
        sharedCache.CheckFetches({
            TFetch{50, sharedCache.Collection2, {2, 3, 4, 5, 6}}
        });
        sharedCache.Provide(sharedCache.Collection2, {2, 3, 4, 5, 6});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection2, {2, 3, 4, 5, 6}}
        });
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(Unregister_InFly) {
        TSharedPageCacheMock sharedCache;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1});
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {2});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1});
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 3});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {1}},
            TFetch{10, sharedCache.Collection2, {2}},
            TFetch{10, sharedCache.Collection1, {3}},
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

        sharedCache.Provide(sharedCache.Collection1, {1});
        sharedCache.Provide(sharedCache.Collection2, {2});
        sharedCache.CheckResults({
            TFetch{3, sharedCache.Collection1, {1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {3});
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {1, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4, 5}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {6, 7}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {10, 11, 12}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection1, {1, 5, 9, 10}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {1, 2}}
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

        sharedCache.Provide(sharedCache.Collection1, {1, 2}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {5, 9}}
        });
        sharedCache.Provide(sharedCache.Collection1, {5, 9}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {10}},
        });
        sharedCache.Provide(sharedCache.Collection1, {10}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{4, sharedCache.Collection1, {1, 5, 9, 10}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {10, 11}, EPriority::Bkgr);
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {12}, EPriority::Bkgr);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {1}},
            TFetch{10, sharedCache.Collection2, {10}}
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

        sharedCache.Provide(sharedCache.Collection1, {1}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1}},
        });
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);

        sharedCache.Provide(sharedCache.Collection2, {10}, ASYNC_QUEUE_COOKIE);
        sharedCache.CheckResults({});
        sharedCache.CheckFetches({});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->FailedRequests->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollections->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->Owners->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PageCollectionOwners->Val(), 1);
    }

    Y_UNIT_TEST(InMemory_Basics) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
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
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {1}},
        });
        sharedCache.Provide(sharedCache.Collection2, {1});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection2, {1}}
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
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
        sharedCache.Request(sharedCache.Sender2, sharedCache.Collection2, {1});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection2, {1}},
        });
        sharedCache.Provide(sharedCache.Collection2, {1});
        sharedCache.CheckResults({
            TFetch{2, sharedCache.Collection2, {1}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1FitInMemory);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3, 4, 5});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 2);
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {2});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {2}}
        });
        sharedCache.Provide(sharedCache.Collection1, {2});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {2}}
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
            TFetch{30, sharedCache.Collection1, {0, 1, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {2}},       // already in cache
            TFetch{0, sharedCache.Collection1, {0, 1, 3}}, // preloaded
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
    }

    Y_UNIT_TEST(InMemory_Enabling_AllRequested) {
        TSharedPageCacheMock sharedCache;
        sharedCache.Collection1 = MakeIntrusiveConst<TPageCollectionMock>(1ul, 4u);
        ui64 collection1TotalSize = 4 * PAGE_TOTAL_SIZE;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3});
        sharedCache.CheckResults({
            TFetch{1, sharedCache.Collection1, {0, 1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender1, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Attach(sharedCache.Sender2, sharedCache.Collection1, ECacheMode::TryKeepInMemory);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1, 2, 3});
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
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1});
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {0, 1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1});
        auto collection1Pages = sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {0, 1}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);

        auto ensurePageInCache = [&](auto pageId) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {pageId});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection2, {pageId}}
            });
            sharedCache.Provide(sharedCache.Collection2, {pageId});
            sharedCache.CheckResults({
                TFetch{fetchNo++, sharedCache.Collection2, {pageId}}
            });

            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {pageId});
            sharedCache.CheckFetches({});
            sharedCache.CheckResults({
                TFetch{fetchNo++, sharedCache.Collection2, {pageId}}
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
            TFetch{0, sharedCache.Collection1, {0, 1}}
        });
        collection1Pages.clear(); // release refs and allow collection#1 pages eviction

        // request next 4 pages from collection#2 to try preempt collection#1 pages 
        for (TPageId pageId : xrange(4, 8)) {
            ensurePageInCache(pageId);
        }

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1});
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
            TFetch{20, sharedCache.Collection1, {0, 1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1}}
        });
        sharedCache.CheckFetches({});

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0, 1});
        sharedCache.CheckFetches({});
        auto collection1Pages = sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {0, 1}}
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
            TFetch{20, sharedCache.Collection2, {0, 1}}
        });
        sharedCache.Provide(sharedCache.Collection2, {0, 1}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection2, {0, 1}}
        });

        // collection#1 pages has reads and prioritized, read collection#2 again to evict their pages
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection2, {0, 1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection2, {2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection2, {2, 3});
        sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection2, {0, 1, 2, 3}}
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
            TFetch{20, sharedCache.Collection2, {2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection2, {2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection2, {2, 3}}
        });

        // all collection#1 pages should be GC'ed and loaded again
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {0});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {0}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0});
        sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {0}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), cacheHits);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), ++cacheMisses);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection2TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 3 * PAGE_TOTAL_SIZE);

        // collection#1 page#1 should be loaded again
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1});
        sharedCache.CheckResults({
            TFetch{fetchNo++, sharedCache.Collection1, {1}}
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
        });
        sharedCache.CheckFetches({});

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 4 * pageSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), 4 * pageSize);

        sharedCache.SetLimit(5 * pageSize);
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {4}}
        });
        sharedCache.Provide(sharedCache.Collection1, {4}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {4}}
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
            TFetch{30, sharedCache.Collection1, {0, 1, 5}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1, 5}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 5}}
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
            TFetch{20, sharedCache.Collection1, {0, 1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {0, 1}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 2);

        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);

        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {4}}
        });
        sharedCache.Provide(sharedCache.Collection1, {4}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {4}}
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
            TFetch{40, sharedCache.Collection1, {0, 1, 2, 3}}
        });

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheHitPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissInMemoryPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->TargetInMemoryBytes->Val(), collection1TotalSize);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveInMemoryBytes->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActiveLimitBytes->Val(), DefaultMemoryLimit);

        sharedCache.Provide(sharedCache.Collection1, {0, 1, 2, 3}, TRY_KEEP_IN_MEMORY_PRELOAD_COOKIE);
        sharedCache.CheckFetches({});
        sharedCache.CheckResults({
            TFetch{0, sharedCache.Collection1, {0, 1, 2, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});

        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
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
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {pageId});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {pageId}}
            });

            sharedCache.Provide(sharedCache.Collection1, {pageId});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {pageId}}
            });
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
    }

    Y_UNIT_TEST(Evict_Passive) {
        TSharedPageCacheMock sharedCache;
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->LoadInFlyPages->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->CacheMissPages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PendingRequests->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->SucceedRequests->Val(), 1);

        for (TPageId pageId : xrange(10, 20)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {pageId});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {pageId}}
            });

            sharedCache.Provide(sharedCache.Collection1, {pageId});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {pageId}}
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

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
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
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {pageId});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {pageId}}
            });

            sharedCache.Provide(sharedCache.Collection1, {pageId});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {pageId}}
            });
        }
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 4);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        // pages #2 and #3 should be still in cache:
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{10, sharedCache.Collection1, {1}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1});
        sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
        });
    }

    Y_UNIT_TEST(IncrementFrequency_Passive) {
        TSharedPageCacheMock sharedCache;
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{30, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3});
        auto results = sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
        });
        sharedCache.Wakeup();

        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->ActivePages->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(sharedCache.Counters->PassivePages->Val(), 0);

        for (TPageId pageId : xrange(10, 20)) {
            sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {pageId});
            sharedCache.CheckFetches({
                TFetch{10, sharedCache.Collection1, {pageId}}
            });

            sharedCache.Provide(sharedCache.Collection1, {pageId});
            sharedCache.CheckResults({
                TFetch{++fetchNo, sharedCache.Collection1, {pageId}}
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
        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3});
        sharedCache.CheckFetches({
            TFetch{20, sharedCache.Collection1, {1, 3}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 3});
        sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3}}
        });
    }

    Y_UNIT_TEST(IncrementalGC) {
        auto config = TSharedPageCacheMock::DefaultConfig();
        config.SetMaxLimitDecreaseStepBytes(PAGE_TOTAL_SIZE);
        TSharedPageCacheMock sharedCache(config);
        ui64 fetchNo = 0;

        sharedCache.Request(sharedCache.Sender1, sharedCache.Collection1, {1, 2, 3, 4});
        sharedCache.CheckFetches({
            TFetch{40, sharedCache.Collection1, {1, 2, 3, 4}}
        });
        sharedCache.Provide(sharedCache.Collection1, {1, 2, 3, 4});
        sharedCache.CheckResults({
            TFetch{++fetchNo, sharedCache.Collection1, {1, 2, 3, 4}}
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
