#include "flat_executor_bootlogic.h"
#include "flat_boot_env.h"
#include "flat_boot_blobs.h"
#include "flat_boot_back.h"
#include "flat_boot_stages.h"
#include "flat_exec_commit_mgr.h"
#include "flat_bio_actor.h"
#include "flat_bio_events.h"
#include "flat_sausage_chop.h"
#include "logic_snap_waste.h"
#include "logic_snap_main.h"
#include "util_fmt_logger.h"
#include "util_fmt_basic.h"
#include "shared_sausagecache.h"
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/util/pb.h>
#include <ydb/library/actors/core/monotonic_provider.h>


namespace NKikimr {
namespace NTabletFlatExecutor {

NBoot::TLoadBlobs::TLoadBlobs(IStep *owner, NPageCollection::TLargeGlobId largeGlobId, ui64 cookie)
    : IStep(owner, NBoot::EStep::Blobs)
    , Cookie(cookie)
    , LargeGlobId(largeGlobId)
    , State(LargeGlobId)
{
    Logic->LoadEntry(this);
}

TExecutorBootLogic::TExecutorBootLogic(
    IOps* ops,
    IExecutorPageCache& pageCache,
    const TActorId& self,
    ui64 bootAttempt,
    ui64& lastPartLoadCookie,
    TTabletStorageInfo* info,
    ui64 maxBytesInFly)
    : Ops(ops)
    , PageCache(pageCache)
    , SelfId(self)
    , BootAttempt(bootAttempt)
    , LastPartLoadCookie(lastPartLoadCookie)
    , Info(info)
    , GroupResolveCachedChannel(Max<ui32>())
    , GroupResolveCachedGeneration(Max<ui32>())
    , GroupResolveCachedGroup(Max<ui32>())
{
    LoadBlobQueue.Config.MaxBytesInFly = maxBytesInFly;
}

TExecutorBootLogic::~TExecutorBootLogic()
{
    PageCacheWaiter.Drop();
    CancelMetadataLoads();
    LoadBlobQueue.Clear();

    Loads.clear();
    EntriesToLoad.clear();

    Steps->Execute(); /* should flush all jobs in internal queue */

    // FIXME: we shouldn't do anything in the destructor
    Y_ABORT_UNLESS(Steps->Alone(), "Bootlogic is still has pending IStep()s");
}

void TExecutorBootLogic::Describe(IOutputStream &out) const
{
    return Steps->Describe(out);
}

TExecutorBootLogic::EOpResult TExecutorBootLogic::ReceiveFollowerBoot(
        TEvTablet::TEvFBoot::TPtr &ev,
        TExecutorCaches &&caches)
{
    TEvTablet::TEvFBoot *msg = ev->Get();
    PrepareEnv(true, msg->Generation, std::move(caches));

    if (msg->DependencyGraph) {
        Steps->Spawn<NBoot::TStages>(std::move(msg->DependencyGraph), nullptr);
    } else {
        auto *update = msg->Update.Get();
        Y_ENSURE(update->IsSnapshot);
        Y_ENSURE(!update->NeedFollowerGcAck);

        if (auto logl = Steps->Logger()->Log(ELnLev::Debug))
            logl
            << NFmt::Do(State()) << " start follower from log"
            << " snapshot " << State().Generation << ":" << update->Step;

        TString body;
        TVector<TLogoBlobID> logo;
        logo.reserve(update->References.size());

        for (const auto &blob : update->References) {
            logo.emplace_back(blob.first);
            body.append(blob.second);
        }

        const auto span = NPageCollection::TGroupBlobsByCookie(logo).Do();
        const auto largeGlobId = NPageCollection::TGroupBlobsByCookie::ToLargeGlobId(span, GetBSGroupFor(logo[0]));

        Y_ENSURE(span.size() == update->References.size());
        Y_ENSURE(TCookie(logo[0].Cookie()).Type() == TCookie::EType::Log);
        Y_ENSURE(largeGlobId, "Cannot make TLargeGlobId for snapshot");

        Steps->Spawn<NBoot::TStages>(nullptr, new NBoot::TBody{ largeGlobId, std::move(body) });
    }

    Steps->Execute();

    return CheckCompletion();
}

TExecutorBootLogic::EOpResult TExecutorBootLogic::ReceiveBoot(
        TEvTablet::TEvBoot::TPtr &ev,
        TExecutorCaches &&caches)
{
    TEvTablet::TEvBoot *msg = ev->Get();
    PrepareEnv(false, msg->Generation, std::move(caches));

    if (msg->DependencyGraph) {
        StartLeaseWaiter(BootTimestamp, *msg->DependencyGraph);

        for (const auto &entry : msg->DependencyGraph->Entries) {
            for (const auto &blobId : entry.References) {
                SeenBlob(blobId);
            }
            for (const auto &blobId : entry.GcDiscovered) {
                SeenBlob(blobId);
            }
            for (const auto &blobId : entry.GcLeft) {
                SeenBlob(blobId);
            }
        }
    }

    Steps->Spawn<NBoot::TStages>(std::move(msg->DependencyGraph), nullptr);
    Steps->Execute();

    return CheckCompletion();
}

void TExecutorBootLogic::PrepareEnv(bool follower, ui32 gen, TExecutorCaches caches)
{
    BootTimestamp = AppData()->MonotonicTimeProvider->Now();

    auto *sys = TActivationContext::ActorSystem();
    auto *logger = new NUtil::TLogger(sys, NKikimrServices::TABLET_FLATBOOT);

    LoadBlobQueue.Config.TabletID = Info->TabletID;
    LoadBlobQueue.Config.Generation = gen;
    LoadBlobQueue.Config.Follower = follower;
    LoadBlobQueue.Config.NoDataCounter = GetServiceCounters(AppData()->Counters, "tablets")->GetCounter("alerts_boot_nodata", true);

    State_ = new NBoot::TBack(follower, Info->TabletID, gen);
    State().Scheme = new NTable::TScheme;
    State().PageCollections = std::move(caches.PageCollections);
    State().TxStatusCaches = std::move(caches.TxStatusCaches);

    Steps = new NBoot::TRoot(this, State_.Get(), logger);

    Result_ = new NBoot::TResult;

    if (follower) {
        /* Required for TLargeGlobId-less TPart data (Evolution < 12) */

        Result().Loans = new TExecutorBorrowLogic(nullptr);
    } else {
        auto &steppedCookieAllocatorFactory = *(State().SteppedCookieAllocatorFactory = new NBoot::TSteppedCookieAllocatorFactory(*Info, gen));

        State().Waste = new NSnap::TWaste(gen);
        Result().GcLogic = new TExecutorGCLogic(Info, steppedCookieAllocatorFactory.Sys(TCookie::EIdx::GCExt), AppData()->FeatureFlags);
        Result().Alter = new TLogicAlter(steppedCookieAllocatorFactory.Sys(TCookie::EIdx::Alter));
        Result().Loans = new TExecutorBorrowLogic(steppedCookieAllocatorFactory.Sys(TCookie::EIdx::Loan));
        Result().Comp = new TCompactionLogicState();

        /* The rest of ... are produced on TStages::FinalizeLogicObjects() */
    }
}

void TExecutorBootLogic::WaitForPageCache(NBoot::TStages* step) {
    auto request = PageCache.Protocol().MakeReadyRequest();
    if (!request) {
        step->HandlePageCacheReady();
        return;
    }
    if (MetadataCancelled) {
        return;
    }
    Y_ENSURE(!PageCacheWaiter, "Page-cache readiness is already pending");
    PageCacheWaiter = step;
    Ops->Send(NSharedCache::MakeSharedPageCacheId(), request.Release(), 0, BootAttempt);
}

void TExecutorBootLogic::LoadEntry(TIntrusivePtr<NBoot::TLoadBlobs> entry) {
    if (auto logl = Steps->Logger()->Log(ELnLev::Debug)) {
        logl
            << NFmt::Do(State()) << " Loading " << NFmt::Do(entry->LargeGlobId);
    }

    Y_ENSURE(entry->LargeGlobId, "Support loads only of valid TLargeGlobId units");
    Y_ENSURE(entry->Blobs(), "Valid TLargeGlobId unit hasn't been expanded to blobs");

    const ui32 group = entry->LargeGlobId.Group;

    Y_ENSURE(group != NPageCollection::TLargeGlobId::InvalidGroup, "Got TLargeGlobId without BS group");

    for (const auto &blobId : entry->Blobs()) {
        EntriesToLoad[blobId] = entry;
        LoadBlobQueue.Enqueue(blobId, group, this);
        SeenBlob(blobId);
    }
}

bool TExecutorBootLogic::LoadMetadata(NBoot::IStep* step, ui32 slot, const NPageCollection::TLargeGlobId& descriptor,
    const void* request, THolder<NActors::IEventBase> event)
{
    if (MetadataCancelled) {
        return false;
    }
    Y_ENSURE(MetadataLoads.emplace(request, TMetadataLoad{ TIntrusivePtr<NBoot::IStep>(step), slot }).second);
    TVector<TLogoBlobID> blobs;
    descriptor.MaterializeTo(blobs);
    for (const auto& blob : blobs) {
        SeenBlob(blob);
    }
    Ops->Send(NSharedCache::MakeSharedPageCacheId(), event.Release(), 0, BootAttempt);
    return true;
}

void TExecutorBootLogic::UpdateMetadata(THolder<NActors::IEventBase> event)
{
    Ops->Send(NSharedCache::MakeSharedPageCacheId(), event.Release());
}

void TExecutorBootLogic::CancelMetadataLoads() noexcept {
    MetadataCancelled = true;
    decltype(MetadataLoads) loads;
    loads.swap(MetadataLoads);
    for (const auto& [_, load] : loads) {
        load.Step->CancelMetadata();
    }
}

NBoot::TSpawned TExecutorBootLogic::LoadPages(
    NBoot::IStep *step, NTable::TLoader& loader, NTable::TLoader::TFetch&& fetch) {
    const ui64 cookie = ++LastPartLoadCookie;
    Y_ENSURE(Loads.emplace(cookie, step).second);

    if (fetch.MetadataCollections.empty()) {
        SeenBlob(fetch.PageCollection->Label());
    } else {
        for (const auto& collection : fetch.MetadataCollections) {
            SeenBlob(collection->Label());
            PageCache.TrackPendingMetadata(collection->Label());
        }
    }
    Ops->Send(
        NSharedCache::MakeSharedPageCacheId(),
        loader.MakeRequest(NBlockIO::EPriority::Fast, std::move(fetch), cookie).Release(),
        0, (ui64)ERequestTypeCookie::BootLogic);

    return NBoot::TSpawned(true);
}

ui32 TExecutorBootLogic::GetBSGroupFor(const TLogoBlobID &logo) const {
    auto *info = (logo.TabletID() == Info->TabletID) ? Info.Get() : Result().Loans->StorageInfoFor(logo);
    return info->GroupFor(logo.Channel(), logo.Generation());
}

ui32 TExecutorBootLogic::GetBSGroupID(ui32 channel, ui32 generation) {
    if (generation != GroupResolveCachedGeneration || channel != GroupResolveCachedChannel) {
        GroupResolveCachedChannel = channel;
        GroupResolveCachedGeneration = generation;
        GroupResolveCachedGroup = Info->GroupFor(channel, generation);
    }

    return GroupResolveCachedGroup;
}

TExecutorBootLogic::EOpResult TExecutorBootLogic::CheckCompletion()
{
    if (LoadBlobQueue.SendRequests(SelfId))
        return OpResultContinue;

    Y_ENSURE(EntriesToLoad.empty());

    if (Steps && !Steps->Alone())
        return OpResultContinue;

    if (Loads)
        return OpResultContinue;

    if (LeaseWaiter)
        return OpResultContinue;

    if (State().Follower || Restored) {
        if (auto logl = Steps->Logger()->Log(ELnLev::Info)) {
            auto spent = AppData()->MonotonicTimeProvider->Now() - BootTimestamp;

            logl
                << NFmt::Do(State()) << " booting completed"
                << ", took " << NFmt::TDelay(spent);
        }

        return OpResultComplete;
    }

    return OpResultContinue;
}

TExecutorBootLogic::EOpResult TExecutorBootLogic::ReceiveRestored(TEvTablet::TEvRestored::TPtr &ev) {
    Y_UNUSED(ev);
    Restored = true;
    return CheckCompletion();
}

void TExecutorBootLogic::OnBlobLoaded(const TLogoBlobID& id, TString body, uintptr_t cookie) {
    Y_UNUSED(cookie);

    auto it = EntriesToLoad.find(id);

    Y_ENSURE(it != EntriesToLoad.end(),
        "OnBlobLoaded with unexpected blob id " << id);

    auto entry = std::move(it->second);

    EntriesToLoad.erase(it);

    entry->Feed(id, std::move(body));
    entry.Reset();

    Steps->Execute();
}

void TExecutorBootLogic::SeenBlob(const TLogoBlobID& id) {
    if (Result().GcLogic) {
        Result().GcLogic->HistoryCutter.SeenBlob(id);
    }
}

TExecutorBootLogic::EOpResult TExecutorBootLogic::Receive(::NActors::IEventHandle &ev)
{
    if (PageCache.Protocol().EventKind(ev.GetTypeRewrite()) == EPageCacheEvent::Ready) {
        if (MetadataCancelled || ev.Cookie != BootAttempt || !PageCacheWaiter) {
            return OpResultUnhandled;
        }
        PageCacheWaiter.Get()->HandlePageCacheReady();
        PageCacheWaiter.Drop();
        Steps->Execute();
    } else if (auto *msg = ev.CastAsLocal<TEvBlobStorage::TEvGetResult>()) {
        if (!LoadBlobQueue.ProcessResult(msg))
            return OpResultBroken;

    } else if (TPageCacheMetadataResult metadata; PageCache.Protocol().ReadMetadataResult(ev, metadata)) {
        if (MetadataCancelled || ev.Cookie != BootAttempt) {
            return OpResultUnhandled;
        }
        const auto it = MetadataLoads.find(metadata.Request);
        if (it == MetadataLoads.end()) {
            return OpResultUnhandled;
        }
        auto load = std::move(it->second);
        MetadataLoads.erase(it);
        try {
            if (load.Step->HandleMetadata(load.Slot, metadata, *ev.GetBase()) == NTable::EMetadataLoadResult::Error) {
                if (metadata.Status == NKikimrProto::NODATA) {
                    GetServiceCounters(AppData()->Counters, "tablets")->GetCounter("alerts_boot_nodata", true)->Inc();
                }
                load.Step->CancelMetadata();
                CancelMetadataLoads();
                return OpResultBroken;
            }
        } catch (...) {
            load.Step->CancelMetadata();
            CancelMetadataLoads();
            throw;
        }
        load.Step.Drop();
        Steps->Execute();
    } else if (PageCache.Protocol().EventKind(ev.GetTypeRewrite()) == EPageCacheEvent::Result) {
        if (ERequestTypeCookie(ev.Cookie) != ERequestTypeCookie::BootLogic)
            return OpResultUnhandled;

        auto& event = *ev.GetBase();
        const auto msg = PageCache.Protocol().ReadResult(event);
        auto it = Loads.find(msg.Cookie);
        if (it == Loads.end()) // could receive outdated results
            return OpResultUnhandled;

        // Remove step from loads first (so HandleBio may request more pages)
        auto step = std::move(it->second);
        Loads.erase(it);

        if (msg.Status == NKikimrProto::NODATA) {
            GetServiceCounters(AppData()->Counters, "tablets")->GetCounter("alerts_boot_nodata", true)->Inc();
        }

        if (!step->HandleBio(msg, event))
            return OpResultBroken;

        step.Drop();
        Steps->Execute();
    } else if (ev.CastAsLocal<TEvTablet::TEvLeaseDropped>()) {
        if (LeaseWaiter != ev.Sender) {
            return OpResultUnhandled;
        }

        LeaseWaiter = { };
    } else {
        return OpResultUnhandled;
    }

    return CheckCompletion();
}

TAutoPtr<NBoot::TResult> TExecutorBootLogic::ExtractState() {
    Y_ENSURE(Result_->Database, "Looks like booting hasn't been done");
    if (Result_->GcLogic && Result_->GcLogic->IsCutHistoryEnabled()) {
        for (const auto& [tableId, table] : Result_->Database->GetScheme().Tables) {
            for (const auto& part : Result_->Database->GetTableParts(tableId)) {
                if (!part) {
                    continue;
                }
                if (part->Blobs) {
                    for (const auto& glob : **(part->Blobs)) {
                        SeenBlob(glob.Logo);
                    }
                }
                if (const auto* partStore = part.As<const NTable::TPartStore>()) {
                    for (ui32 slot : xrange(partStore->GetPageCollectionCount())) {
                        const auto* collection = partStore->GetPageCollection(slot);
                        SeenBlob(collection->Label());
                        // Payload blobs share a channel and generation, but the label may be on another channel.
                        if (collection->BackingSize()) {
                            SeenBlob(collection->Glob(0).Logo);
                        }
                    }
                }
            }
            if (!Result_->Database->GetTableColdParts(tableId).empty()) {
                for (const auto& [_, room] : table.Rooms) {
                    Result().GcLogic->HistoryCutter.BecomeUncertain(room.Main);
                    for (auto channel : room.Blobs) {
                        Result().GcLogic->HistoryCutter.BecomeUncertain(channel);
                    }
                    Result().GcLogic->HistoryCutter.BecomeUncertain(room.Outer);
                }
            }
        }
    }
    return Result_;
}

void TExecutorBootLogic::Cancel() {
    PageCacheWaiter.Drop();
    CancelMetadataLoads();
    if (LeaseWaiter) {
        Ops->Send(LeaseWaiter, new TEvents::TEvPoison);
    }
}

void TExecutorBootLogic::FollowersSyncComplete() {
    Y_ENSURE(Result_);
    Y_ENSURE(Result().GcLogic);
    Result().GcLogic->FollowersSyncComplete(true);
}

TExecutorCaches TExecutorBootLogic::DetachCaches() {
    if (Result_) {
        PageCache.MergeForRestart(State().PageCollections, Result().PageCollections.Get());
    }
    return TExecutorCaches{
        .PageCollections = std::move(State().PageCollections),
        .TxStatusCaches = std::move(State().TxStatusCaches),
    };
}

}}

