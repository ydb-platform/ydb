#include "cache.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#include <vector>

namespace NKikimr::NDataShard {
namespace {

using namespace NActors;

class THnswCache : public TActorBootstrapped<THnswCache> {
    struct TEntry {
        // Metadata and immutable storage have independent reservations. Removing
        // the cache entry never releases storage still pinned by a tablet view.
        std::shared_ptr<void> Metadata;
        std::shared_ptr<const THnswIndex> Graph;
        std::shared_ptr<const THnswJournalSnapshot> Journal;
        Ydb::Table::VectorIndexSettings Settings;
        TActorId Owner;
        TMonotonic LastAccess;
        ui64 MemoryBytes = 0;
        ui64 MemoryOwner = 0;
        ui64 OwnerConfirmation = 0;
        ui64 ReclaimableBytes = 0;
        ui32 LocalTid = 0;
        TPathId IndexId;
    };

public:
    void Bootstrap() {
        Counters = AppData()->Counters->GetSubgroup("subsystem", "hnsw_cache");
        Become(&TThis::StateWork);
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

private:
    bool Enabled() const {
        return AppData()->FeatureFlags.GetEnableHnswIndex();
    }

    void UpdateTotals() {
        Tracker->SetReclaimable(ReclaimableBytes);
        Counters->GetCounter("Graphs")->Set(GraphCount);
        Counters->GetCounter("GraphBytesEstimate")->Set(GraphBytes);
        Counters->GetCounter("UsedBytes")->Set(Tracker->GetUsed());
    }

    void SampleReferences() {
        ++ReclaimabilitySample;
        THashMap<TActorId, TVector<TEvHnswCache::TEvCheckReclaimable::TGraph>> checks;
        ui64 references = 0;
        for (auto& [key, entry] : Entries) {
            bool reclaimable = IsUnused(entry);
            if (entry.Graph) {
                references += entry.Graph->GraphUseCount() - 1 + entry.Graph.use_count() - 1;
            }
            if (CanCheckOwner(entry)) {
                checks[entry.Owner].push_back({key, entry.LocalTid, entry.IndexId});
                // Keep the last sample while the owner answers. An unanswered check expires on the next sample.
                reclaimable = entry.OwnerConfirmation && entry.OwnerConfirmation == ReclaimabilitySample - 1;
            }
            UpdateReclaimable(entry, reclaimable);
        }
        for (auto& [owner, graphs] : checks) {
            auto request = MakeHolder<TEvHnswCache::TEvCheckReclaimable>();
            request->Sample = ReclaimabilitySample;
            request->Graphs = std::move(graphs);
            Send(owner, request.Release());
        }
        Counters->GetCounter("GraphReferences")->Set(references);
    }

    void UpdateReclaimable(TEntry& entry, bool reclaimable) {
        const ui64 bytes = reclaimable ? entry.MemoryBytes : 0;
        ReclaimableBytes = ReclaimableBytes - entry.ReclaimableBytes + bytes;
        entry.ReclaimableBytes = bytes;
    }

    void EraseEntry(THashMap<TString, TEntry>::iterator it) {
        auto& entry = it->second;
        UpdateReclaimable(entry, false);
        if (entry.Graph) {
            --GraphCount;
            GraphBytes -= entry.MemoryBytes;
        }
        Clients.at(entry.Owner).erase(it->first);
        Entries.erase(it);
    }

    void Handle(TEvHnswCache::TEvRegister::TPtr& ev) {
        auto response = MakeHolder<TEvHnswCache::TEvRegistered>();
        if (Enabled()) {
            Clients.try_emplace(ev->Sender);
            response->Tracker = Tracker;
            if (!Registered) {
                Registered = true;
                Send(NMemory::MakeMemoryControllerId(),
                    new NMemory::TEvConsumerRegister(NMemory::EMemoryConsumerKind::SharedCache, true),
                    IEventHandle::FlagTrackDelivery);
            }
        }
        Send(ev->Sender, response.Release());
        if (Enabled() && Tracker->HasLimit()) {
            Send(ev->Sender, new NMemory::TEvConsumerLimit(Tracker->GetLimit()));
        }
    }

    void Handle(TEvHnswCache::TEvUnregister::TPtr& ev) {
        if (auto client = Clients.find(ev->Sender); client != Clients.end()) {
            while (!client->second.empty()) {
                EraseEntry(Entries.find(*client->second.begin()));
            }
            Clients.erase(client);
            UpdateTotals();
        }
    }

    void Handle(NMemory::TEvConsumerRegistered::TPtr& ev) {
        Tracker->SetConsumer(std::move(ev->Get()->Consumer));
    }

    static bool IsUnused(const TEntry& entry) {
        return (!entry.Graph || (entry.Graph->GraphUseCount() == 1 && entry.Graph.use_count() == 1))
            && (!entry.Journal || entry.Journal.use_count() == 1);
    }

    static bool CanCheckOwner(const TEntry& entry) {
        // The tablet view can itself be shared by readers. Only the tablet can check those references.
        return entry.MemoryOwner && entry.Graph && entry.Graph.use_count() == 1
            && entry.Graph->GraphUseCount() == 2;
    }

    void Handle(TEvHnswCache::TEvReclaimableChecked::TPtr& ev) {
        const auto& reply = *ev->Get();
        if (reply.Sample != ReclaimabilitySample) {
            return;
        }
        for (const auto& graph : reply.Graphs) {
            if (auto* entry = Entries.FindPtr(graph.Key); entry && entry->Owner == ev->Sender) {
                const bool confirmed = graph.Reclaimable && CanCheckOwner(*entry);
                entry->OwnerConfirmation = confirmed ? reply.Sample : 0;
                UpdateReclaimable(*entry, confirmed || IsUnused(*entry));
            }
        }
        Tracker->SetReclaimable(ReclaimableBytes);
    }

    void Handle(NMemory::TEvConsumerLimit::TPtr& ev) {
        Tracker->SetLimit(ev->Get()->LimitBytes);
        if (Tracker->GetUsed() > Tracker->GetLimit()) {
            // Keep live generations discoverable while their owner still
            // advertises them. Clients invalidate private views and forget the
            // publication if pressure persists; borrowed storage stays charged.
            for (auto it = Entries.begin(); it != Entries.end();) {
                if (IsUnused(it->second)) {
                    EraseEntry(it++);
                } else {
                    ++it;
                }
            }
        }
        for (const auto& [client, _] : Clients) {
            Send(client, new NMemory::TEvConsumerLimit(Tracker->GetLimit()));
        }
        UpdateTotals();
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == NMemory::TEvConsumerRegister::EventType) {
            Tracker->SetLimit(0);
            for (const auto& [client, _] : Clients) {
                Send(client, new NMemory::TEvConsumerLimit(0));
            }
        }
    }

    void Handle(TEvHnswCache::TEvPublish::TPtr& ev) {
        auto& message = *ev->Get();
        if (!Enabled() || !Clients.contains(ev->Sender) || message.Key.empty()
                || bool(message.Graph) == bool(message.Journal)
                || (message.Graph && !message.Graph->HasGraphReservation())
                || (message.Journal && !message.Journal->Reservation)) {
            return;
        }
        if (auto it = Entries.find(message.Key); it != Entries.end()) {
            if (it->second.Owner != ev->Sender
                    || it->second.Graph != message.Graph || it->second.Journal != message.Journal
                    || !AreHnswIndexSettingsCompatible(it->second.Settings, message.Settings)) {
                Counters->GetCounter("PublishErrors", true)->Inc();
                return;
            }
            it->second.LastAccess = TActivationContext::Monotonic();
            return;
        }
        auto metadata = TryReserveHnswMemory(Tracker, 256 + 2 * message.Key.size(), message.MemoryOwner, false);
        if (!metadata) {
            Counters->GetCounter("AdmissionErrors", true)->Inc();
            return;
        }
        TEntry entry;
        entry.Metadata = std::move(metadata);
        entry.Owner = ev->Sender;
        entry.LastAccess = TActivationContext::Monotonic();
        entry.MemoryOwner = message.MemoryOwner;
        entry.LocalTid = message.LocalTid;
        entry.IndexId = message.IndexId;
        entry.Settings = std::move(message.Settings);
        entry.Graph = std::move(message.Graph);
        entry.Journal = std::move(message.Journal);
        entry.MemoryBytes = entry.Graph ? entry.Graph->EstimatedMemoryBytes() : 0;
        if (entry.Journal) {
            for (const auto& change : entry.Journal->Changes) {
                entry.MemoryBytes += THnswIndexChanges::EstimateBytes(change.Key,
                    change.Vector ? change.Vector->size() : 0);
            }
        }
        if (entry.Graph) {
            ++GraphCount;
            GraphBytes += entry.MemoryBytes;
        }
        Clients.at(entry.Owner).insert(message.Key);
        Entries.emplace(std::move(message.Key), std::move(entry));
        UpdateTotals();
    }

    void Handle(TEvHnswCache::TEvAcquire::TPtr& ev) {
        const auto& request = *ev->Get();
        auto response = MakeHolder<TEvHnswCache::TEvAcquired>();
        response->Key = request.Key;
        response->RequestId = request.RequestId;
        auto it = Entries.find(request.Key);
        if (!Enabled()) {
            response->Error = "HNSW index support is disabled (EnableHnswIndex)";
        } else if (!Clients.contains(ev->Sender)) {
            response->Error = "Unregistered HNSW cache client";
        } else if (it == Entries.end()) {
            response->Error = "HNSW generation is no longer available";
        } else if (bool(it->second.Journal) != request.Journal
                || (!request.Journal && !AreHnswIndexSettingsCompatible(it->second.Settings, request.Settings))) {
            response->Error = "Incompatible HNSW cache generation";
        } else {
            auto& entry = it->second;
            entry.LastAccess = TActivationContext::Monotonic();
            entry.OwnerConfirmation = 0;
            if (entry.ReclaimableBytes) {
                UpdateReclaimable(entry, false);
                Tracker->SetReclaimable(ReclaimableBytes);
            }
            response->Graph = entry.Graph;
            response->Journal = entry.Journal;
            Counters->GetCounter("SharedAcquires", true)->Inc();
        }
        if (!response->Error.empty()) {
            Counters->GetCounter("AcquireErrors", true)->Inc();
        }
        Send(ev->Sender, response.Release());
    }

    void Handle(TEvHnswCache::TEvForget::TPtr& ev) {
        const auto it = Entries.find(ev->Get()->Key);
        if (it != Entries.end() && it->second.Owner == ev->Sender) {
            EraseEntry(it);
            UpdateTotals();
        }
    }

    void Handle(TEvHnswCache::TEvBorrowedLeaderGraph::TPtr& ev) {
        auto reply = ev->Release();
        if (!Enabled() || reply->Follower.NodeId() != SelfId().NodeId()) {
            return;
        }
        auto* entry = Entries.FindPtr(reply->GraphKey);
        const auto follower = reply->Follower;
        if (!Clients.contains(follower) || !entry || entry->Owner != ev->Sender || !entry->Graph) {
            return;
        }
        entry->LastAccess = TActivationContext::Monotonic();
        reply->Graph = entry->Graph;
        Counters->GetCounter("SharedAcquires", true)->Inc();
        Send(follower, reply.Release());
    }

    void HandleWakeup() {
        const auto now = TActivationContext::Monotonic();
        const bool enabled = Enabled();
        ui64 deficit = enabled ? Tracker->GetAdmissionDeficit() : 0;
        std::vector<decltype(Entries.begin())> candidates;
        for (auto it = Entries.begin(); it != Entries.end();) {
            auto& entry = it->second;
            const bool unused = IsUnused(entry);
            if (!enabled || (unused && now - entry.LastAccess > TDuration::Minutes(5))) {
                EraseEntry(it++);
                continue;
            }
            if (entry.Graph) {
                const auto bytes = entry.Graph->EstimatedMemoryBytes();
                GraphBytes = GraphBytes - entry.MemoryBytes + bytes;
                entry.MemoryBytes = bytes;
            }
            // A tablet's private view adds one graph reference even when idle.
            if (deficit && (unused || CanCheckOwner(entry))) {
                candidates.push_back(it);
            }
            ++it;
        }
        Sort(candidates, [](const auto& a, const auto& b) {
            return a->second.LastAccess < b->second.LastAccess;
        });
        for (auto it : candidates) {
            if (!deficit) {
                break;
            }
            auto& entry = it->second;
            deficit -= Min(deficit, entry.MemoryBytes);
            if (IsUnused(entry)) {
                EraseEntry(it);
            } else {
                // Rotate candidates if the owner has active readers or a build.
                entry.LastAccess = now;
                Send(entry.Owner, new TEvHnswCache::TEvEvictIdleGraph(it->first, entry.LocalTid, entry.IndexId));
            }
        }
        SampleReferences();
        UpdateTotals();
        Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

    void PassAway() override {
        Entries.clear();
        Tracker->SetReclaimable(0);
        if (Registered) {
            Send(NMemory::MakeMemoryControllerId(),
                new NMemory::TEvConsumerUnregister(NMemory::EMemoryConsumerKind::SharedCache, true));
        }
        TActorBootstrapped::PassAway();
    }

    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvHnswCache::TEvRegister, Handle);
            hFunc(TEvHnswCache::TEvUnregister, Handle);
            hFunc(TEvHnswCache::TEvPublish, Handle);
            hFunc(TEvHnswCache::TEvAcquire, Handle);
            hFunc(TEvHnswCache::TEvForget, Handle);
            hFunc(TEvHnswCache::TEvReclaimableChecked, Handle);
            hFunc(TEvHnswCache::TEvBorrowedLeaderGraph, Handle);
            hFunc(NMemory::TEvConsumerRegistered, Handle);
            hFunc(NMemory::TEvConsumerLimit, Handle);
            hFunc(TEvents::TEvUndelivered, Handle);
            cFunc(TEvents::TEvWakeup::EventType, HandleWakeup);
            cFunc(TEvents::TEvPoison::EventType, PassAway);
        }
    }

    ::NMonitoring::TDynamicCounterPtr Counters;
    bool Registered = false;
    std::shared_ptr<THnswCacheMemoryTracker> Tracker = std::make_shared<THnswCacheMemoryTracker>(true);
    THashMap<TActorId, THashSet<TString>> Clients;
    ui64 GraphCount = 0;
    ui64 GraphBytes = 0;
    ui64 ReclaimabilitySample = 0;
    ui64 ReclaimableBytes = 0;
    THashMap<TString, TEntry> Entries;
};

} // namespace

NActors::TActorId MakeHnswCacheId(ui32 nodeId) {
    return NActors::TActorId(nodeId, TStringBuf("hnswcache"));
}

NActors::IActor* CreateHnswCache() {
    return new THnswCache;
}

} // namespace NKikimr::NDataShard
