#include "viewer.h"

#include <ydb/core/base/appdata.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

#include <deque>
#include <list>
#include <unordered_map>

namespace NKikimr::NViewer {
namespace {

class TStorageStatsScheduler : public TActorBootstrapped<TStorageStatsScheduler> {
    struct TJob {
        TActorId Requester;
        std::vector<TActorId> VDisks;
    };

    struct TGroup {
        std::list<TJob> Jobs;
        TActorId ActiveRequester;
    };

    std::unordered_map<ui32, TGroup> Groups;
    // A group leaves this queue while its VDisk is being scanned.
    std::deque<ui32> ReadyGroups;
    size_t StreamsInFlight = 0;

    void Dispatch() {
        const TIntrusivePtr<TControl> control = AppData()->Icb->ViewerControls.StorageStatsMaxStreamsInFlight.AtomicLoad();
        size_t limit = 16;
        if (control) {
            limit = static_cast<size_t>(control->Get());
        }
        while (StreamsInFlight < limit && !ReadyGroups.empty()) {
            const ui32 groupId = ReadyGroups.front();
            ReadyGroups.pop_front();
            auto it = Groups.find(groupId);
            TGroup& group = it->second;
            if (group.Jobs.empty()) {
                Groups.erase(it);
                continue;
            }
            TJob& job = group.Jobs.front();
            const TActorId vdisk = job.VDisks.back();
            job.VDisks.pop_back();
            group.ActiveRequester = job.Requester;
            const bool lastForRequester = job.VDisks.empty();
            if (lastForRequester) {
                group.Jobs.pop_front();
            } else {
                group.Jobs.splice(group.Jobs.end(), group.Jobs, group.Jobs.begin());
            }
            ++StreamsInFlight;
            Send(group.ActiveRequester, new TEvViewer::TEvStartStorageStatsVDisk(vdisk, lastForRequester), 0, groupId);
        }
    }

    void Handle(TEvViewer::TEvQueueStorageStats::TPtr& ev) {
        const ui32 groupId = static_cast<ui32>(ev->Cookie);
        auto [it, inserted] = Groups.try_emplace(groupId);
        if (inserted) {
            ReadyGroups.push_back(groupId);
        }
        it->second.Jobs.push_back({ev->Sender, std::move(ev->Get()->VDisks)});
        Dispatch();
    }

    void Release(ui32 groupId, TGroup& group) {
        group.ActiveRequester = {};
        --StreamsInFlight;
        ReadyGroups.push_back(groupId);
    }

    void Handle(TEvViewer::TEvStorageStatsVDiskFinished::TPtr& ev) {
        const ui32 groupId = static_cast<ui32>(ev->Cookie);
        auto it = Groups.find(groupId);
        if (it != Groups.end() && it->second.ActiveRequester == ev->Sender) {
            Release(groupId, it->second);
            Dispatch();
        }
    }

    void Handle(TEvViewer::TEvCancelStorageStats::TPtr& ev) {
        for (auto& [groupId, group] : Groups) {
            std::erase_if(group.Jobs, [&](const TJob& job) { return job.Requester == ev->Sender; });
            if (group.ActiveRequester == ev->Sender) {
                Release(groupId, group);
            }
        }
        Dispatch();
    }

    STRICT_STFUNC(StateWork, {
        hFunc(TEvViewer::TEvQueueStorageStats, Handle);
        hFunc(TEvViewer::TEvStorageStatsVDiskFinished, Handle);
        hFunc(TEvViewer::TEvCancelStorageStats, Handle);
        cFunc(TEvents::TEvPoisonPill::EventType, PassAway);
    })

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::VIEWER_HANDLER;
    }

    void Bootstrap() {
        Become(&TStorageStatsScheduler::StateWork);
    }
};

} // namespace

TEvViewer::TEvStartStorageStatsVDisk::TEvStartStorageStatsVDisk(TActorId vdisk, bool lastForRequester)
    : VDisk(vdisk)
    , LastForRequester(lastForRequester)
{}

IActor* CreateStorageStatsScheduler() {
    return new TStorageStatsScheduler;
}

} // namespace NKikimr::NViewer
