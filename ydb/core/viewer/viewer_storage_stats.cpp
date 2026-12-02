#include "viewer_storage_stats.h"

namespace NKikimr::NViewer {

void TJsonStorageStats::QueueVDisks() {
    VDisksQueued = true;
    std::unordered_set<TActorId> seen;
    std::unique_ptr<TEvViewer::TEvQueueStorageStats> queue = std::make_unique<TEvViewer::TEvQueueStorageStats>();
    for (const auto& vslot : VSlotsResponse->Record.GetEntries()) {
        const TGroupId groupId = vslot.GetInfo().GetGroupId();
        if (!StorageGroups.contains(groupId)) {
            continue;
        }
        const auto& key = vslot.GetKey();
        const TActorId vdisk = MakeBlobStorageVDiskID(key.GetNodeId(), key.GetPDiskId(), key.GetVSlotId());
        if (seen.insert(vdisk).second) {
            queue->Groups[groupId].push_back(vdisk);
        }
    }
    RemainingVDisks = seen.size();
    if (RemainingVDisks) {
        Send(Viewer->StorageStatsScheduler, queue.release());
    }
}

void TJsonStorageStats::Handle(TEvViewer::TEvStartStorageStatsVDisk::TPtr& ev) {
    const TActorId vdisk = ev->Get()->VDisk;
    const ui64 cookie = ++NextVDiskCookie;
    std::unique_ptr<TEvGetLogoBlobIndexStatRequest> request = std::make_unique<TEvGetLogoBlobIndexStatRequest>();
    request->Record.set_stream(true);
    ActiveVDiskRequests.emplace(cookie, TVDiskRequestInfo{
        .VDiskRequest = MakeRequest<TEvGetLogoBlobIndexStatResponse>(vdisk, request.release(),
            IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession, cookie),
        .GroupId = static_cast<TGroupId>(ev->Cookie),
        .NodeId = vdisk.NodeId(),
    });
}

void TJsonStorageStats::ProcessVDiskBatch(TGroupId groupId, const NKikimrVDisk::LogoBlobIndexStat& stat) {
    for (const auto& tablet : stat.tablets()) {
        TTabletStorageInfo& tabletInfo = TabletStorageInfo[tablet.tablet_id()];
        for (const auto& channel : tablet.channels()) {
            TGroupStorageInfo& totals = tabletInfo.Groups[groupId];
            totals.StorageSize += channel.data_size();
            totals.StorageCount += channel.count();
        }
    }
}

void TJsonStorageStats::Handle(TEvGetLogoBlobIndexStatResponse::TPtr& ev) {
    const ui64 cookie = ev->Cookie;
    auto& record = ev->Get()->Record;
    const ui64 sequence = record.sequence_id();
    auto it = ActiveVDiskRequests.find(cookie);
    if (it == ActiveVDiskRequests.end() || (it->second.StreamActor && it->second.StreamActor != ev->Sender)) {
        if (record.has_more()) {
            Send(ev->Sender, new TEvGetLogoBlobIndexStatResponseAck(sequence, true), 0, cookie);
        }
        return;
    }
    TVDiskRequestInfo& request = it->second;
    if (record.has_more()) {
        request.StreamActor = ev->Sender;
    }
    if (record.status() != NKikimrProto::EReplyStatus_Name(NKikimrProto::OK)) {
        return FailVDiskRequest(cookie, record.status());
    }
    // Older VDisks reply once and leave both streaming fields at zero.
    const bool legacyReply = !record.has_more() && sequence == 0 && request.LastSequence == 0;
    if (!legacyReply) {
        if (sequence != 0 && sequence <= request.LastSequence) {
            return;
        }
        if (sequence != request.LastSequence + 1) {
            return FailVDiskRequest(cookie, "Unexpected VDisk batch sequence");
        }
    }

    ProcessVDiskBatch(request.GroupId, record.stat());
    if (record.has_more()) {
        request.LastSequence = sequence;
        Send(ev->Sender, new TEvGetLogoBlobIndexStatResponseAck(sequence), IEventHandle::FlagTrackDelivery, cookie);
        return;
    }
    request.VDiskRequest.Set(std::move(ev));
    FinishVDiskRequest(cookie);
}

void TJsonStorageStats::FinishVDiskRequest(ui64 cookie) {
    const TGroupId groupId = ActiveVDiskRequests.at(cookie).GroupId;
    ActiveVDiskRequests.erase(cookie);
    --RemainingVDisks;
    Send(Viewer->StorageStatsScheduler, new TEvViewer::TEvStorageStatsVDiskFinished, 0, groupId);
    RequestDone();
}

void TJsonStorageStats::FailVDiskRequest(ui64 cookie, const TString& error) {
    auto it = ActiveVDiskRequests.find(cookie);
    if (it != ActiveVDiskRequests.end()) {
        TVDiskRequestInfo& request = it->second;
        request.VDiskRequest.Error(error);
        if (request.StreamActor) {
            Send(request.StreamActor, new TEvGetLogoBlobIndexStatResponseAck(request.LastSequence, true), 0, cookie);
        }
        AddProblem("data-incomplete");
        FinishVDiskRequest(cookie);
    }
}

void TJsonStorageStats::HandleNodeError(TNodeId nodeId, const TString& error) {
    std::unordered_set<ui64> disconnected;
    for (const auto& [cookie, request] : ActiveVDiskRequests) {
        if (request.NodeId == nodeId) {
            disconnected.insert(cookie);
        }
    }
    // Requests held by the pipe client's throttle have not used the disconnected session.
    for (const TDelayedRequest& delayed : DelayedRequests) {
        if (delayed.Event->Type == TEvGetLogoBlobIndexStatRequest::EventType) {
            disconnected.erase(delayed.Event->Cookie);
        }
    }
    for (const ui64 cookie : disconnected) {
        FailVDiskRequest(cookie, error);
    }
    auto it = TabletStateResponse.find(nodeId);
    if (it != TabletStateResponse.end() && it->second.Error(error)) {
        RequestDone();
    }
}

void TJsonStorageStats::PassAway() {
    if (RemainingVDisks) {
        for (const auto& [cookie, request] : ActiveVDiskRequests) {
            if (request.StreamActor) {
                Send(request.StreamActor, new TEvGetLogoBlobIndexStatResponseAck(request.LastSequence, true), 0, cookie);
            }
        }
        Send(Viewer->StorageStatsScheduler, new TEvViewer::TEvCancelStorageStats);
    }
    TBase::PassAway();
}

} // namespace NKikimr::NViewer
