#include "viewer_storage_stats.h"

namespace NKikimr::NViewer {

void TJsonStorageStats::QueueVDisks() {
    VDisksQueued = true;
    std::unordered_set<TActorId> seen;
    std::unordered_map<TGroupId, std::vector<TActorId>> groups;
    for (const auto& vslot : VSlotsResponse->Record.GetEntries()) {
        const TGroupId groupId = vslot.GetInfo().GetGroupId();
        if (!StorageGroups.contains(groupId)) {
            continue;
        }
        const auto& key = vslot.GetKey();
        const TActorId vdisk = MakeBlobStorageVDiskID(key.GetNodeId(), key.GetPDiskId(), key.GetVSlotId());
        if (seen.insert(vdisk).second) {
            groups[groupId].push_back(vdisk);
        }
    }
    // Reserve one pipe-client slot per group before asking for a shared permit.
    // The group's VDisks run sequentially and share that slot until the last reply.
    for (auto& [groupId, vdisks] : groups) {
        std::unique_ptr<TEvViewer::TEvQueueStorageStats> queue = std::make_unique<TEvViewer::TEvQueueStorageStats>();
        queue->VDisks = std::move(vdisks);
        SendRequest(Viewer->StorageStatsScheduler, queue.release(), IEventHandle::FlagTrackDelivery, groupId);
    }
}

void TJsonStorageStats::Handle(TEvViewer::TEvStartStorageStatsVDisk::TPtr& ev) {
    const TActorId vdisk = ev->Get()->VDisk;
    const ui64 cookie = ++NextVDiskCookie;
    std::unique_ptr<TEvGetLogoBlobIndexStatRequest> request = std::make_unique<TEvGetLogoBlobIndexStatRequest>();
    request->Record.set_stream(true);
    TRequestResponse<TEvGetLogoBlobIndexStatResponse> response(
        Span.CreateChild(TComponentTracingLevels::THttp::Detailed, TypeName(*request)));
    Send(vdisk, request.release(), IEventHandle::FlagTrackDelivery | IEventHandle::FlagSubscribeOnSession, cookie, response.Span.GetTraceId());
    SubscriptionNodeIds.push_back(vdisk.NodeId());
    ActiveVDiskRequests.emplace(cookie, TVDiskRequestInfo{
        .VDiskRequest = std::move(response),
        .GroupId = static_cast<TGroupId>(ev->Cookie),
        .NodeId = vdisk.NodeId(),
        .LastForRequester = ev->Get()->LastForRequester,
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
    auto it = ActiveVDiskRequests.find(cookie);
    Send(Viewer->StorageStatsScheduler, new TEvViewer::TEvStorageStatsVDiskFinished, 0, it->second.GroupId);
    const bool lastForRequester = it->second.LastForRequester;
    ActiveVDiskRequests.erase(it);
    if (lastForRequester) {
        RequestDone();
    }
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
    std::vector<ui64> disconnected;
    for (const auto& [cookie, request] : ActiveVDiskRequests) {
        if (request.NodeId == nodeId) {
            disconnected.push_back(cookie);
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
    if (VDisksQueued && DataRequests > 0) {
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
