#include "blob_depot_tablet.h"
#include "data.h"
#include "space_monitor.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    void TBlobDepot::DoGroupMetricsExchange() {
        std::set<ui32> groups;

        for (const auto& channel : Info()->Channels) {
            if (auto *entry = channel.LatestEntry()) {
                groups.insert(entry->GroupID);
            }
        }

        auto ev = std::make_unique<TEvBlobStorage::TEvControllerGroupMetricsExchange>();
        auto& record = ev->Record;
        for (const ui32 groupId : groups) {
            record.AddGroupsToQuery(groupId);
        }

        Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), ev.release());
        TActivationContext::Schedule(TDuration::Seconds(10), IEventHandle::Create(TEvPrivate::EvDoGroupMetricsExchange, 0,
            SelfId(), {}, nullptr, 0));
    }

    void TBlobDepot::Handle(TEvBlobStorage::TEvControllerGroupMetricsExchange::TPtr ev) {
        YDB_LOG_DEBUG("TEvControllerGroupMetricsExchange",
            {"marker", "BDT58"},
            {"id", GetLogId()},
            {"msg", ev->Get()->Record});

        if (Config.HasVirtualGroupId()) {
            auto response = std::make_unique<TEvBlobStorage::TEvControllerGroupMetricsExchange>();
            auto& record = response->Record;
            auto *m = record.AddGroupMetrics();
            m->SetGroupId(Config.GetVirtualGroupId());
            auto *params = m->MutableGroupParameters();

            NKikimrBlobStorage::TPDiskSpaceColor::E systemColor = NKikimrBlobStorage::TPDiskSpaceColor::GREEN;
            NKikimrBlobStorage::TPDiskSpaceColor::E dataColor = NKikimrBlobStorage::TPDiskSpaceColor::BLACK;

            std::unordered_map<ui32, const NKikimrBlobStorage::TGroupMetrics*> metrics;
            for (const auto& m : ev->Get()->Record.GetGroupMetrics()) {
                metrics.emplace(m.GetGroupId(), &m);
            }

            auto addResources = [](auto *to, const auto& from) {
                to->SetSpace(to->GetSpace() + from.GetSpace());
                to->SetIOPS(to->GetIOPS() + from.GetIOPS());
                to->SetReadThroughput(to->GetReadThroughput() + from.GetReadThroughput());
                to->SetWriteThroughput(to->GetWriteThroughput() + from.GetWriteThroughput());
            };

            std::unordered_set<ui32> processedDataGroups;

            bool complete = !Info()->Channels.empty();
            for (const auto& channel : Info()->Channels) {
                if (auto *entry = channel.LatestEntry(); entry && channel.Channel < Channels.size()) {
                    TChannelInfo& ch = Channels[channel.Channel];
                    if (const auto it = metrics.find(entry->GroupID); it != metrics.end()) {
                        const auto& p = it->second->GetGroupParameters();
                        complete &= p.HasSpaceColor();
                        switch (ch.ChannelKind) {
                            case NKikimrBlobDepot::TChannelKind::System:
                                systemColor = Max(systemColor, p.GetSpaceColor());
                                break;

                            case NKikimrBlobDepot::TChannelKind::Data:
                                if (processedDataGroups.insert(entry->GroupID).second) { // count each data group exactly once
                                    dataColor = Min(dataColor, p.GetSpaceColor());
                                    params->SetAvailableSize(params->GetAvailableSize() + p.GetAvailableSize());
                                    if (p.HasAssuredResources()) {
                                        addResources(params->MutableAssuredResources(), p.GetAssuredResources());
                                    }
                                    if (p.HasCurrentResources()) {
                                        addResources(params->MutableCurrentResources(), p.GetCurrentResources());
                                    }
                                }
                                break;

                            case NKikimrBlobDepot::TChannelKind::Log:
                                break;
                        }
                    } else {
                        complete = false;
                    }
                } else {
                    complete = false;
                }
            }

            const auto color = processedDataGroups.empty() ? systemColor : Max(systemColor, dataColor);
            if (complete) {
                params->SetSpaceColor(color);
            }

            auto *wb = record.MutableWhiteboardUpdate();
            wb->SetGroupID(Config.GetVirtualGroupId());
            wb->SetBlobDepotId(TabletID());
            wb->SetAllocatedSize(Data->GetTotalStoredDataSize());
            wb->SetAvailableSize(params->GetAvailableSize());
            wb->SetReadThroughput(ReadThroughput);
            wb->SetWriteThroughput(WriteThroughput);

            if (ReadyForAgentQueries()) {
                wb->SetBlobDepotOnlineTime(TInstant::Now().MilliSeconds());
            }

            params->SetAllocatedSize(Data->GetTotalStoredDataSize());

            // TODO(alexvru): use a better approach
            const double available = static_cast<double>(params->GetAvailableSize());
            const double allocated = static_cast<double>(params->GetAllocatedSize());
            const double denom = available + allocated;
            const float approximateFreeSpaceShare = denom ? static_cast<float>(available / denom) : 0.0f;

            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), response.release());
            if (complete) {
                SpaceMonitor->SetSpaceColor(color, approximateFreeSpaceShare);
            }
        }
    }

    void TBlobDepot::Handle(TEvBlobDepot::TEvPushMetrics::TPtr ev) {
        const auto& record = ev->Get()->Record;
        if (record.HasBytesRead()) {
            BytesRead += record.GetBytesRead();
        }

        if (record.HasBytesWritten()) {
            BytesWritten += record.GetBytesWritten();
        }

        if (Config.HasVirtualGroupId() && (record.HasBytesRead() || record.HasBytesWritten())) {
            MetricsQ.emplace_back(TActivationContext::Monotonic(), BytesRead, BytesWritten);
        }

        UpdateThroughputs(false);
    }

    void TBlobDepot::UpdateThroughputs(bool reschedule) {
        static constexpr TDuration Window = TDuration::Seconds(3);

        if (Config.HasVirtualGroupId() && !MetricsQ.empty()) {
            const TMonotonic now = TActivationContext::Monotonic();
            const TMonotonic left = now - Window;
            const auto comp = [](TMonotonic x, const auto& y) { return x < std::get<0>(y); };
            if (const auto it = std::upper_bound(MetricsQ.begin(), MetricsQ.end(), left, comp); it != MetricsQ.begin()) {
                MetricsQ.erase(MetricsQ.begin(), std::prev(it)); // remove all obsolete entries
                if (MetricsQ.size() >= 2) {
                    auto& [xTimestamp, xRead, xWritten] = MetricsQ[0];
                    const auto& [yTimestamp, yRead, yWritten] = MetricsQ[1];
                    Y_ABORT_UNLESS(xTimestamp <= left && left < yTimestamp);
                    static constexpr ui64 scale = 1'000'000;
                    const ui64 factor = (left - xTimestamp).MicroSeconds() * scale / (yTimestamp - xTimestamp).MicroSeconds();
                    xTimestamp = left;
                    xRead += (yRead - xRead) * factor / scale;
                    xWritten += (yWritten - xWritten) * factor / scale;
                }
            }

            const auto& [ts, read, written] = MetricsQ.front();
            if (ts + TDuration::Seconds(1) < now) {
                ReadThroughput = (BytesRead - read) * 1'000'000 / (now - ts).MicroSeconds();
                WriteThroughput = (BytesWritten - written) * 1'000'000 / (now - ts).MicroSeconds();
            } else {
                ReadThroughput = WriteThroughput = 0;
            }
        }

        if (reschedule) {
            UpdateAgentsBlockingGC();
            TActivationContext::Schedule(Window, IEventHandle::Create(TEvPrivate::EvUpdateThroughputs, 0,
                SelfId(), {}, nullptr, 0));
        }
    }

    // Disconnected agents with outstanding blob sequence ranges can pin GetLeastExpectedBlobId and delay trash
    // collection. TEvPrivate::EvCheckExpiredAgents periodically reclaims those ranges after ExpirationTimeout if
    // the agent supports id range expiry; otherwise the ranges remain reserved. Count all disconnected agents
    // with outstanding ranges, including those still waiting for expiration.
    void TBlobDepot::UpdateAgentsBlockingGC() {
        ui64 count = 0;
        for (const auto& [nodeId, agent] : Agents) {
            if (!agent.Connection && agent.HasGivenIdRanges()) {
                ++count;
            }
        }
        TabletCounters->Simple()[NKikimrBlobDepot::COUNTER_AGENTS_BLOCKING_GC] = count;
    }

} // NKikimr::NBlobDepot
