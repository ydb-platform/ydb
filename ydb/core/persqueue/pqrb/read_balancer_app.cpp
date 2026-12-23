#include "read_balancer.h"

#include "read_balancer__balancing.h"
#include "read_balancer__metrics.h"

#include <ydb/core/persqueue/common/common_app.h>

#include <library/cpp/cgiparam/cgiparam.h>

namespace NKikimr::NPQ {

bool TPersQueueReadBalancer::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext& ctx) {
    if (!ev) {
        return true;
    }

    const auto* request = ev->Get();
    if (request->GetMethod() == HTTP_METHOD_POST && request->ExtendedQuery) {
        TCgiParameters postParams;
        for (const auto& kv : request->ExtendedQuery->GetPostParams()) {
            postParams.emplace(kv.GetKey(), kv.GetValue());
        }
        if (postParams.Get("action") == "kill_session") {
            const auto& consumer = postParams.Get("consumer");
            const auto& session = postParams.Get("session");
            if (!consumer.empty() && !session.empty()) {
                Balancer->StopReadingSession(consumer, session, ctx);
            }
        }
    }

    TString str = GenerateStat();
    ctx.Send(ev->Sender, new NMon::TEvRemoteHttpInfoRes(str));
    return true;
}

TString TPersQueueReadBalancer::GenerateStat() {
    auto& metrics = TopicMetricsHandler->GetTopicMetrics();
    auto& partitionMetrics = TopicMetricsHandler->GetPartitionMetrics();

    TStringStream str;
    HTML_APP_PAGE(str, "PersQueueReadBalancer " << TabletID() << " (" << Path << ")") {
        NAVIGATION_BAR() {
            NAVIGATION_TAB("generic", "Generic Info");
            NAVIGATION_TAB("partitions", "Partitions");
            for (auto& [consumerName, _] : Balancer->GetConsumers()) {
                NAVIGATION_TAB("c_" << EncodeAnchor(consumerName), NPersQueue::ConvertOldConsumerName(consumerName));
            }

            NAVIGATION_TAB_CONTENT("generic") {
                LAYOUT_ROW() {
                    LAYOUT_COLUMN() {
                        PROPERTIES("Tablet info") {
                            PROPERTY("Topic", Topic);
                            PROPERTY("Path", Path);
                            PROPERTY("Initialized", Inited ? "yes" : "no");
                            PROPERTY("SchemeShard", TStringBuilder() << "<a href=\"?TabletID=" << SchemeShardId << "\">" << SchemeShardId << "</a>");
                            PROPERTY("PathId", PathId);
                            PROPERTY("Version", Version);
                            PROPERTY("Generation", Generation);
                            if (SubDomainStatus.HasSubDomainStorageSpaceExhausted()) {
                                PROPERTY("Database disk quota exceeded", SubDomainStatus.GetSubDomainDiskQuotaExceeded());
                                PROPERTY("Database storage space exhausted", SubDomainStatus.GetSubDomainStorageSpaceExhausted());
                            } else if (SubDomainStatus.GetSubDomainDiskQuotaExceeded()) {
                                PROPERTY("Database out of space", true);
                            }
                        }
                    }
                    LAYOUT_COLUMN() {
                        PROPERTIES("Statistics") {
                            PROPERTY("Active pipes", Balancer->GetSessions().size());
                            PROPERTY("Active partitions", NumActiveParts);
                            PROPERTY("Total data size", metrics.TotalDataSize);
                            PROPERTY("Reserve size", PartitionReserveSize());
                            PROPERTY("Used reserve size", metrics.TotalUsedReserveSize);
                            PROPERTY("[Total/Max/Avg]WriteSpeedSec", TStringBuilder() << metrics.TotalAvgWriteSpeedPerSec << "/" << metrics.MaxAvgWriteSpeedPerSec << "/" << metrics.TotalAvgWriteSpeedPerSec / NumActiveParts);
                            PROPERTY("[Total/Max/Avg]WriteSpeedMin", TStringBuilder() << metrics.TotalAvgWriteSpeedPerMin << "/" << metrics.MaxAvgWriteSpeedPerMin << "/" << metrics.TotalAvgWriteSpeedPerMin / NumActiveParts);
                            PROPERTY("[Total/Max/Avg]WriteSpeedHour", TStringBuilder() << metrics.TotalAvgWriteSpeedPerHour << "/" << metrics.MaxAvgWriteSpeedPerHour << "/" << metrics.TotalAvgWriteSpeedPerHour / NumActiveParts);
                            PROPERTY("[Total/Max/Avg]WriteSpeedDay", TStringBuilder() << metrics.TotalAvgWriteSpeedPerDay << "/" << metrics.MaxAvgWriteSpeedPerDay << "/" << metrics.TotalAvgWriteSpeedPerDay / NumActiveParts);
                        }
                    }
                }
            }

            NAVIGATION_TAB_CONTENT("partitions") {
                auto partitionAnchor = [&](const ui32 partitionId) {
                    return TStringBuilder() << "P" << partitionId;
                };

                TABLE_CLASS("table") {
                    TABLEHEAD() {
                        TABLER() {
                            TABLEH() { str << "Partition"; }
                            TABLEH() { str << "Status"; }
                            TABLEH() { str << "TabletId"; }
                            TABLEH() { str << "Parents"; }
                            TABLEH() { str << "Children"; }
                            TABLEH() { str << "Size"; }
                        }
                    }
                    TABLEBODY() {
                        for (auto& [partitionId, partitionInfo] : PartitionsInfo) {
                            const auto& stats = partitionMetrics.find(partitionId);
                            const auto* node = PartitionGraph.GetPartition(partitionId);
                            TString style = node && node->DirectChildren.empty() ? "text-success" : "text-muted";

                            TABLER() {
                                TABLED() {
                                     DIV_CLASS_ID(style, partitionAnchor(partitionId)) {
                                         str << partitionId;
                                    }
                                }
                                TABLED() {
                                    if (node) {
                                        str << (node->DirectChildren.empty() ? "Active" : "Inactive");
                                        if (node->IsRoot()) {
                                            str << " (root)";
                                        }
                                    }
                                }
                                TABLED() { HREF(TStringBuilder() << "?TabletID=" << partitionInfo.TabletId) { str << partitionInfo.TabletId; } }
                                TABLED() {
                                    if (node) {
                                        for (auto* parent : node->DirectParents) {
                                            if (!parent) {
                                                continue;
                                            }
                                            HREF("#" + partitionAnchor(parent->Id)) { str << parent->Id; }
                                            str << ", ";
                                        }
                                    }
                                }
                                TABLED() {
                                    if (node) {
                                        for (auto* child : node->DirectChildren) {
                                            if (!child) {
                                                continue;
                                            }
                                            HREF("#" + partitionAnchor(child->Id)) { str << child->Id; }
                                            str << ", ";
                                        }
                                    }
                                }
                                TABLED() { str << (stats == partitionMetrics.end() ? 0 : stats->second.DataSize); }
                            }
                        }
                    }
                }
            }

            Balancer->RenderApp(__navigationBar);
        }
    };

    return str.Str();
}

}
