#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxUpdateTabletMetrics : public TTransactionBase<THive> {
    struct TReport {
        std::unique_ptr<IEventHandle> Event;
        THolder<TEvLocal::TEvTabletMetricsAck> Reply;
    };

    TVector<TReport> Reports;
    TVector<THive::TPersistedTabletMetrics> PersistedMetrics;

    static bool HasOnlyNamedResources(const NKikimrTabletBase::TMetrics& metrics,
                                      std::vector<const google::protobuf::FieldDescriptor*>& fields) {
        if (!metrics.NamedResourcesSize() || metrics.HasCPU() || metrics.HasMemory() || metrics.HasNetwork()) {
            return false;
        }
        // A present zero, an unknown field, or any future metric still requires a heartbeat.
        const auto* reflection = metrics.GetReflection();
        if (!reflection->GetUnknownFields(metrics).empty()) {
            return false;
        }
        reflection->ListFields(metrics, &fields);
        return fields.size() == 1;
    }

public:
    TTxUpdateTabletMetrics(TEvHive::TEvTabletMetrics::TPtr& ev, THive* hive)
        : TBase(hive)
    {
        size_t records = ev->Get()->Record.TabletMetricsSize();
        Reports.emplace_back(TReport{std::unique_ptr<IEventHandle>(ev.Release()), {}});
        while (Reports.size() < Self->MaxTabletMetricReports && records < Self->MaxTabletMetricsBatch &&
                Self->UpdateTabletMetricsInProgress < Self->MAX_UPDATE_TABLET_METRICS_IN_PROGRESS) {
            auto next = Self->EventQueue.TryPopIf([&](IEventHandle& handle) {
                if (handle.GetTypeRewrite() != TEvHive::TEvTabletMetrics::EventType) {
                    return false;
                }
                const size_t count = handle.Get<TEvHive::TEvTabletMetrics>()->Record.TabletMetricsSize();
                return count <= Self->MaxTabletMetricsBatch - records;
            });
            if (!next) {
                break;
            }
            records += next->Get<TEvHive::TEvTabletMetrics>()->Record.TabletMetricsSize();
            Reports.emplace_back(TReport{std::move(next), {}});
            ++Self->UpdateTabletMetricsInProgress;
            Self->UpdateCounterEventQueueSize(-1);
        }
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_UPDATE_TABLET_METRIC; }

    using THeartbeatRows = TVector<std::pair<TFullTabletId, TTabletInfo*>>;

    void ApplyReport(TReport& report, NIceDb::TNiceDb& db, THeartbeatRows& tablets, TVector<TNodeInfo*>& nodes) {
        TInstant now = TInstant::Now();
        report.Reply = MakeHolder<TEvLocal::TEvTabletMetricsAck>();
        auto& record = report.Event->Get<TEvHive::TEvTabletMetrics>()->Record;
        TNodeId nodeId = report.Event->Sender.NodeId();
        TNodeInfo* node = Self->FindNode(nodeId);
        if (node != nullptr) {
            // Validate tablet metrics against the limits advertised in this batch.
            node->UpdateResourceMaximum(record.GetResourceMaximum());
        }
        std::vector<const google::protobuf::FieldDescriptor*> fields;
        for (const auto& metrics : record.GetTabletMetrics()) {
            TTabletId tabletId = metrics.GetTabletID();
            TFollowerId followerId = metrics.GetFollowerID();
            //LOG_DEBUG_S(*TlsActivationContext, NKikimrServices::HIVE, GetLogPrefix() <<"THive::TTxUpdateTabletMetrics::Execute Tablet: " << tabletId);
            TTabletInfo* tablet = Self->FindTablet(tabletId, followerId);
            if (tablet != nullptr && metrics.HasResourceUsage()) {
                const NKikimrTabletBase::TMetrics* resourceUsage = &metrics.GetResourceUsage();
                NKikimrTabletBase::TMetrics withoutNamed;
                if (resourceUsage->NamedResourcesSize() && (!tablet->Node || tablet->Node->Id != nodeId)) {
                    // A late report from the previous node must not replace the new node's estimate.
                    YDB_LOG_DEBUG("THive::TTxUpdateTabletMetrics::Execute ignoring named resources from another node",
                        {"logPrefix", GetLogPrefix()},
                        {"tablet", tablet->ToString()},
                        {"nodeId", nodeId});
                    withoutNamed = *resourceUsage;
                    withoutNamed.ClearNamedResources();
                    resourceUsage = &withoutNamed;
                }
                const bool onlyNamed = HasOnlyNamedResources(*resourceUsage, fields);
                const auto namedBefore = onlyNamed ? tablet->GetResourceValues().NamedResources : TNamedResourceValues{};
                tablet->UpdateResourceUsage(*resourceUsage);
                // a periodic resend of named resources by local, which changed nothing, is not persisted
                const bool unchangedResend = onlyNamed && tablet->GetResourceValues().NamedResources == namedBefore;
                if (!unchangedResend) {
                    tablet->Statistics.SetLastAliveTimestamp(now.MilliSeconds());
                    tablet->ActualizeTabletStatistics(now);
                    Self->QueueTabletMetrics(tablet);

                    tablets.emplace_back(TFullTabletId{tabletId, followerId}, tablet);
                }
            }
            report.Reply->Record.AddTabletId(tabletId);
            report.Reply->Record.AddFollowerId(followerId);
        }
        if (node != nullptr) {
            node->UpdateResourceTotalUsage(record, db);
            node->Statistics.SetLastAliveTimestamp(now.MilliSeconds());
            node->ActualizeNodeStatistics(now);
            Self->UpdateNodeCounters(*node);
            YDB_LOG_TRACE("THive::TTxUpdateTabletMetrics::Execute accumulated node resource usage",
                {"logPrefix", GetLogPrefix()},
                {"nodeId", nodeId},
                {"resourceUsage", ResourceRawValuesFromMetrics(record.GetTotalResourceUsage())},
                {"resourceTotalValues", node->ResourceTotalValues});
            if (Self->NotEnoughResources && !node->IsOverloaded() && node->IsAllowedToRunTablet() && node->IsAbleToScheduleTablet()) {
                Self->NotEnoughResources = false;
                Self->ProcessWaitQueue();
            }
            if (Find(nodes, node) == nodes.end()) {
                nodes.push_back(node);
            }
        }
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        THeartbeatRows tablets;
        TVector<TNodeInfo*> nodes;
        for (auto& report : Reports) {
            ApplyReport(report, db, tablets, nodes);
        }
        // The entire batch commits atomically. Persist only the final value
        // for each key, in primary-key order, after processing reports in order.
        std::sort(tablets.begin(), tablets.end(), [](const auto& a, const auto& b) {
            return a.first < b.first;
        });
        NKikimrHive::TTabletStatistics heartbeat;
        std::optional<NIceDb::TUpdate<Schema::Tablet::Statistics>> encoded;
        size_t heartbeatSize = 0;
        for (size_t i = 0; i < tablets.size(); ++i) {
            const auto& [id, tablet] = tablets[i];
            if (i && tablets[i - 1].first == id) {
                continue;
            }
            const auto& stats = tablet->Statistics;
            if (tablet->IsLeader()) {
                if (!encoded || heartbeat.GetLastAliveTimestamp() != stats.GetLastAliveTimestamp()) {
                    heartbeat.SetLastAliveTimestamp(stats.GetLastAliveTimestamp());
                    heartbeatSize = heartbeat.ByteSizeLong();
                    encoded.emplace(heartbeat);
                }
                auto row = db.Table<Schema::Tablet>().Key(id.first);
                if (stats.ByteSizeLong() == heartbeatSize) {
                    row.Update(*encoded);
                } else {
                    row.Update<Schema::Tablet::Statistics>(stats);
                }
            } else {
                db.Table<Schema::TabletFollowerTablet>().Key(id.first, id.second)
                    .Update<Schema::TabletFollowerTablet::Statistics>(stats);
            }
        }
        for (const auto* node : nodes) {
            db.Table<Schema::Node>().Key(node->Id).Update<Schema::Node::Statistics>(node->Statistics);
        }
        // A small pending batch can share the heartbeat commit and its executor work.
        // Leave larger backlogs to the bounded background drain.
        if (Self->ProcessTabletMetricsQueue.size() <= Self->MaxTabletMetricsBatch) {
            Self->PersistQueuedTabletMetrics(db, PersistedMetrics);
        } else {
            Self->ScheduleProcessTabletMetrics();
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->ConfirmPersistedTabletMetrics(PersistedMetrics);
        for (auto& report : Reports) {
            ctx.Send(report.Event->Sender, report.Reply.Release(), 0, report.Event->Cookie);
        }
        Self->UpdateTabletMetricsInProgress -= Reports.size();
    }
};

ITransaction* THive::CreateUpdateTabletMetrics(TEvHive::TEvTabletMetrics::TPtr& ev) {
    return new TTxUpdateTabletMetrics(ev, this);
}

} // NHive
} // NKikimr
