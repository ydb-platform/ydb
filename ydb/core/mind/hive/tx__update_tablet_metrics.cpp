#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxUpdateTabletMetrics : public TTransactionBase<THive> {
    TEvHive::TEvTabletMetrics::TPtr Event;
    TAutoPtr<TEvLocal::TEvTabletMetricsAck> Reply;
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
        , Event(ev)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_UPDATE_TABLET_METRIC; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        TInstant now = TInstant::Now();
        Reply = new TEvLocal::TEvTabletMetricsAck;
        auto& record = Event->Get()->Record;
        TNodeId nodeId = Event->Sender.NodeId();
        NIceDb::TNiceDb db(txc.DB);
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

                    if (tablet->IsLeader()) {
                        db.Table<Schema::Tablet>()
                            .Key(tabletId)
                            .Update<Schema::Tablet::Statistics>(tablet->Statistics);
                    } else {
                        db.Table<Schema::TabletFollowerTablet>()
                            .Key(tabletId, followerId)
                            .Update<Schema::TabletFollowerTablet::Statistics>(tablet->Statistics);
                    }
                }
            }
            Reply->Record.AddTabletId(tabletId);
            Reply->Record.AddFollowerId(followerId);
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
            db.Table<Schema::Node>().Key(nodeId).Update<Schema::Node::Statistics>(node->Statistics);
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
        ctx.Send(Event->Sender, Reply.Release(), 0, Event->Cookie);
        Self->UpdateTabletMetricsInProgress--;
    }
};

ITransaction* THive::CreateUpdateTabletMetrics(TEvHive::TEvTabletMetrics::TPtr& ev) {
    return new TTxUpdateTabletMetrics(ev, this);
}

} // NHive
} // NKikimr
