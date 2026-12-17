#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

void THive::PersistQueuedTabletMetrics(NIceDb::TNiceDb& db, TVector<TPersistedTabletMetrics>& persisted) {
    persisted.clear();
    const size_t count = std::min(ProcessTabletMetricsQueue.size(), MaxTabletMetricsBatch);
    NKikimrTabletBase::TMetrics protoMetrics;
    // Keep the FIFO boundary for this commit and visit its DB keys in order.
    TVector<TFullTabletId> keys;
    keys.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        keys.push_back(ProcessTabletMetricsQueue.front());
        ProcessTabletMetricsQueue.pop();
    }
    std::sort(keys.begin(), keys.end());
    for (const auto& tabletId : keys) {
        auto* tablet = FindTablet(tabletId);
        if (tablet == nullptr) {
            continue;
        }
        tablet->UpdateMetricsEnqueued = false;
        const ui64 protoRevision = tablet->GetUnsubmittedProtoMetricsRevision();
        const ui64 aggregatesRevision = tablet->GetUnsubmittedAggregatesRevision();
        if (!protoRevision && !aggregatesRevision) {
            continue;
        }

        auto row = db.Table<Schema::Metrics>().Key(tabletId);
        const auto& aggregates = tablet->GetResourceMetricsAggregates();
        auto updateAggregates = [&](const auto&... extraColumns) {
            // Keep one row update. Use the pending column mask to avoid
            // serializing unchanged window histories and adding them to redo.
            switch (tablet->GetPendingAggregateColumns()) {
                case TTabletInfo::CpuColumn:
                    row.Update(extraColumns..., NIceDb::TUpdate<Schema::Metrics::MaximumCPU>(aggregates.MaximumCPU));
                    break;
                case TTabletInfo::MemoryColumn:
                    row.Update(extraColumns..., NIceDb::TUpdate<Schema::Metrics::MaximumMemory>(aggregates.MaximumMemory));
                    break;
                case TTabletInfo::NetworkColumn:
                    row.Update(extraColumns..., NIceDb::TUpdate<Schema::Metrics::MaximumNetwork>(aggregates.MaximumNetwork));
                    break;
                case TTabletInfo::CpuColumn | TTabletInfo::MemoryColumn:
                    row.Update(extraColumns...,
                        NIceDb::TUpdate<Schema::Metrics::MaximumCPU>(aggregates.MaximumCPU),
                        NIceDb::TUpdate<Schema::Metrics::MaximumMemory>(aggregates.MaximumMemory));
                    break;
                case TTabletInfo::CpuColumn | TTabletInfo::NetworkColumn:
                    row.Update(extraColumns...,
                        NIceDb::TUpdate<Schema::Metrics::MaximumCPU>(aggregates.MaximumCPU),
                        NIceDb::TUpdate<Schema::Metrics::MaximumNetwork>(aggregates.MaximumNetwork));
                    break;
                case TTabletInfo::MemoryColumn | TTabletInfo::NetworkColumn:
                    row.Update(extraColumns...,
                        NIceDb::TUpdate<Schema::Metrics::MaximumMemory>(aggregates.MaximumMemory),
                        NIceDb::TUpdate<Schema::Metrics::MaximumNetwork>(aggregates.MaximumNetwork));
                    break;
                default:
                    row.Update(extraColumns...,
                        NIceDb::TUpdate<Schema::Metrics::MaximumCPU>(aggregates.MaximumCPU),
                        NIceDb::TUpdate<Schema::Metrics::MaximumMemory>(aggregates.MaximumMemory),
                        NIceDb::TUpdate<Schema::Metrics::MaximumNetwork>(aggregates.MaximumNetwork));
                    break;
            }
        };
        if (protoRevision) {
            protoMetrics.Clear();
            tablet->GetResourceValues().ToProto(&protoMetrics);
            NIceDb::TUpdate<Schema::Metrics::ProtoMetrics> update(protoMetrics);
            if (aggregatesRevision) {
                updateAggregates(update);
            } else {
                row.Update(update);
            }
        } else {
            updateAggregates();
        }
        if (persisted.empty()) {
            persisted.reserve(count);
        }
        tablet->MarkMetricsSubmitted(protoRevision, aggregatesRevision);
        persisted.push_back({tabletId, protoRevision, aggregatesRevision});
    }
}

void THive::ConfirmPersistedTabletMetrics(const TVector<TPersistedTabletMetrics>& persisted) {
    // Revisions are unique across tablet incarnations within this Hive.
    for (const auto& saved : persisted) {
        if (auto* tablet = FindTablet(saved.TabletId)) {
            tablet->ConfirmProtoMetricsPersistence(saved.ProtoRevision);
            tablet->ConfirmAggregatesPersistence(saved.AggregatesRevision);
        }
    }
}

class TTxProcessTabletMetrics : public TTransactionBase<THive> {
    TSideEffects SideEffects;
    TVector<THive::TPersistedTabletMetrics> PersistedMetrics;

public:
    TTxProcessTabletMetrics(THive* hive)
        : TBase(hive)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_PROCESS_TABLET_METRICS; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        YDB_LOG_DEBUG("THive::TTxProcessTabletMetrics::Execute processing tablet metrics",
            {"logPrefix", GetLogPrefix()});
        NIceDb::TNiceDb db(txc.DB);
        SideEffects.Reset(Self->SelfId());
        Self->PersistQueuedTabletMetrics(db, PersistedMetrics);
        if (Self->ProcessTabletMetricsQueue.empty()) {
            Self->ProcessTabletMetricsScheduled = false;
        } else {
            SideEffects.Send(Self->SelfId(), new TEvPrivate::TEvProcessTabletMetrics);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->ConfirmPersistedTabletMetrics(PersistedMetrics);
        SideEffects.Complete(ctx, Self->Requests);
    }
};

ITransaction* THive::CreateProcessTabletMetrics() {
    return new TTxProcessTabletMetrics(this);
}

} // NHive
} // NKikimr
