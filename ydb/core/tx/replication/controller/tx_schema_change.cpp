#include "controller_impl.h"
#include "dst_schema_changer.h"
#include "target_table.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tx/replication/common/family_settings.h>
#include <ydb/core/tx/replication/common/schema_change.h>
#include <ydb/core/tx/replication/controller/protos/schema_barrier.pb.h>

#include <contrib/libs/zstd/include/zstd.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

using TFamily = NKikimrReplication::TSchemaChange::TFamily;

bool IsValidSchemaChange(const NKikimrReplication::TSchemaChange& schema) {
    if (schema.HasChecksumResult() || schema.HasChecksumCheckpoint()) {
        const auto& metadata = schema.HasChecksumResult() ? schema.GetChecksumResult().GetMeta() : schema.GetChecksumCheckpoint().GetMeta();
        return schema.HasVersion() && metadata.GetSnapshotStep() && metadata.GetSnapshotTxId() &&
               TRowVersion::FromProto(schema.GetVersion()) == TRowVersion(metadata.GetSnapshotStep(), metadata.GetSnapshotTxId()) &&
               (schema.HasChecksumResult()
                   ? schema.GetChecksumResult().GetStatus() != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED
                   : schema.GetChecksumCheckpoint().GetPartitionCount() > 0);
    }
    if (!schema.HasVersion() || !schema.GetSourceSchemaVersion()) {
        return false;
    }

    if (!schema.ColumnsSize() || !schema.PrimaryKeyColumnNamesSize()) {
        return false;
    }

    THashSet<TString> families;
    if (schema.FamiliesSize()) {
        for (const auto& family : schema.GetFamilies()) {
            if (!family.GetName() || !families.insert(family.GetName()).second) {
                return false;
            }

            if (!IsValidCompression(family.GetCompression()) || !IsValidCacheMode(family.GetCacheMode())) {
                return false;
            }

            if (family.HasCompressionLevel()) {
                if (family.GetCompression() != TFamily::COMPRESSION_ZSTD) {
                    return false;
                }
                if (family.GetCompressionLevel() > static_cast<ui32>(ZSTD_maxCLevel())) {
                    return false;
                }
            }

            if (family.HasMedia() && family.GetMedia().empty()) {
                return false;
            }
        }

        if (!families.contains(DefaultFamilyName)) {
            return false;
        }
    }

    THashSet<TString> columns;
    for (const auto& column : schema.GetColumns()) {
        if (!column.GetName() || !column.GetType() || !columns.insert(column.GetName()).second) {
            return false;
        }

        if (schema.FamiliesSize() && !families.contains(column.GetFamily())) {
            return false;
        }

        if (!schema.FamiliesSize() && column.HasFamily()) {
            return false;
        }
    }

    for (const auto& key : schema.GetPrimaryKeyColumnNames()) {
        if (!columns.contains(key)) {
            return false;
        }
    }

    THashSet<TString> indexes;
    for (const auto& index : schema.GetIndexes().GetItems()) {
        if (!index.GetName() || !index.GetType() || !index.IndexColumnsSize() || !indexes.insert(index.GetName()).second) {
            return false;
        }

        THashSet<TString> indexColumns;
        for (const auto& name : index.GetIndexColumns()) {
            if (!columns.contains(name) || !indexColumns.insert(name).second) {
                return false;
            }
        }
        for (const auto& name : index.GetDataColumns()) {
            if (!columns.contains(name) || !indexColumns.insert(name).second) {
                return false;
            }
        }
    }

    return true;
}

bool IsNewerSchemaChange(const NKikimrReplication::TSchemaChange& lhs, const NKikimrReplication::TSchemaChange& rhs) {
    const auto l = TRowVersion::FromProto(lhs.GetVersion());
    const auto r = TRowVersion::FromProto(rhs.GetVersion());
    if (l != r) {
        return l > r;
    }
    return lhs.GetSourceSchemaVersion() > rhs.GetSourceSchemaVersion();
}

bool IsGlobalConsistency(const TReplication& replication) {
    return replication.GetConfig().GetConsistencySettings().GetLevelCase()
        == NKikimrReplication::TConsistencySettings::kGlobal;
}

enum class ESchemaChangeRelation {
    Same,
    Older,
    Newer,
    Conflict,
};

ESchemaChangeRelation CompareSchemaChanges(
        const NKikimrReplication::TSchemaChange& reported,
        const NKikimrReplication::TSchemaChange& barrier)
{
    if (IsSameSchemaChange(reported, barrier)) {
        return ESchemaChangeRelation::Same;
    }

    if (IsNewerSchemaChange(reported, barrier)) {
        return ESchemaChangeRelation::Newer;
    }
    if (IsNewerSchemaChange(barrier, reported)) {
        return ESchemaChangeRelation::Older;
    }
    return ESchemaChangeRelation::Conflict;
}

enum class ESchemaReportStage {
    Observed,
    Applied,
    Completed,
};

ESchemaReportStage GetSchemaReportStage(const NKikimrReplication::TEvSchemaChangeReport& record) {
    if (record.GetCompleted()) {
        return ESchemaReportStage::Completed;
    }
    if (record.GetApplied()) {
        return ESchemaReportStage::Applied;
    }
    return ESchemaReportStage::Observed;
}

void SaveSchemaBarrierWorker(NIceDb::TNiceDb& db, const TWorkerId& id) {
    using Schema = TControllerSchema;
    db.Table<Schema::SchemaBarrierWorkers>()
        .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
        .Update(
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Reported>(false),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Applied>(false),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Completed>(false),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Offset>(0),
            NIceDb::TUpdate<Schema::SchemaBarrierWorkers::IndexMetadata>(false));
}

void DeleteSchemaBarrierWorker(NIceDb::TNiceDb& db, const TWorkerId& id) {
    using Schema = TControllerSchema;
    db.Table<Schema::SchemaBarrierWorkers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Delete();
}

} // anonymous namespace

size_t TController::TSchemaBarrier::ExpectedWorkerCount() const {
    return Schema.HasChecksumCheckpoint() ? Schema.GetChecksumCheckpoint().GetPartitionCount() : ExpectedWorkers.size();
}

bool TController::IsReadingWorker(const TWorkerId& id) const {
    if (SplitMergeTransitions.IsParentRemovalRequested(id) || SplitMergeTransitions.IsTransitionCompleted(id)) {
        return false;
    }

    const auto worker = Workers.find(id);
    return worker == Workers.end() || !worker->second.IsDataEnded();
}

void TController::AddReadingSchemaBarrierWorker(TSchemaBarrier& barrier, const TWorkerId& id, NIceDb::TNiceDb& db) {
    if (IsReadingWorker(id) && barrier.ExpectedWorkers.insert(id).second) {
        SaveSchemaBarrierWorker(db, id);
    }

    const auto worker = Workers.find(id);
    if (worker != Workers.end()) {
        for (const auto& child : worker->second.GetChildren()) {
            AddReadingSchemaBarrierWorker(barrier, child, db);
        }
    }
}

bool TController::EraseSchemaBarrierWorker(const TWorkerId& id, NIceDb::TNiceDb& db, const TActorContext& ctx) {
    const auto key = std::make_pair(id.ReplicationId(), id.TargetId());
    const auto it = SchemaBarriers.find(key);
    if (it == SchemaBarriers.end() || it->second.Schema.HasChecksumCheckpoint() || !it->second.ExpectedWorkers.contains(id)) {
        return false;
    }

    it->second.EraseWorker(id);
    DeleteSchemaBarrierWorker(db, id);
    return AdvanceCollectingSchemaBarrier(key, it->second, db, ctx);
}

bool TController::AdvanceCollectingSchemaBarrier(
        const std::pair<ui64, ui64>& key,
        TSchemaBarrier& barrier,
        NIceDb::TNiceDb& db,
        const TActorContext& ctx)
{
    if (barrier.Phase != ESchemaBarrierPhase::Collecting || barrier.ExpectedWorkers.empty()
        || barrier.ReportedWorkers.size() != barrier.ExpectedWorkerCount())
    {
        return false;
    }

    YDB_LOG_NOTICE_CTX(ctx, "Schema barrier fully collected",
        {"replicationId", key.first},
        {"targetId", key.second},
        {"workers", barrier.ExpectedWorkers.size()});
    auto replication = Find(key.first);
    NKikimrReplicationController::TSchemaBarrierFlushTxIds flushTxIds;
    const bool pendingWrites = replication
        && IsGlobalConsistency(*replication)
        && !GlobalWriteTxs.GetAssignedTxIds().empty();
    if (pendingWrites && !barrier.Schema.HasIndexes()) {
        // Commit the old-schema writes to this destination before its
        // DDL. Keep the IDs globally assigned so the next ordinary
        // commit remains an idempotent all-target operation.
        barrier.Phase = ESchemaBarrierPhase::FlushingTarget;
        barrier.TargetFlushTxIds.reserve(GlobalWriteTxs.GetAssignedTxIds().size());
        for (const auto& [_, writeTxId] : GlobalWriteTxs.GetAssignedTxIds()) {
            barrier.TargetFlushTxIds.push_back(writeTxId);
            flushTxIds.AddWriteTxIds(writeTxId);
        }
    } else {
        barrier.Phase = ESchemaBarrierPhase::Altering;
    }
    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
        NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(flushTxIds.SerializeAsString()));
    return true;
}

void TController::StartCollectedSchemaBarrier(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    const auto it = SchemaBarriers.find(key);
    if (it == SchemaBarriers.end()) {
        return;
    }

    if (it->second.Phase == ESchemaBarrierPhase::FlushingTarget) {
        StartSchemaChangeTargetFlush(key, ctx);
    } else if (it->second.Phase == ESchemaBarrierPhase::Altering) {
        StartSchemaChangeDstAlter(key, ctx);
    }
}

void TController::SendSchemaChangeResult(
        const TWorkerId& id,
        const NKikimrReplication::TSchemaChange& schema,
        ui64 offset,
        bool applied,
        bool completed,
        const TActorContext& ctx)
{
    const auto worker = Workers.find(id);
    if (worker == Workers.end() || !worker->second.HasSession()) {
        return;
    }

    auto event = MakeHolder<TEvService::TEvSchemaChangeResult>();
    id.Serialize(*event->Record.MutableWorker());
    event->Record.MutableSchema()->CopyFrom(schema);
    const auto barrier = SchemaBarriers.find({id.ReplicationId(), id.TargetId()});
    if (barrier != SchemaBarriers.end() && !barrier->second.IndexMetadataWorkers.contains(id)) {
        // Old workers compare serialized schemas, including unknown fields.
        event->Record.MutableSchema()->ClearIndexes();
    }

    event->Record.SetOffset(offset);

    auto& controller = *event->Record.MutableController();
    controller.SetTabletId(TabletID());
    controller.SetGeneration(Executor()->Generation());
    event->Record.SetApplied(applied);
    event->Record.SetCompleted(completed);

    ctx.Send(MakeReplicationServiceId(worker->second.GetSession()), event.Release());
}

class TController::TTxSchemaChangeReport: public TTxBase {
    TEvService::TEvSchemaChangeReport::TPtr Event;
    enum class EReporterReply {
        None,
        Release,
        Applied,
        Completed,
    };

    EReporterReply ReporterReply = EReporterReply::None;
    bool RestartAlter = false;
    bool StartTargetFlush = false;
    bool RecheckHeartbeats = false;
    bool ProgressReplication = false;
    bool ProgressRemovedIndexes = false;

    static bool CanReplaceBarrier(const TSchemaBarrier& barrier, const NKikimrReplication::TSchemaChange& schema) {
        return barrier.IsDestinationSchemaReady()
            && CompareSchemaChanges(schema, barrier.Schema) == ESchemaChangeRelation::Newer
            && barrier.AreAllWorkersCompleted();
    }

    static bool HasExpectedOffset(const TSchemaBarrier& barrier, const TWorkerId& id, ui64 offset) {
        const auto it = barrier.WorkerOffsets.find(id);
        return it != barrier.WorkerOffsets.end() && it->second == offset;
    }

    static bool CanAcceptWorkerAck(const TSchemaBarrier& barrier, const TWorkerId& id, ESchemaChangeRelation relation) {
        return barrier.ExpectedWorkers.contains(id)
            && relation == ESchemaChangeRelation::Same
            && barrier.IsDestinationSchemaReady();
    }

    TSchemaBarrier* FindOrCreateBarrier(
            const TWorkerId& id,
            const NKikimrReplication::TSchemaChange& schema,
            const std::pair<ui64, ui64>& key,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        auto it = Self->SchemaBarriers.find(key);

        // Keep the last completed data-plane barrier for idempotent retries;
        // replace it only when every worker has finished and a newer schema
        // record is reported.
        if (it != Self->SchemaBarriers.end() && CanReplaceBarrier(it->second, schema)) {
            for (const auto& workerId : it->second.ExpectedWorkers) {
                db.Table<Schema::SchemaBarrierWorkers>()
                    .Key(workerId.ReplicationId(), workerId.TargetId(), workerId.WorkerId()).Delete();
            }
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(TString()),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(TString()));
            Self->SchemaBarriers.erase(it);
            it = Self->SchemaBarriers.end();
        }

        if (it == Self->SchemaBarriers.end()) {
            if (!schema.HasChecksumCheckpoint() && !Self->IsReadingWorker(id)) {
                YDB_LOG_ERROR_CTX(ctx, "Cannot establish schema barrier membership",
                    {"worker", id});
                return nullptr;
            }

            TSchemaBarrier barrier;
            barrier.Schema.CopyFrom(schema);

            // A checksum describes a historical cut, independent of the current
            // worker roster. Descendants may start only after their parents drain.
            if (!schema.HasChecksumCheckpoint()) {
                for (const auto& [workerId, _] : Self->Workers) {
                    if (workerId.ReplicationId() == id.ReplicationId() && workerId.TargetId() == id.TargetId()) {
                        Self->AddReadingSchemaBarrierWorker(barrier, workerId, db);
                    }
                }
                if (!barrier.ExpectedWorkers.contains(id)) {
                    YDB_LOG_ERROR_CTX(ctx, "Cannot establish schema barrier membership",
                        {"worker", id});
                    return nullptr;
                }
            }

            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString()),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(0),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(TString())
            );

            it = Self->SchemaBarriers.emplace(key, std::move(barrier)).first;
        }

        return &it->second;
    }

    void FailBarrier(
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            NIceDb::TNiceDb& db,
            TStringBuf error)
    {
        barrier.Phase = ESchemaBarrierPhase::Error;
        db.Table<Schema::Targets>().Key(key.first, key.second).Update(
            NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)));

        auto replication = Self->Find(key.first);
        auto* target = replication ? replication->FindTarget(key.second) : nullptr;
        if (!replication || replication->GetState() == TReplication::EState::Removing || !target) {
            return;
        }

        ProgressReplication = true;
        target->SetDstState(TReplication::EDstState::Error);
        target->SetIssue(TString(error));
        replication->SetState(TReplication::EState::Error,
            TStringBuilder() << "Error in target #" << target->GetId() << ": " << target->GetIssue());
        db.Table<Schema::Replications>().Key(key.first).Update(
            NIceDb::TUpdate<Schema::Replications::State>(replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(replication->GetIssue()));
        db.Table<Schema::Targets>().Key(key.first, key.second).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
    }

    void HandleCompletedReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        // A delayed completion for an older, fully retired barrier is safe to
        // acknowledge because a newer barrier can only replace a completed one.
        if (relation == ESchemaChangeRelation::Older) {
            ReporterReply = EReporterReply::Completed;
            return;
        }

        if (!CanAcceptWorkerAck(barrier, id, relation)) {
            YDB_LOG_ERROR_CTX(ctx, "Invalid schema completion report",
                {"worker", id});
            return;
        }

        if (!barrier.AppliedWorkers.contains(id)) {
            YDB_LOG_ERROR_CTX(ctx, "Schema completion before apply acknowledgement",
                {"worker", id});
            return;
        }

        if (!HasExpectedOffset(barrier, id, record.GetOffset())) {
            YDB_LOG_ERROR_CTX(ctx, "Schema completion offset does not match barrier",
                {"worker", id});
            return;
        }

        if (barrier.CompletedWorkers.insert(id).second) {
            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
                .Update(NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Completed>(true));
        }

        ReporterReply = EReporterReply::Completed;
    }

    void HandleAppliedReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        if (relation == ESchemaChangeRelation::Older) {
            ReporterReply = EReporterReply::Completed;
            return;
        }

        if (!CanAcceptWorkerAck(barrier, id, relation)) {
            YDB_LOG_ERROR_CTX(ctx, "Invalid schema apply report",
                {"worker", id});
            return;
        }

        if (!HasExpectedOffset(barrier, id, record.GetOffset())) {
            YDB_LOG_ERROR_CTX(ctx, "Schema apply offset does not match barrier",
                {"worker", id});
            return;
        }

        if (barrier.AppliedWorkers.insert(id).second) {
            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
                .Update(NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Applied>(true));
        }

        ReporterReply = EReporterReply::Applied;
    }

    void RecordNewerSchemaAsHeartbeat(
            const TWorkerId& id,
            const NKikimrReplication::TSchemaChange& schema,
            NIceDb::TNiceDb& db)
    {
        const auto version = TRowVersion::FromProto(schema.GetVersion());
        auto workerIt = Self->Workers.find(id);
        Y_ABORT_UNLESS(workerIt != Self->Workers.end());
        auto& worker = workerIt->second;
        if (worker.HasHeartbeat() && worker.GetHeartbeat() >= version) {
            return;
        }

        if (worker.HasHeartbeat()) {
            auto previous = Self->WorkersByHeartbeat.find(worker.GetHeartbeat());
            if (previous != Self->WorkersByHeartbeat.end()) {
                previous->second.erase(id);
                if (previous->second.empty()) {
                    Self->WorkersByHeartbeat.erase(previous);
                }
            }
        }

        worker.SetHeartbeat(version);
        Self->WorkersWithHeartbeat.insert(id);
        Self->WorkersByHeartbeat[version].insert(id);
        db.Table<Schema::Workers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Update(
            NIceDb::TUpdate<Schema::Workers::HeartbeatVersionStep>(version.Step),
            NIceDb::TUpdate<Schema::Workers::HeartbeatVersionTxId>(version.TxId));
    }

    void HandleEstablishedBarrierReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        switch (barrier.Phase) {
        case ESchemaBarrierPhase::FlushingTarget:
        case ESchemaBarrierPhase::Altering:
            if (relation != ESchemaChangeRelation::Same) {
                YDB_LOG_NOTICE_CTX(ctx, "Defer schema report until destination alter completes",
                    {"worker", id});
            }
            return;

        case ESchemaBarrierPhase::Verifying:
        case ESchemaBarrierPhase::Applied:
            if (relation == ESchemaChangeRelation::Same) {
                ReporterReply = EReporterReply::Release;
                return;
            }
            if (relation == ESchemaChangeRelation::Newer) {
                if (barrier.Phase == ESchemaBarrierPhase::Verifying) {
                    // A parked worker cannot emit a later heartbeat. Reaching
                    // the next schema record proves it crossed this barrier.
                    RecordNewerSchemaAsHeartbeat(id, Event->Get()->Record.GetSchema(), db);
                    RecheckHeartbeats = true;
                }
                YDB_LOG_NOTICE_CTX(ctx, "Defer newer schema report until active barrier completes",
                    {"worker", id});
                return;
            }

            YDB_LOG_ERROR_CTX(ctx, "Schema report conflicts with active barrier",
                {"worker", id});
            FailBarrier(barrier, key, db, "Conflicting schema change reports");
            return;

        case ESchemaBarrierPhase::Error:
            if (relation != ESchemaChangeRelation::Same) {
                YDB_LOG_ERROR_CTX(ctx, "Schema report conflicts with active barrier",
                    {"worker", id});
            }
            return;

        case ESchemaBarrierPhase::Collecting:
            Y_ABORT("Unexpected collecting schema barrier");
        }
    }

    void RemoveDroppedIndexTargets(const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db)
    {
        if (!schema.HasIndexes()) {
            return;
        }

        auto replication = Self->Find(key.first);
        auto* table = replication ? replication->FindTarget(key.second) : nullptr;
        if (!table || table->GetKind() != TReplication::ETargetKind::Table) {
            return;
        }

        THashSet<TString> retained;
        for (const auto& index : schema.GetIndexes().GetItems()) {
            retained.insert(CanonizePath(ChildPath(SplitPath(table->GetSrcPath()), index.GetName())));
        }

        const auto tablePath = CanonizePath(table->GetSrcPath());
        for (auto* target : replication->GetTargets()) {
            const auto kind = target->GetKind();
            const auto state = target->GetDstState();
            if (kind != TReplication::ETargetKind::IndexTable || state == TReplication::EDstState::Removing) {
                continue;
            }

            const auto sourcePath = target->GetSrcIndexPath();
            const auto parentPath = CanonizePath(TString(ExtractParent(sourcePath)));
            if (parentPath != tablePath || retained.contains(sourcePath)) {
                continue;
            }

            // Persist exclusion with the first accepted base-table report.
            // The source DROP has already removed the index stream.
            target->SetDstState(TReplication::EDstState::Removing);
            target->SetStreamState(TReplication::EStreamState::Removed);
            db.Table<Schema::Targets>().Key(key.first, target->GetId()).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState())
            );
            db.Table<Schema::SrcStreams>().Key(key.first, target->GetId()).Update(
                NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState())
            );

            for (const auto wid : target->GetWorkers()) {
                const TWorkerId id(key.first, target->GetId(), wid);
                Self->WorkersWithHeartbeat.erase(id);
                Self->PendingHeartbeats.erase(id);
                Self->BootQueue.erase(id);
                for (auto it = Self->WorkersByHeartbeat.begin(); it != Self->WorkersByHeartbeat.end();) {
                    it->second.erase(id);
                    if (it->second.empty()) {
                        it = Self->WorkersByHeartbeat.erase(it);
                    } else {
                        ++it;
                    }
                }
            }
            ProgressRemovedIndexes = true;
            RecheckHeartbeats = true;
        }
    }

    void HandleCollectingReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        // The source publishes this checkpoint only to the captured partitions.
        // Each matching observation identifies one of them, even after a split.
        if (relation == ESchemaChangeRelation::Same && barrier.Schema.HasChecksumCheckpoint()) {
            barrier.ExpectedWorkers.insert(id);
        } else if (!barrier.ExpectedWorkers.contains(id)) {
            YDB_LOG_ERROR_CTX(ctx, "Schema report from outside barrier membership",
                {"worker", id});
            return;
        }

        if (relation == ESchemaChangeRelation::Newer) {
            YDB_LOG_NOTICE_CTX(ctx, "Defer newer schema report until active barrier completes",
                {"worker", id});
            return;
        }

        if (relation != ESchemaChangeRelation::Same) {
            YDB_LOG_ERROR_CTX(ctx, "Conflicting schema reports",
                {"worker", id});
            FailBarrier(barrier, key, db, "Conflicting schema change reports");
            return;
        }

        if (!barrier.Schema.HasIndexes() && record.GetSchema().HasIndexes()) {
            barrier.Schema.MutableIndexes()->CopyFrom(record.GetSchema().GetIndexes());
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString())
            );
        }

        RemoveDroppedIndexTargets(key, barrier.Schema, db);

        if (barrier.ReportedWorkers.insert(id).second) {
            barrier.WorkerOffsets[id] = record.GetOffset();
            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId())
                .Update(
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Reported>(true),
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Applied>(false),
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Completed>(false),
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::Offset>(record.GetOffset()));
        }

        if (Self->AdvanceCollectingSchemaBarrier(key, barrier, db, ctx)) {
            StartTargetFlush = barrier.Phase == ESchemaBarrierPhase::FlushingTarget && !Self->CommittingTxId;
        }
    }

    void HandleObservedReport(
            const TWorkerId& id,
            ESchemaChangeRelation relation,
            TSchemaBarrier& barrier,
            const std::pair<ui64, ui64>& key,
            const NKikimrReplication::TEvSchemaChangeReport& record,
            NIceDb::TNiceDb& db,
            const TActorContext& ctx)
    {
        if (barrier.Phase == ESchemaBarrierPhase::Collecting) {
            HandleCollectingReport(id, relation, barrier, key, record, db, ctx);
        } else {
            HandleEstablishedBarrierReport(id, relation, barrier, key, db, ctx);
        }
    }

public:
    TTxSchemaChangeReport(TController* self, TEvService::TEvSchemaChangeReport::TPtr& ev)
        : TTxBase("TxSchemaChangeReport", self)
        , Event(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);

        const auto& record = Event->Get()->Record;
        const auto id = TWorkerId::Parse(record.GetWorker());
        const auto& schema = record.GetSchema();
        if (!IsValidSchemaChange(schema)) {
            YDB_LOG_ERROR_CTX(ctx, "Malformed schema change report",
                {"worker", id});
            return true;
        }

        const auto key = std::make_pair(id.ReplicationId(), id.TargetId());
        auto replication = Self->Find(key.first);
        if (!replication || !replication->FindTarget(key.second)) {
            YDB_LOG_NOTICE_CTX(ctx, "Schema report for unknown replication target",
                {"worker", id});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        if ((schema.HasChecksumCheckpoint() || schema.HasChecksumResult()) && Self->ObserveChecksum(key, schema, db, ctx.Now())) {
            ReporterReply = record.GetCompleted()
                ? EReporterReply::Completed
                : record.GetApplied()
                    ? EReporterReply::Applied
                    : EReporterReply::Release;
            return true;
        }
        // Schema changes need the complete current roster. A checksum counts
        // the partitions at publication, including workers that start later.
        if (!schema.HasChecksumCheckpoint() && !Self->CompleteWorkerSets.contains(key)) {
            YDB_LOG_NOTICE_CTX(ctx, "Schema report before complete worker set is ready",
                {"worker", id});
            return true;
        }
        auto* barrierPtr = FindOrCreateBarrier(id, schema, key, db, ctx);
        if (!barrierPtr) {
            return true;
        }

        auto& barrier = *barrierPtr;
        const auto relation = CompareSchemaChanges(schema, barrier.Schema);
        if (relation == ESchemaChangeRelation::Same && barrier.ExpectedWorkers.contains(id)) {
            if (schema.HasIndexes()) {
                barrier.IndexMetadataWorkers.insert(id);
            } else {
                barrier.IndexMetadataWorkers.erase(id);
            }

            db.Table<Schema::SchemaBarrierWorkers>()
                .Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Update(
                    NIceDb::TUpdate<Schema::SchemaBarrierWorkers::IndexMetadata>(schema.HasIndexes()));

            const auto phase = barrier.Phase;
            const bool pastCollection = phase != ESchemaBarrierPhase::Collecting && phase != ESchemaBarrierPhase::Error;
            const bool missingIndexes = !barrier.Schema.HasIndexes() && schema.HasIndexes();
            if (pastCollection && missingIndexes) {
                // A barrier written by an older controller may already have
                // left collection without the index snapshot. Reconcile it
                // before accepting another report or releasing its workers.
                barrier.Schema.MutableIndexes()->CopyFrom(schema.GetIndexes());
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(barrier.Schema.SerializeAsString())
                );
                RemoveDroppedIndexTargets(key, barrier.Schema, db);
                if (barrier.Phase != ESchemaBarrierPhase::FlushingTarget) {
                    const bool oldAlterMayBeActive = barrier.Phase == ESchemaBarrierPhase::Altering;
                    barrier.Phase = ESchemaBarrierPhase::Altering;
                    // Workers may have advanced their durable topic offsets.
                    // Their apply and completion acknowledgements cannot be
                    // replayed from the original schema record.
                    // An active alter may already own a DDL transaction; keep
                    // its id so the replacement waits for its completion.
                    if (!oldAlterMayBeActive) {
                        barrier.DstAlterTxId = 0;
                    }

                    db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                        NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
                        NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(barrier.DstAlterTxId)
                    );
                    RestartAlter = true;
                }
            }
        }

        if (RestartAlter && GetSchemaReportStage(record) != ESchemaReportStage::Observed) {
            return true;
        }

        switch (GetSchemaReportStage(record)) {
        case ESchemaReportStage::Completed:
            HandleCompletedReport(id, relation, barrier, record, db, ctx);
            break;
        case ESchemaReportStage::Applied:
            HandleAppliedReport(id, relation, barrier, record, db, ctx);
            break;
        case ESchemaReportStage::Observed:
            HandleObservedReport(id, relation, barrier, key, record, db, ctx);
            break;
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (ProgressReplication) {
            const auto id = TWorkerId::Parse(Event->Get()->Record.GetWorker());
            if (auto replication = Self->Find(id.ReplicationId())) {
                replication->Progress(ctx);
            }
            return;
        }

        const auto& record = Event->Get()->Record;
        const auto id = TWorkerId::Parse(record.GetWorker());
        if (RestartAlter) {
            Self->StopSchemaChangeDstAlter({id.ReplicationId(), id.TargetId()}, ctx);
        }

        if (ProgressRemovedIndexes) {
            if (auto replication = Self->Find(id.ReplicationId())) {
                replication->Progress(ctx);
            }
        }

        if (ReporterReply != EReporterReply::None) {
            const bool applied = ReporterReply == EReporterReply::Applied
                || ReporterReply == EReporterReply::Completed;
            const bool completed = ReporterReply == EReporterReply::Completed;
            Self->SendSchemaChangeResult(id, record.GetSchema(), record.GetOffset(), applied, completed, ctx);
        }

        Self->ProgressChecksumsAndAlters(ctx);
        if (ReporterReply == EReporterReply::Release) {
            return;
        }

        Self->RunTxIndexBuild(ctx);

        if (RecheckHeartbeats) {
            Self->RunTxHeartbeat(ctx);
        }

        if (StartTargetFlush) {
            Self->StartSchemaChangeTargetFlush({id.ReplicationId(), id.TargetId()}, ctx);
        }
    }
};

void TController::StartSchemaChangeDstAlter(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    if (ReplicationsWithSourceOffsetMismatch.contains(key.first) || SchemaChangeDstAlterers.contains(key)) {
        return;
    }

    const auto id = TWorkerId(key.first, key.second, 0);
    auto* target = FindTarget(id);
    auto replication = Find(key.first);
    auto it = SchemaBarriers.find(key);
    if (!target || !replication || it == SchemaBarriers.end() || it->second.ChecksumReplayPending) {
        return;
    }

    if (replication->GetState() == TReplication::EState::Removing) {
        return;
    }

    if (it->second.Schema.HasChecksumCheckpoint()) {
        const auto& control = it->second.Schema.GetChecksumCheckpoint().GetMeta();
        const TRowVersion version(control.GetSnapshotStep(), control.GetSnapshotTxId());
        if (const auto* attempt = ChecksumStates.at(key).Attempts.FindPtr(version)) {
            if (attempt->HasFinishedAtUs() || attempt->HasDestinationSnapshot()) {
                // The snapshot or terminal status is already durable. Just wake the target's pending barrier.
                it->second.ChecksumReplayPending = true;
                ctx.Send(ctx.SelfID, new TEvPrivate::TEvSchemaChangeDstAlterResult(key.first, key.second, 0));
            } else {
                const auto actor = ctx.Register(NChecksum::CreateSnapshot(
                    ctx.SelfID, replication->GetDatabase(), target->GetDstPath(), TInstant::MicroSeconds(attempt->GetDeadlineUs())));
                SchemaChangeDstAlterers.emplace(key, actor);
            }
        }
        return;
    }
    if (HasChecksumReads(key)) {
        return;
    }

    const bool global = IsGlobalConsistency(*replication);
    const TSchemaChangeDstAlterSettings settings{
        .TxId = it->second.DstAlterTxId,
        .RequireTargetFlush = global
            && !GlobalWriteTxs.GetAssignedTxIds().empty()
            && it->second.TargetFlushTxIds.empty(),
        .GlobalConsistency = global,
    };
    const auto actorId = ctx.Register(CreateSchemaChangeDstAlterer(ctx.SelfID, replication->GetSchemeShardId(),
        key.first, key.second, target->GetKind(), target->GetDstPathId(), it->second.Schema, settings));
    SchemaChangeDstAlterers.emplace(key, actorId);
}

void TController::StopSchemaChangeDstAlter(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    if (auto* barrier = SchemaBarriers.FindPtr(key)) {
        barrier->ChecksumReplayPending = false;
    }
    const auto it = SchemaChangeDstAlterers.find(key);
    if (it == SchemaChangeDstAlterers.end()) {
        return;
    }

    ctx.Send(it->second, new TEvents::TEvPoison());
    SchemaChangeDstAlterers.erase(it);
}

class TController::TTxSchemaChangeDstAlterTxId: public TTxBase {
    TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr Event;
    ui64 TxId = 0;

public:
    TTxSchemaChangeDstAlterTxId(TController* self, TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev)
        : TTxBase("TxSchemaChangeDstAlterTxId", self)
        , Event(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        auto it = Self->SchemaBarriers.find(key);
        auto alterer = Self->SchemaChangeDstAlterers.find(key);
        if (alterer == Self->SchemaChangeDstAlterers.end() || alterer->second != Event->Sender) {
            return true;
        }

        if (it == Self->SchemaBarriers.end() || it->second.Phase != ESchemaBarrierPhase::Altering) {
            return true;
        }

        TxId = it->second.DstAlterTxId;
        if (!TxId) {
            TxId = Event->Get()->TxId;
            it->second.DstAlterTxId = TxId;
            NIceDb::TNiceDb db(txc.DB);
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(it->second.Phase)),
                NIceDb::TUpdate<Schema::Targets::DstAlterTxId>(TxId));
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (TxId) {
            ctx.Send(Event->Sender, new TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved(TxId));
        }
    }
};

void TController::RunTxSchemaChangeDstAlterTxId(TEvPrivate::TEvSchemaChangeDstAlterTxId::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaChangeDstAlterTxId(this, ev), ctx);
}

void TController::StartSchemaChangeTargetFlush(const std::pair<ui64, ui64>& key, const TActorContext& ctx) {
    if (ReplicationsWithSourceOffsetMismatch.contains(key.first)) {
        return;
    }
    const auto barrierIt = SchemaBarriers.find(key);
    if (CommittingTxId || barrierIt == SchemaBarriers.end()) {
        return;
    }

    if (barrierIt->second.Phase != ESchemaBarrierPhase::FlushingTarget) {
        return;
    }

    auto& barrier = barrierIt->second;
    YDB_LOG_TRACE_CTX(ctx, "Start schema change target flush",
        {"replicationId", key.first},
        {"targetId", key.second},
        {"nextTxId", barrier.NextTargetFlushTxId},
        {"txIds", barrier.TargetFlushTxIds.size()});
    if (ActiveSchemaTargetFlush && *ActiveSchemaTargetFlush != key) {
        return;
    }

    if (barrier.NextTargetFlushTxId == barrier.TargetFlushTxIds.size()) {
        ActiveSchemaTargetFlush.reset();
        barrier.Phase = ESchemaBarrierPhase::Altering;
        StartSchemaChangeDstAlter(key, ctx);
        return;
    }

    const ui64 writeTxId = barrier.TargetFlushTxIds[barrier.NextTargetFlushTxId];
    auto replication = Find(key.first);
    auto* target = FindTarget(TWorkerId(key.first, key.second, 0));
    if (!replication || replication->GetState() == TReplication::EState::Removing) {
        return;
    }

    if (!target || SchemaTargetFlushes.contains(writeTxId)) {
        return;
    }

    ActiveSchemaTargetFlush = key;
    SchemaTargetFlushes.emplace(writeTxId, key);
    ctx.Send(MakeTxProxyID(), MakeCommitProposal(writeTxId, {target->GetDstPath()}).Release(), 0, writeTxId);
}

void TController::StopSchemaChangeTargetFlush(const std::pair<ui64, ui64>& key) {
    if (ActiveSchemaTargetFlush == key) {
        ActiveSchemaTargetFlush.reset();
    }

    for (auto it = SchemaTargetFlushes.begin(); it != SchemaTargetFlushes.end();) {
        if (it->second == key) {
            SchemaTargetFlushes.erase(it++);
        } else {
            ++it;
        }
    }
}

void TController::RunTxSchemaChangeReport(TEvService::TEvSchemaChangeReport::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaChangeReport(this, ev), ctx);
}

class TController::TTxSchemaChangeWorkerDataEnd: public TTxBase {
    const TWorkerId Id;
    bool Collected = false;

public:
    TTxSchemaChangeWorkerDataEnd(TController* self, const TWorkerId& id)
        : TTxBase("TxSchemaChangeWorkerDataEnd", self)
        , Id(id)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        const auto key = std::make_pair(Id.ReplicationId(), Id.TargetId());
        auto it = Self->SchemaBarriers.find(key);
        if (it == Self->SchemaBarriers.end() || it->second.Phase != ESchemaBarrierPhase::Collecting) {
            return true;
        }

        auto& barrier = it->second;
        if (!barrier.ExpectedWorkers.contains(Id) || barrier.ReportedWorkers.contains(Id)) {
            return true;
        }

        YDB_LOG_NOTICE_CTX(ctx, "Replace ended worker with its children in schema barrier",
            {"worker", Id});
        NIceDb::TNiceDb db(txc.DB);
        Self->AddReadingSchemaBarrierWorker(barrier, Id, db);
        Collected = Self->EraseSchemaBarrierWorker(Id, db, ctx);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Collected) {
            Self->StartCollectedSchemaBarrier(std::make_pair(Id.ReplicationId(), Id.TargetId()), ctx);
        }
    }
};

void TController::RunTxSchemaChangeWorkerDataEnd(const TWorkerId& id, const TActorContext& ctx) {
    const auto barrier = SchemaBarriers.find(std::make_pair(id.ReplicationId(), id.TargetId()));
    if (barrier == SchemaBarriers.end() || barrier->second.Phase != ESchemaBarrierPhase::Collecting) {
        return;
    }

    Execute(new TTxSchemaChangeWorkerDataEnd(this, id), ctx);
}

class TController::TTxSchemaChangeDstAlterResult : public TTxBase {
    TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr Event;
    TVector<TWorkerId> Release;
    THashMap<TWorkerId, ui64> ReleaseOffsets;
    NKikimrReplication::TSchemaChange Schema;
    bool AwaitPostSchemaHeartbeats = false;
    bool StartTargetFlush = false;
    bool RestartAlter = false;
    bool Failed = false;

    bool ResetsHeartbeats() const {
        const auto replication = Self->Find(Event->Get()->ReplicationId);
        return Event->Get()->IsSuccess() && !Event->Get()->RequiresTargetFlush
            && replication && IsGlobalConsistency(*replication);
    }

public:
    TTxSchemaChangeDstAlterResult(TController* self, TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev)
        : TTxBase("TxSchemaChangeDstAlterResult", self)
        , Event(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_CHANGE_REPORT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        auto it = Self->SchemaBarriers.find(key);
        if (it == Self->SchemaBarriers.end()) {
            return true;
        }
        const bool replay = Event->Sender == Self->SelfId();
        if (replay) {
            if (!it->second.ChecksumReplayPending) {
                return true;
            }
            it->second.ChecksumReplayPending = false;
        } else {
            const auto alterer = Self->SchemaChangeDstAlterers.find(key);
            if (alterer == Self->SchemaChangeDstAlterers.end() || alterer->second != Event->Sender) {
                return true;
            }
        }

        if (it->second.Phase != ESchemaBarrierPhase::Altering || it->second.DstAlterTxId != Event->Get()->DstAlterTxId) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        THashSet<TWorkerId> removedWorkerRows;
        if (ResetsHeartbeats()) {
            bool ready = true;
            for (const auto& id : Self->RemoveQueue) {
                auto row = db.Table<Schema::Workers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Select();
                if (!row.IsReady()) {
                    ready = false;
                } else if (!row.IsValid()) {
                    removedWorkerRows.insert(id);
                }
            }
            if (!ready) {
                return false;
            }
        }

        if (it->second.Schema.HasChecksumCheckpoint() && !replay) {
            Self->SaveChecksumSnapshot(key, Event->Get()->ChecksumSnapshot,
                Event->Get()->ChecksumSnapshotStatus, db, ctx.Now());
        }
        if (!Event->Get()->IsSuccess()) {
            auto replication = Self->Find(key.first);
            auto* target = replication ? replication->FindTarget(key.second) : nullptr;
            it->second.Phase = ESchemaBarrierPhase::Error;
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(ESchemaBarrierPhase::Error)));
            if (replication && replication->GetState() != TReplication::EState::Removing && target) {
                Failed = true;
                target->SetDstState(TReplication::EDstState::Error);
                target->SetIssue(TStringBuilder() << "Schema change error: " << Event->Get()->Error);
                replication->SetState(TReplication::EState::Error,
                    TStringBuilder() << "Error in target #" << target->GetId() << ": " << target->GetIssue());
                db.Table<Schema::Replications>().Key(key.first).Update(
                    NIceDb::TUpdate<Schema::Replications::State>(replication->GetState()),
                    NIceDb::TUpdate<Schema::Replications::Issue>(replication->GetIssue()));
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                    NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                    NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            }
            return true;
        }

        if (Event->Get()->RequiresTargetFlush) {
            auto& barrier = it->second;
            // The last global commit can complete while the alterer describes
            // the destination. Persist an alter restart if no writes remain.
            barrier.Phase = Self->GlobalWriteTxs.GetAssignedTxIds().empty()
                ? ESchemaBarrierPhase::Altering : ESchemaBarrierPhase::FlushingTarget;
            barrier.TargetFlushTxIds.clear();
            barrier.NextTargetFlushTxId = 0;
            NKikimrReplicationController::TSchemaBarrierFlushTxIds flushTxIds;
            for (const auto& [_, writeTxId] : Self->GlobalWriteTxs.GetAssignedTxIds()) {
                barrier.TargetFlushTxIds.push_back(writeTxId);
                flushTxIds.AddWriteTxIds(writeTxId);
            }
            db.Table<Schema::Targets>().Key(key.first, key.second).Update(
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(barrier.Phase)),
                NIceDb::TUpdate<Schema::Targets::SchemaBarrierFlushTxIds>(flushTxIds.SerializeAsString())
            );
            StartTargetFlush = !Self->GlobalWriteTxs.GetAssignedTxIds().empty();
            RestartAlter = !StartTargetFlush;
            return true;
        }

        auto replication = Self->Find(key.first);
        if (replication && it->second.Schema.HasIndexes()) {
            auto* base = replication->FindTarget(key.second);
            if (base && base->GetKind() == TReplication::ETargetKind::Table) {
                for (const auto& index : it->second.Schema.GetIndexes().GetItems()) {
                    if (index.GetType() != "GlobalSync") {
                        continue;
                    }

                    const auto src = CanonizePath(ChildPath(SplitPath(base->GetSrcPath()), index.GetName()));
                    bool exists = false;
                    for (const auto* target : replication->GetTargets()) {
                        exists |= target->GetKind() == TReplication::ETargetKind::IndexTable
                            && target->GetDstState() != TReplication::EDstState::Removing
                            && target->GetSrcIndexPath() == src;
                    }
                    if (exists) {
                        continue;
                    }

                    const auto dst = CanonizePath(ChildPath(SplitPath(base->GetDstPath()),
                        {index.GetName(), "indexImplTable"}));
                    auto config = std::make_shared<TTargetIndexTable::TIndexTableConfig>(src, dst, false);
                    const auto tid = replication->AddTarget(TReplication::ETargetKind::IndexTable, config);
                    replication->FindTarget(tid)->SetIndexBuild(true);
                    auto& build = Self->IndexBuilds[{key.first, tid}];
                    build.SetPhase(NKikimrReplication::TIndexBuildState::FILLING);
                    build.SetSnapshotTxId(it->second.DstAlterTxId);
                    db.Table<Schema::Targets>().Key(key.first, tid).Update(
                        NIceDb::TUpdate<Schema::Targets::Kind>(TReplication::ETargetKind::IndexTable),
                        NIceDb::TUpdate<Schema::Targets::SrcPath>(src),
                        NIceDb::TUpdate<Schema::Targets::DstPath>(dst),
                        NIceDb::TUpdate<Schema::Targets::IndexBuild>(build.SerializeAsString())
                    );
                }
                db.Table<Schema::Replications>().Key(key.first).Update(
                    NIceDb::TUpdate<Schema::Replications::NextTargetId>(replication->GetNextTargetId())
                );
            }
        }

        AwaitPostSchemaHeartbeats = replication && IsGlobalConsistency(*replication);
        it->second.Phase = AwaitPostSchemaHeartbeats
            ? ESchemaBarrierPhase::Verifying
            : ESchemaBarrierPhase::Applied;
        Schema.CopyFrom(it->second.Schema);
        Release.assign(it->second.ExpectedWorkers.begin(), it->second.ExpectedWorkers.end());
        ReleaseOffsets = it->second.WorkerOffsets;
        db.Table<Schema::Targets>().Key(key.first, key.second).Update(
            NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(static_cast<ui8>(it->second.Phase)));

        if (AwaitPostSchemaHeartbeats) {
            // Require a quorum strictly newer than the schema DDL. Persisting
            // the reset prevents recovery from accepting the old quorum.
            Self->WorkersWithHeartbeat.clear();
            Self->WorkersByHeartbeat.clear();
            for (auto& [workerId, worker] : Self->Workers) {
                worker.ClearHeartbeat();
                if (removedWorkerRows.contains(workerId)) {
                    continue;
                }
                db.Table<Schema::Workers>()
                    .Key(workerId.ReplicationId(), workerId.TargetId(), workerId.WorkerId())
                    .Update(
                        NIceDb::TUpdate<Schema::Workers::HeartbeatVersionStep>(0),
                        NIceDb::TUpdate<Schema::Workers::HeartbeatVersionTxId>(0));
            }
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        const auto key = std::make_pair(Event->Get()->ReplicationId, Event->Get()->TargetId);
        const auto alterer = Self->SchemaChangeDstAlterers.find(key);
        if (alterer != Self->SchemaChangeDstAlterers.end() && alterer->second == Event->Sender) {
            Self->SchemaChangeDstAlterers.erase(alterer);
        }

        if (RestartAlter) {
            Self->StartSchemaChangeDstAlter(key, ctx);
            return;
        }

        if (StartTargetFlush) {
            Self->StartSchemaChangeTargetFlush(key, ctx);
            return;
        }

        if (Failed) {
            if (auto replication = Self->Find(Event->Get()->ReplicationId)) {
                replication->Progress(ctx);
            }
        }

        if (auto replication = Self->Find(key.first)) {
            replication->Progress(ctx);
        }

        for (const auto& id : Release) {
            Self->SendSchemaChangeResult(id, Schema, ReleaseOffsets.at(id), false, false, ctx);
        }

        for (const auto& [key, barrier] : Self->SchemaBarriers) {
            if (barrier.Phase == ESchemaBarrierPhase::FlushingTarget) {
                Self->StartSchemaChangeTargetFlush(key, ctx);
            }
        }

        Self->ProgressChecksumsAndAlters(ctx);
        Self->RunTxIndexBuild(ctx);

        Self->RunTxHeartbeat(ctx);
    }
};

void TController::RunTxSchemaChangeDstAlterResult(TEvPrivate::TEvSchemaChangeDstAlterResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaChangeDstAlterResult(this, ev), ctx);
}

} // NKikimr::NReplication::NController
