#include "controller_impl.h"
#include "replica_checksum_table_proto.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <util/generic/algorithm.h>

namespace NKikimr::NReplication::NController {
namespace {

using TKey = std::pair<ui64, ui64>;

TReplicaChecksumDestinationResult ToDstResult(NChecksum::TEvResult& result) {
    return { result.Status, std::move(result.Checksum), std::move(result.Issues) };
}

bool SupportsChecksum(const TReplication::ITarget& target) {
    using EKind = TReplication::ETargetKind;
    // Ordinary and unique synchronous indexes use the logical index as their source path.
    return !target.IsIndexBuild() &&
           (target.GetKind() == EKind::Table || (target.GetKind() == EKind::IndexTable && !target.GetConfig()->GetSrcIsImpl()));
}

void CheckReplicationState(const TReplication& replication, TReplicaChecksumTable& check, TInstant now) {
    if (replication.GetConfig().GetConsistencySettings().HasGlobal()) {
        check.Fail(Ydb::StatusIds::UNSUPPORTED, "Destination checksum comparisons are unsupported for GLOBAL replication", now);
    } else if (replication.GetDesiredState() == TReplication::EState::Paused || replication.GetDesiredState() == TReplication::EState::Done) {
        check.Fail(Ydb::StatusIds::ABORTED, "Checksum aborted by replication state switch", now);
    }
}
}

TReplicaChecksumTable* TController::TTargetChecksums::FindOrCreateCheck(TRowVersion version, TInstant now, bool create) {
    if (auto* check = Checks.FindPtr(version)) {
        return CheckStateVersions.contains(version) ? check : nullptr;
    }
    // Older reports can be replayed after their finished check is collected.
    if (!create || (!CheckStateVersions.empty() && version < *CheckStateVersions.rbegin())) {
        return nullptr;
    }
    CheckStateVersions.insert(version);
    return &Checks.try_emplace(version, version, now + TDuration::Hours(1)).first->second;
}

void TController::TTargetChecksums::RestoreCheck(TRowVersion version, const TString& data) {
    Checks.insert_or_assign(version, TReplicaChecksumTableProtoConverter::RestoreCheck(version, data));
    CheckStateVersions.insert(version);
}

void TController::TTargetChecksums::RestoreResult(TRowVersion version, const TString& data) {
    if (!CheckStateVersions.contains(version)) {
        Checks.insert_or_assign(version, TReplicaChecksumTableProtoConverter::RestoreComparison(version, data));
    }
    Results.insert(version);
}

void TController::TTargetChecksums::Remove(const TKey& key, NIceDb::TNiceDb& db) const {
    for (const auto& [version, _] : Checks) {
        db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId).Delete();
    }
}

void TController::TTargetChecksums::PruneResults(const TKey& key, NIceDb::TNiceDb& db) {
    const auto limit = AppData()->ReplicationConfig.GetChecksumHistoryLimit();
    while (limit && Results.size() > limit) {
        const auto oldest = *Results.begin();
        auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, oldest.Step, oldest.TxId);
        if (CheckStateVersions.contains(oldest)) {
            row.UpdateToNull<Schema::ChecksumResults::Result>();
        } else {
            row.Delete();
            Checks.erase(oldest);
        }
        Results.erase(Results.begin());
    }
}

TReplicaChecksumTable* TController::FindReplicaCheck(const TKey& key, TRowVersion version) {
    auto* state = ChecksumStates.FindPtr(key);
    return state ? state->Checks.FindPtr(version) : nullptr;
}

void TController::SaveChecksumChanges(const TKey& key, TReplicaChecksumTable& check, NIceDb::TNiceDb& db) {
    const auto changes = check.ExtractChanges();
    if (!changes.Updated) {
        return;
    }
    const auto version = check.GetSrcVersion();
    auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId);
    row.Update<Schema::ChecksumResults::ReplicaChecksumTable>(TReplicaChecksumTableProtoConverter::SerializeCheck(check));
    if (changes.Finished) {
        if (check.GetStatusCode() == Ydb::StatusIds::SUCCESS) {
            auto& checksums = ChecksumStates.at(key);
            row.Update<Schema::ChecksumResults::Result>(TReplicaChecksumTableProtoConverter::SerializeComparison(check));
            checksums.Results.insert(version);
            checksums.PruneResults(key, db);
        } else {
            TabletCounters->Cumulative()[COUNTER_TABLE_CHECKSUM_FAILURES] += 1;
        }
    }
}

void TController::ObserveChecksumResult(const TKey& key, const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db, TInstant now) {
    const auto version = TRowVersion::FromProto(schema.GetVersion());
    const auto& result = schema.GetChecksumResult();
    // A terminal source failure can be recorded even without a checkpoint report.
    auto* check = ChecksumStates[key].FindOrCreateCheck(version, now, result.GetStatus() != Ydb::StatusIds::SUCCESS);
    if (check && check->IsRunning()) {
        CheckReplicationState(*Find(key.first), *check, now);
        check->RegisterSrcResult(TReplicaChecksumTableProtoConverter::ParseSourceResult(result), now);
        SaveChecksumChanges(key, *check, db);
    }
}

TController::ECheckpointReport TController::ObserveChecksumCheckpoint(
    const TKey& key, const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db, TInstant now) {
    const auto version = TRowVersion::FromProto(schema.GetVersion());
    auto* check = ChecksumStates[key].FindOrCreateCheck(version, now, true);
    if (!check) {
        return ECheckpointReport::ReplyToWorker;
    }
    if (check->IsRunning()) {
        CheckReplicationState(*Find(key.first), *check, now);
        const bool first = !check->HasCheckpoint();
        const auto& metadata = schema.GetChecksumCheckpoint().GetMeta();
        check->RegisterCheckpoint(TReplicaChecksumTableProtoConverter::ParseMetadata(metadata), now);
        if (first) {
            const auto* target = FindTarget(TWorkerId(key.first, key.second, 0));
            if (!AppData()->FeatureFlags.GetEnableChecksumTable() || !AppData()->FeatureFlags.GetEnableAsyncReplicationChecksumCheck() ||
                !target || !SupportsChecksum(*target)) {
                check->Fail(Ydb::StatusIds::UNSUPPORTED, "Checksum comparisons are disabled or unsupported for this target", now);
            }
        }
        SaveChecksumChanges(key, *check, db);
    }

    const auto barrier = SchemaBarriers.find(key);
    if (check->IsRunning() || (barrier != SchemaBarriers.end() && barrier->second.Schema.HasChecksumCheckpoint() &&
                                  TRowVersion::FromProto(barrier->second.Schema.GetVersion()) == version))
    {
        return ECheckpointReport::ProcessBarrier;
    }
    return ECheckpointReport::ReplyToWorker;
}

bool TController::AbortChecksums(const TReplication& replication, NIceDb::TNiceDb& db, TInstant now) {
    bool aborted = false;
    for (auto* target : replication.GetTargets()) {
        const TKey key{replication.GetId(), target->GetId()};
        if (auto* state = ChecksumStates.FindPtr(key)) {
            for (const auto& version : state->CheckStateVersions) {
                auto& check = state->Checks.at(version);
                if (check.IsRunning()) {
                    CheckReplicationState(replication, check, now);
                    SaveChecksumChanges(key, check, db);
                    aborted = true;
                }
            }
        }
    }
    return aborted;
}

bool TController::HasChecksumReads(const TKey& key) const {
    if (const auto* state = ChecksumStates.FindPtr(key)) {
        for (const auto& version : state->CheckStateVersions) {
            if (state->Checks.at(version).GetStatus() == EReplicaCheckStatus::Scanning) {
                return true;
            }
        }
    }
    return false;
}

bool TController::TTargetChecksums::ShouldReleaseBarrier(const TSchemaBarrier& barrier) const {
    if (!barrier.Schema.HasChecksumCheckpoint()) {
        return false;
    }
    const auto* check = Checks.FindPtr(TRowVersion::FromProto(barrier.Schema.GetVersion()));
    return check && !check->IsRunning() &&
           (barrier.Phase == ESchemaBarrierPhase::Collecting ||
               (barrier.Phase == ESchemaBarrierPhase::Applied && check->GetStatusCode() != Ydb::StatusIds::SUCCESS));
}

void TController::ProgressChecksumsAndAlters(const TActorContext& ctx) {
    ui64 inProgress = 0;
    ui64 matches = 0;
    ui64 mismatches = 0;
    bool needsTimer = false;

    for (auto it = ChecksumQueries.begin(); it != ChecksumQueries.end();) {
        const auto* check = FindReplicaCheck(it->second.Target, it->second.SourceSnapshot);
        const auto replication = Find(it->second.Target.first);
        if (!check || !check->IsRunning() || !replication || replication->GetState() == TReplication::EState::Removing) {
            ctx.Send(it->first, new TEvents::TEvPoison());
            ChecksumQueries.erase(it++);
        } else {
            ++it;
        }
    }

    for (const auto& [key, checksums] : ChecksumStates) {
        auto replication = Find(key.first);
        auto* target = replication ? replication->FindTarget(key.second) : nullptr;
        if (!target || replication->GetState() == TReplication::EState::Removing) {
            continue;
        }

        if (!checksums.Results.empty()) {
            const bool matched = checksums.Checks.at(*checksums.Results.rbegin()).GetVerdict() == EChecksumVerdict::Match;
            matches += matched;
            mismatches += !matched;
        }

        const auto* barrier = SchemaBarriers.FindPtr(key);
        needsTimer |= checksums.CheckStateVersions.size() > 1 || (barrier && checksums.ShouldReleaseBarrier(*barrier));
        for (const auto& version : checksums.CheckStateVersions) {
            const auto& check = checksums.Checks.at(version);
            if (check.IsRunning()) {
                ++inProgress;
                needsTimer = true;
            }

            if (!check.HasRetainedSnapshot()) {
                continue;
            }
            needsTimer = true;
            if (check.GetStatus() != EReplicaCheckStatus::Scanning) {
                continue;
            }
            if (AnyOf(ChecksumQueries, [&](const auto& entry) {
                    return entry.second.Target == key && entry.second.SourceSnapshot == version;
                })) {
                continue;
            }

            NChecksum::TSettings settings;
            settings.Database = replication->GetDatabase();
            settings.Path = target->GetDstPath();
            settings.TableId = TTableId(target->GetDstPathId());
            settings.ShowPrivatePath = target->GetKind() == TReplication::ETargetKind::IndexTable;
            settings.Snapshot = *check.GetDstSnapshotVersion();
            settings.Algorithm = check.GetAlgorithm();
            settings.Deadline = check.GetDeadline();

            const auto actor = ctx.Register(NChecksum::CreateChecksum(ctx.SelfID, std::move(settings)));
            ChecksumQueries.emplace(actor, TChecksumQuery{ key, version });
        }
    }

    TabletCounters->Simple()[COUNTER_TABLE_CHECKSUM_OK] = matches;
    TabletCounters->Simple()[COUNTER_TABLE_CHECKSUM_MISMATCH] = mismatches;
    TabletCounters->Simple()[COUNTER_TABLE_CHECKSUM_IN_PROGRESS] = inProgress;

    if (needsTimer && !ChecksumTimerScheduled) {
        ChecksumTimerScheduled = true;
        ctx.Schedule(TDuration::Seconds(10), new TEvents::TEvWakeup());
    }

    for (const auto& [key, barrier] : SchemaBarriers) {
        if (barrier.Phase == ESchemaBarrierPhase::Altering) {
            StartSchemaChangeDstAlter(key, ctx);
        }
    }

    for (const auto replicationId : DeferredAlters) {
        MaybeResumeDeferredAlter(replicationId, ctx);
    }
}

class TController::TTxChecksumSnapshot: public TTxBase {
    const TKey Key;
    const TRowVersion Version;
    NChecksum::TEvSnapshot::TPtr Event;
    TSchemaBarrierRelease Release;

public:
    TTxChecksumSnapshot(TController* self, const TKey& key, TRowVersion version, NChecksum::TEvSnapshot::TPtr event = {})
        : TTxBase("TxChecksumSnapshot", self)
        , Key(key)
        , Version(version)
        , Event(std::move(event))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_CHECKSUM;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        auto* barrier = Self->SchemaBarriers.FindPtr(Key);
        if (!barrier || barrier->Phase != ESchemaBarrierPhase::Altering || !barrier->Schema.HasChecksumCheckpoint() ||
            TRowVersion::FromProto(barrier->Schema.GetVersion()) != Version || Self->ReplicationsWithSourceOffsetMismatch.contains(Key.first)) {
            return true;
        }
        auto* stored = Self->FindReplicaCheck(Key, Version);
        if (!stored) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto* actor = Self->SchemaChangeDstAlterers.FindPtr(Key);
        if (Event) {
            if (!actor || *actor != Event->Sender) {
                return true;
            }
            CheckReplicationState(*Self->Find(Key.first), *stored, ctx.Now());
            if (Event->Get()->Status == Ydb::StatusIds::SUCCESS) {
                stored->RegisterDstSnapshotVersion(Event->Get()->Snapshot, ctx.Now());
            } else if (!stored->GetDstSnapshotVersion()) {
                stored->Fail(Event->Get()->Status, "Cannot retain destination checksum snapshot", ctx.Now());
            }
            Self->SaveChecksumChanges(Key, *stored, db);
        } else if (actor || (!stored->GetDstSnapshotVersion() && stored->IsRunning())) {
            return true;
        }
        Release.Prepare(Key, *barrier, ESchemaBarrierPhase::Applied, db);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Event) {
            auto it = Self->SchemaChangeDstAlterers.find(Key);
            if (it != Self->SchemaChangeDstAlterers.end() && it->second == Event->Sender) {
                Self->SchemaChangeDstAlterers.erase(it);
            }
        }
        if (Release.Change.HasVersion()) {
            if (auto replication = Self->Find(Key.first)) {
                replication->Progress(ctx);
            }
            Release.Send(*Self, ctx);
            Self->ProgressChecksumsAndAlters(ctx);
            Self->RunTxIndexBuild(ctx);
            Self->RunTxHeartbeat(ctx);
        }
    }
};

void TController::StartChecksumSnapshot(
    const TKey& key, TRowVersion version, const TString& database, const TString& path, const TActorContext& ctx) {
    if (const auto* check = FindReplicaCheck(key, version)) {
        if (!check->IsRunning() || check->GetDstSnapshotVersion()) {
            // Recover an Altering barrier using its durable outcome, including a failure without a snapshot.
            Execute(new TTxChecksumSnapshot(this, key, version), ctx);
        } else {
            const auto actor = ctx.Register(NChecksum::CreateSnapshot(ctx.SelfID, database, path, check->GetDeadline()));
            SchemaChangeDstAlterers.emplace(key, actor);
        }
    }
}

void TController::Handle(NChecksum::TEvSnapshot::TPtr& ev, const TActorContext& ctx) {
    for (const auto& [key, actor] : SchemaChangeDstAlterers) {
        if (actor == ev->Sender) {
            if (const auto* barrier = SchemaBarriers.FindPtr(key); barrier && barrier->Schema.HasChecksumCheckpoint()) {
                Execute(new TTxChecksumSnapshot(this, key, TRowVersion::FromProto(barrier->Schema.GetVersion()), ev), ctx);
            }
            return;
        }
    }
}

class TController::TTxChecksum: public TTxBase {
    NChecksum::TEvResult::TPtr Result;
    TVector<std::tuple<TWorkerId, NKikimrReplication::TSchemaChange, ui64>> Release;
    TVector<std::tuple<TString, TString, TRowVersion>> Discard;

    void ReleaseBarrier(const TKey& key, const TSchemaBarrier& barrier, NIceDb::TNiceDb& db) {
        // A departed partition may never report completion. Later arrivals use the durable terminal check.
        for (const auto& [id, offset] : barrier.WorkerOffsets) {
            Release.emplace_back(id, barrier.Schema, offset);
        }
        Self->EraseSchemaBarrier(db, key);
    }

public:
    TTxChecksum(TController* self, NChecksum::TEvResult::TPtr result = {})
        : TTxBase("TxChecksum", self), Result(std::move(result)) {}

    TTxType GetTxType() const override { return TXTYPE_CHECKSUM; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        NIceDb::TNiceDb db(txc.DB);

        if (Result) {
            const auto query = Self->ChecksumQueries.find(Result->Sender);
            if (query == Self->ChecksumQueries.end()) {
                return true;
            }

            const auto& [key, version] = query->second;
            if (auto* check = Self->FindReplicaCheck(key, version); check && check->IsRunning()) {
                auto& result = *Result->Get();
                CheckReplicationState(*Self->Find(key.first), *check, ctx.Now());
                // Persist the scan and the release of its snapshot together below.
                check->RegisterDstResult(ToDstResult(result), ctx.Now());
            }
        }

        for (auto& [key, checksums] : Self->ChecksumStates) {
            if (!Self->FindTarget(TWorkerId(key.first, key.second, 0))) {
                continue;
            }

            const auto replication = Self->Find(key.first);
            checksums.PruneResults(key, db);
            auto barrier = Self->SchemaBarriers.find(key);
            for (auto it = checksums.CheckStateVersions.begin(); it != checksums.CheckStateVersions.end();) {
                const auto version = *it;
                auto& check = checksums.Checks.at(version);
                if (check.IsRunning()) {
                    CheckReplicationState(*replication, check, ctx.Now());
                    check.MaybeExpire(ctx.Now());
                }
                if (const auto snapshot = check.ReleaseSnapshotIfReady()) {
                    const auto* target = replication->FindTarget(key.second);
                    // If the discard is lost on restart, bounded snapshot retention cleans it up.
                    Discard.emplace_back(replication->GetDatabase(), target->GetDstPath(), *snapshot);
                }
                Self->SaveChecksumChanges(key, check, db);

                bool ownsBarrier = barrier != Self->SchemaBarriers.end() && barrier->second.Schema.HasChecksumCheckpoint() &&
                                   TRowVersion::FromProto(barrier->second.Schema.GetVersion()) == version;
                if (ownsBarrier && checksums.ShouldReleaseBarrier(barrier->second)) {
                    ReleaseBarrier(key, barrier->second, db);
                    barrier = Self->SchemaBarriers.end();
                    ownsBarrier = false;
                }
                if (version != *checksums.CheckStateVersions.rbegin() && !check.IsRunning() && !ownsBarrier) {
                    auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId);
                    if (checksums.Results.contains(version)) {
                        row.UpdateToNull<Schema::ChecksumResults::ReplicaChecksumTable>();
                    } else {
                        row.Delete();
                        checksums.Checks.erase(version);
                    }
                    it = checksums.CheckStateVersions.erase(it);
                } else {
                    ++it;
                }
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Result) {
            Self->ChecksumQueries.erase(Result->Sender);
        }

        for (const auto& [id, schema, offset] : Release) {
            Self->SendSchemaChangeResult(id, schema, offset, false, false, ctx);
        }

        for (const auto& [database, path, snapshot] : Discard) {
            NChecksum::DiscardSnapshot(ctx, database, path, snapshot);
        }

        Self->ProgressChecksumsAndAlters(ctx);
    }
};

void TController::Handle(NChecksum::TEvResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxChecksum(this, ev), ctx);
}

void TController::Handle(TEvents::TEvWakeup::TPtr&, const TActorContext& ctx) {
    ChecksumTimerScheduled = false;
    RunTxChecksum(ctx);
}

void TController::RunTxChecksum(const TActorContext& ctx) {
    Execute(new TTxChecksum(this), ctx);
}

}
