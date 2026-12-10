#include "controller_impl.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tx/replication/controller/protos/checksum.pb.h>

#include <ydb/public/api/protos/ydb_issue_message.pb.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr::NReplication::NController {
namespace {

using TAttempt = NKikimrReplicationController::TCdcChecksumAttempt;
using TKey = std::pair<ui64, ui64>;

bool SameAlgorithm(const NKikimrChangeExchange::TCdcChecksumMetadata& lhs, const NKikimrChangeExchange::TCdcChecksumMetadata& rhs) {
    return lhs.GetAlgorithm() == rhs.GetAlgorithm() && lhs.GetAlgorithmVersion() == rhs.GetAlgorithmVersion();
}

bool SupportsChecksum(const TReplication::ITarget& target) {
    using EKind = TReplication::ETargetKind;
    // Ordinary and unique synchronous indexes use the logical index as their source path.
    return !target.IsIndexBuild() &&
           (target.GetKind() == EKind::Table || (target.GetKind() == EKind::IndexTable && !target.GetConfig()->GetSrcIsImpl()));
}

void WriteAttempt(NIceDb::TNiceDb& db, const TKey& key, TRowVersion version, const TAttempt& attempt) {
    using T = TControllerSchema::ChecksumResults;
    db.Table<T>().Key(key.first, key.second, version.Step, version.TxId).Update<T::Attempt>(attempt.SerializeAsString());
}

}

struct TController::TTargetChecksums::TRecords {
    // Keep the newest attempt for replay detection and DescribeReplication.
    TAttempts Attempts;
    TResults Results;
};

TController::TTargetChecksums::TTargetChecksums()
    : Records(std::make_unique<TRecords>())
{
}

TController::TTargetChecksums::~TTargetChecksums() = default;

const TController::TTargetChecksums::TAttempts& TController::TTargetChecksums::GetAttempts() const {
    return Records->Attempts;
}

const TController::TTargetChecksums::TResults& TController::TTargetChecksums::GetResults() const {
    return Records->Results;
}

bool TController::TTargetChecksums::Matches(const NKikimrReplicationController::TChecksumComparison& result) {
    return result.GetSourceRowCount() == result.GetDestinationRowCount() && result.GetSourceHash() == result.GetDestinationHash();
}

void TController::TTargetChecksums::RestoreAttempt(TRowVersion version, const TString& data) {
    Y_ENSURE(Records->Attempts[version].ParseFromString(data));
}

void TController::TTargetChecksums::RestoreResult(TRowVersion version, const TString& data) {
    Y_ENSURE(Records->Results[version].ParseFromString(data));
}

void TController::TTargetChecksums::Remove(const TKey& key, NIceDb::TNiceDb& db) const {
    for (const auto& [version, _] : Records->Attempts) {
        db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId).Delete();
    }
    for (const auto& [version, _] : Records->Results) {
        if (!Records->Attempts.contains(version)) {
            db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId).Delete();
        }
    }
}

void TController::TTargetChecksums::PruneResults(const TKey& key, NIceDb::TNiceDb& db) {
    const auto limit = AppData()->ReplicationConfig.GetChecksumHistoryLimit();
    while (limit && Records->Results.size() > limit) {
        const auto oldest = Records->Results.begin();
        auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, oldest->first.Step, oldest->first.TxId);
        if (Records->Attempts.contains(oldest->first)) {
            row.UpdateToNull<Schema::ChecksumResults::Result>();
        } else {
            row.Delete();
        }
        Records->Results.erase(oldest);
    }
}

// Collect the changes made by one controller transaction to the durable attempt.
struct TController::TChecksumAttempt {
    TAttempt& State;
    bool Changed = false;

    void Fail(Ydb::StatusIds::StatusCode status, const TString& issue) {
        State.SetLocalStatus(status);
        State.AddIssues()->set_message(issue);
        Changed = true;
    }

    void RegisterCheckpoint(const NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint) {
        if (!State.HasCheckpoint()) {
            *State.MutableCheckpoint() = checkpoint;
            Changed = true;
        } else if (!SameAlgorithm(State.GetCheckpoint().GetMeta(), checkpoint.GetMeta())) {
            Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting checksum checkpoint metadata");
        }
    }

    void RegisterSourceResult(const NKikimrChangeExchange::TCdcChecksumResult& result) {
        if (State.HasCheckpoint() && !SameAlgorithm(State.GetCheckpoint().GetMeta(), result.GetMeta())) {
            Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting checksum result metadata");
        } else if (!State.HasSourceResult()) {
            *State.MutableSourceResult() = result;
            Changed = true;
        } else if (!google::protobuf::util::MessageDifferencer::Equals(State.GetSourceResult(), result)) {
            Fail(Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting duplicate checksum result");
        }
    }

    void RegisterDestinationResult(const NChecksum::TEvResult& result) {
        State.SetLocalStatus(result.Status);
        auto& checksum = *State.MutableDestinationChecksum();
        checksum.SetRowCount(result.Checksum.RowCount);
        checksum.SetHash(result.Checksum.Hash);
        NYql::IssuesToMessage(result.Issues, State.MutableIssues());
        Changed = true;
    }

    void RegisterSnapshot(TRowVersion snapshot, Ydb::StatusIds::StatusCode status) {
        if (State.HasDestinationSnapshot()) {
            return;
        }
        if (status == Ydb::StatusIds::SUCCESS) {
            // Even a finished attempt needs to discard a snapshot acquired during cancellation.
            snapshot.ToProto(State.MutableDestinationSnapshot());
            Changed = true;
        } else if (!State.HasFinishedAtUs()) {
            Fail(status, "Cannot retain destination checksum snapshot");
        }
    }

    bool TryFinish(const TReplication& replication, TInstant now) {
        if (State.HasFinishedAtUs()) {
            return false;
        }
        const auto& source = State.GetSourceResult();
        if (replication.GetConfig().GetConsistencySettings().HasGlobal()) {
            Fail(Ydb::StatusIds::UNSUPPORTED, "Destination checksum comparisons are unsupported for GLOBAL replication");
        } else if (replication.GetDesiredState() == TReplication::EState::Paused ||
                   replication.GetDesiredState() == TReplication::EState::Done) {
            Fail(Ydb::StatusIds::ABORTED, "Checksum aborted by replication state switch");
        } else if (State.HasSourceResult() && source.GetStatus() != Ydb::StatusIds::SUCCESS) {
            State.SetLocalStatus(source.GetStatus());
            *State.MutableIssues() = source.GetIssues();
        } else if (now.MicroSeconds() >= State.GetDeadlineUs()) {
            Fail(Ydb::StatusIds::TIMEOUT, "CDC checksum attempt expired");
        }

        const auto status = State.GetLocalStatus();
        if (status == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED || (status == Ydb::StatusIds::SUCCESS && !State.HasSourceResult())) {
            return false;
        }
        State.SetFinishedAtUs(now.MicroSeconds());
        Changed = true;
        return true;
    }

    NKikimrReplicationController::TChecksumComparison MakeComparison() const {
        const auto& source = State.GetSourceResult().GetChecksum();
        const auto& destination = State.GetDestinationChecksum();
        const auto& snapshot = State.GetDestinationSnapshot();
        NKikimrReplicationController::TChecksumComparison result;
        result.SetSourceRowCount(source.GetRowCount());
        result.SetSourceHash(source.GetHash());
        result.SetDestinationRowCount(destination.GetRowCount());
        result.SetDestinationHash(destination.GetHash());
        result.SetDestinationStep(snapshot.GetStep());
        result.SetDestinationTxId(snapshot.GetTxId());
        result.SetFinishedAtUs(State.GetFinishedAtUs());
        result.SetAlgorithm(State.GetCheckpoint().GetMeta().GetAlgorithm());
        return result;
    }
};

TAttempt* TController::TTargetChecksums::FindOrCreateAttempt(TRowVersion version, TInstant now, bool create) {
    auto& attempts = Records->Attempts;
    if (auto* stored = attempts.FindPtr(version)) {
        return stored;
    }
    // Older reports can be replayed after their finished attempt is collected.
    if (!create || (!attempts.empty() && version < attempts.rbegin()->first)) {
        return nullptr;
    }
    auto& stored = attempts[version];
    stored.SetDeadlineUs((now + TDuration::Hours(1)).MicroSeconds());
    return &stored;
}

void TController::SaveChecksumAttempt(const TKey& key, TRowVersion version, TChecksumAttempt attempt, NIceDb::TNiceDb& db, TInstant now) {
    if (attempt.TryFinish(*Find(key.first), now)) {
        if (attempt.State.GetLocalStatus() == Ydb::StatusIds::SUCCESS) {
            auto& checksums = ChecksumStates.at(key);
            auto& result = checksums.Records->Results[version];
            result = attempt.MakeComparison();
            db.Table<Schema::ChecksumResults>()
                .Key(key.first, key.second, version.Step, version.TxId)
                .Update<Schema::ChecksumResults::Result>(result.SerializeAsString());
            checksums.PruneResults(key, db);
        } else {
            TabletCounters->Cumulative()[COUNTER_TABLE_CHECKSUM_FAILURES] += 1;
        }
    }
    if (attempt.Changed) {
        WriteAttempt(db, key, version, attempt.State);
    }
}

void TController::ObserveChecksumResult(const TKey& key, const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db, TInstant now) {
    const auto version = TRowVersion::FromProto(schema.GetVersion());
    const auto& result = schema.GetChecksumResult();
    // A terminal source failure can be recorded even without a checkpoint report.
    auto* stored = ChecksumStates[key].FindOrCreateAttempt(version, now, result.GetStatus() != Ydb::StatusIds::SUCCESS);
    if (stored && !stored->HasFinishedAtUs()) {
        TChecksumAttempt attempt{ *stored };
        attempt.RegisterSourceResult(result);
        SaveChecksumAttempt(key, version, attempt, db, now);
    }
}

TController::ECheckpointReport TController::ObserveChecksumCheckpoint(
    const TKey& key, const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db, TInstant now) {
    const auto version = TRowVersion::FromProto(schema.GetVersion());
    auto* stored = ChecksumStates[key].FindOrCreateAttempt(version, now, true);
    if (!stored) {
        return ECheckpointReport::ReplyToWorker;
    }
    if (!stored->HasFinishedAtUs()) {
        TChecksumAttempt attempt{ *stored };
        if (!stored->HasCheckpoint()) {
            auto* target = FindTarget(TWorkerId(key.first, key.second, 0));
            if (!AppData()->FeatureFlags.GetEnableChecksumTable() || !AppData()->FeatureFlags.GetEnableAsyncReplicationChecksumCheck() ||
                !target || !SupportsChecksum(*target)) {
                attempt.Fail(Ydb::StatusIds::UNSUPPORTED, "Checksum comparisons are disabled or unsupported for this target");
            }
        }
        attempt.RegisterCheckpoint(schema.GetChecksumCheckpoint());
        SaveChecksumAttempt(key, version, attempt, db, now);
    }

    const auto barrier = SchemaBarriers.find(key);
    if (!stored->HasFinishedAtUs() || (barrier != SchemaBarriers.end() && barrier->second.Schema.HasChecksumCheckpoint() &&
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
            for (auto& [version, attempt] : state->Records->Attempts) {
                if (!attempt.HasFinishedAtUs()) {
                    SaveChecksumAttempt(key, version, { attempt }, db, now);
                    aborted = true;
                }
            }
        }
    }
    return aborted;
}

bool TController::HasChecksumReads(const TKey& key) const {
    const auto it = ChecksumStates.find(key);
    if (it == ChecksumStates.end()) {
        return false;
    }

    for (const auto& [_, attempt] : it->second.Records->Attempts) {
        if (!attempt.HasFinishedAtUs() && attempt.HasDestinationSnapshot() && !attempt.GetDestinationSnapshotReleased() &&
            attempt.GetLocalStatus() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED)
        {
            return true;
        }
    }
    return false;
}

bool TController::TTargetChecksums::ShouldReleaseBarrier(const TSchemaBarrier& barrier) const {
    if (!barrier.Schema.HasChecksumCheckpoint()) {
        return false;
    }

    const auto* attempt = Records->Attempts.FindPtr(TRowVersion::FromProto(barrier.Schema.GetVersion()));
    return attempt && attempt->HasFinishedAtUs() &&
           (barrier.Phase == ESchemaBarrierPhase::Collecting ||
               (barrier.Phase == ESchemaBarrierPhase::Applied && attempt->GetLocalStatus() != Ydb::StatusIds::SUCCESS));
}

void TController::ProgressChecksumsAndAlters(const TActorContext& ctx) {
    ui64 inProgress = 0;
    ui64 matches = 0;
    ui64 mismatches = 0;
    bool needsTimer = false;

    for (auto it = ChecksumQueries.begin(); it != ChecksumQueries.end();) {
        auto state = ChecksumStates.find(it->second.Target);
        auto* attempt = state == ChecksumStates.end() ? nullptr : state->second.Records->Attempts.FindPtr(it->second.SourceSnapshot);
        const auto replication = Find(it->second.Target.first);
        if (!attempt || attempt->HasFinishedAtUs() || !replication || replication->GetState() == TReplication::EState::Removing) {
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

        if (!checksums.Records->Results.empty()) {
            const bool matched = TTargetChecksums::Matches(checksums.Records->Results.rbegin()->second);
            matches += matched;
            mismatches += !matched;
        }

        const auto* barrier = SchemaBarriers.FindPtr(key);
        needsTimer |= checksums.Records->Attempts.size() > 1 || (barrier && checksums.ShouldReleaseBarrier(*barrier));
        for (const auto& [version, attempt] : checksums.Records->Attempts) {
            if (!attempt.HasFinishedAtUs()) {
                ++inProgress;
                needsTimer = true;
            }

            if (!attempt.HasDestinationSnapshot() || attempt.GetDestinationSnapshotReleased()) {
                continue;
            }
            needsTimer = true;
            if (attempt.HasFinishedAtUs() || attempt.GetLocalStatus() != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED) {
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
            settings.Snapshot = TRowVersion::FromProto(attempt.GetDestinationSnapshot());
            settings.Algorithm = attempt.GetCheckpoint().GetMeta().GetAlgorithm();
            settings.Deadline = TInstant::MicroSeconds(attempt.GetDeadlineUs());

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
        auto* state = Self->ChecksumStates.FindPtr(Key);
        auto* stored = state ? state->Records->Attempts.FindPtr(Version) : nullptr;
        if (!stored) {
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        const auto* actor = Self->SchemaChangeDstAlterers.FindPtr(Key);
        if (Event) {
            if (!actor || *actor != Event->Sender) {
                return true;
            }
            TChecksumAttempt attempt{ *stored };
            attempt.RegisterSnapshot(Event->Get()->Snapshot, Event->Get()->Status);
            Self->SaveChecksumAttempt(Key, Version, attempt, db, ctx.Now());
        } else if (actor || (!stored->HasDestinationSnapshot() && !stored->HasFinishedAtUs())) {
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
    if (const auto* attempt = ChecksumStates.at(key).GetAttempts().FindPtr(version)) {
        if (attempt->HasFinishedAtUs() || attempt->HasDestinationSnapshot()) {
            // Recover an Altering barrier using its durable outcome, including a failure without a snapshot.
            Execute(new TTxChecksumSnapshot(this, key, version), ctx);
        } else {
            const auto actor =
                ctx.Register(NChecksum::CreateSnapshot(ctx.SelfID, database, path, TInstant::MicroSeconds(attempt->GetDeadlineUs())));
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

            auto state = Self->ChecksumStates.find(query->second.Target);
            if (state != Self->ChecksumStates.end()) {
                auto* attempt = state->second.Records->Attempts.FindPtr(query->second.SourceSnapshot);
                if (attempt && !attempt->HasFinishedAtUs()) {
                    TChecksumAttempt update{ *attempt };
                    update.RegisterDestinationResult(*Result->Get());
                    Self->SaveChecksumAttempt(query->second.Target, query->second.SourceSnapshot, update, db, ctx.Now());
                }
            }
        }

        for (auto& [key, checksums] : Self->ChecksumStates) {
            if (!Self->FindTarget(TWorkerId(key.first, key.second, 0))) {
                continue;
            }

            const auto replication = Self->Find(key.first);
            const bool global = replication->GetConfig().GetConsistencySettings().HasGlobal();
            for (auto& [version, attempt] : checksums.Records->Attempts) {
                if (!attempt.HasFinishedAtUs() && (global || ctx.Now().MicroSeconds() >= attempt.GetDeadlineUs())) {
                    Self->SaveChecksumAttempt(key, version, { attempt }, db, ctx.Now());
                }
            }
            checksums.PruneResults(key, db);

            auto barrier = Self->SchemaBarriers.find(key);
            if (barrier != Self->SchemaBarriers.end() && checksums.ShouldReleaseBarrier(barrier->second)) {
                // A departed partition may never report completion. Later arrivals use the durable terminal attempt.
                for (const auto& [id, offset] : barrier->second.WorkerOffsets) {
                    Release.emplace_back(id, barrier->second.Schema, offset);
                }

                for (const auto& id : barrier->second.ExpectedWorkers) {
                    db.Table<Schema::SchemaBarrierWorkers>().Key(id.ReplicationId(), id.TargetId(), id.WorkerId()).Delete();
                }
                db.Table<Schema::Targets>().Key(key.first, key.second).Update(NIceDb::TUpdate<Schema::Targets::SchemaBarrierPhase>(0),
                    NIceDb::TUpdate<Schema::Targets::SchemaBarrierChange>(TString()));
                Self->SchemaBarriers.erase(barrier);
            }

            for (auto it = checksums.Records->Attempts.begin(); it != checksums.Records->Attempts.end();) {
                auto& [version, attempt] = *it;
                if (attempt.HasDestinationSnapshot() && !attempt.GetDestinationSnapshotReleased() && (attempt.HasFinishedAtUs() ||
                    attempt.GetLocalStatus() != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED))
                {
                    const auto* target = replication->FindTarget(key.second);
                    Discard.emplace_back(replication->GetDatabase(), target->GetDstPath(),
                        TRowVersion::FromProto(attempt.GetDestinationSnapshot()));

                    // Local completion is already durable. If the discard is
                    // lost on restart, bounded snapshot retention cleans it up.
                    attempt.SetDestinationSnapshotReleased(true);
                    WriteAttempt(db, key, version, attempt);
                }

                const auto activeBarrier = Self->SchemaBarriers.find(key);
                if (version != checksums.Records->Attempts.rbegin()->first && attempt.HasFinishedAtUs() &&
                    (activeBarrier == Self->SchemaBarriers.end() || !activeBarrier->second.Schema.HasChecksumCheckpoint() ||
                        TRowVersion::FromProto(activeBarrier->second.Schema.GetVersion()) != version))
                {
                    auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId);
                    if (checksums.Records->Results.contains(version)) {
                        row.UpdateToNull<Schema::ChecksumResults::Attempt>();
                    } else {
                        row.Delete();
                    }
                    it = checksums.Records->Attempts.erase(it);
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
