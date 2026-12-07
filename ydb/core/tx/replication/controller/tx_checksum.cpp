#include "controller_impl.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/public/api/protos/draft/ydb_replication.pb.h>
#include <ydb/public/api/protos/ydb_issue_message.pb.h>

#include <library/cpp/protobuf/interop/cast.h>
#include <util/generic/algorithm.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

namespace NKikimr::NReplication::NController {
namespace {

using TAttempt = NKikimrReplication::TCdcChecksumAttempt;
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

void Fail(TAttempt& attempt, Ydb::StatusIds::StatusCode status, const TString& error) {
    attempt.SetLocalStatus(status);
    attempt.AddIssues()->set_message(error);
}

void WriteAttempt(NIceDb::TNiceDb& db, const TKey& key, TRowVersion version, const TAttempt& attempt) {
    using T = TControllerSchema::ChecksumResults;
    db.Table<T>().Key(key.first, key.second, version.Step, version.TxId).Update<T::Attempt>(attempt.SerializeAsString());
}

}

TController::TTargetChecksums::~TTargetChecksums() = default;

TController::TTargetChecksums::TResult& TController::TTargetChecksums::MutableResult(TRowVersion version) {
    auto& result = Results[version];
    if (!result) {
        result = std::make_unique<TResult>();
    }
    return *result;
}

void TController::TTargetChecksums::PruneResults(const TKey& key, NIceDb::TNiceDb& db) {
    const auto limit = AppData()->ReplicationConfig.GetChecksumHistoryLimit();
    while (limit && Results.size() > limit) {
        const auto oldest = Results.begin();
        auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, oldest->first.Step, oldest->first.TxId);
        if (Attempts.contains(oldest->first)) {
            row.UpdateToNull<Schema::ChecksumResults::Result>();
        } else {
            row.Delete();
        }
        Results.erase(oldest);
    }
}

void TController::UpdateChecksumAttempt(const TKey& key, TRowVersion version, TAttempt& attempt, NIceDb::TNiceDb& db, TInstant now) {
    auto& checksums = ChecksumStates.at(key);
    const bool global = Find(key.first)->GetConfig().GetConsistencySettings().HasGlobal();
    const auto& source = attempt.GetSourceResult();
    if (global) {
        Fail(attempt, Ydb::StatusIds::UNSUPPORTED, "Destination checksum comparisons are unsupported for GLOBAL replication");
    } else if (attempt.HasSourceResult() && source.GetStatus() != Ydb::StatusIds::SUCCESS) {
        attempt.SetLocalStatus(source.GetStatus());
        *attempt.MutableIssues() = source.GetIssues();
    } else if (now.MicroSeconds() >= attempt.GetDeadlineUs()) {
        Fail(attempt, Ydb::StatusIds::TIMEOUT, "CDC checksum attempt expired");
    }

    const auto localStatus = attempt.GetLocalStatus();
    const bool failed = localStatus != Ydb::StatusIds::STATUS_CODE_UNSPECIFIED && localStatus != Ydb::StatusIds::SUCCESS;
    const bool completed = localStatus == Ydb::StatusIds::SUCCESS && attempt.HasSourceResult();
    if (failed || completed) {
        attempt.SetFinishedAtUs(now.MicroSeconds());
        if (failed) {
            TabletCounters->Cumulative()[COUNTER_TABLE_CHECKSUM_FAILURES] += 1;
        }
    }

    if (completed) {
        auto& result = checksums.MutableResult(version);
        auto& sourceChecksum = *result.mutable_source();
        sourceChecksum.set_row_count(source.GetChecksum().GetRowCount());
        sourceChecksum.set_hash(source.GetChecksum().GetHash());
        *result.mutable_destination() = attempt.GetDestinationChecksum();
        result.set_matches(sourceChecksum.row_count() == result.destination().row_count() && sourceChecksum.hash() == result.destination().hash());

        *result.mutable_finished_at() = NProtoInterop::CastToProto(now);
        result.mutable_source_snapshot()->set_plan_step(version.Step);
        result.mutable_source_snapshot()->set_tx_id(version.TxId);
        const auto& snapshot = attempt.GetDestinationSnapshot();
        result.mutable_destination_snapshot()->set_plan_step(snapshot.GetStep());
        result.mutable_destination_snapshot()->set_tx_id(snapshot.GetTxId());
        result.set_algorithm(attempt.GetCheckpoint().GetMeta().GetAlgorithm());

        db.Table<Schema::ChecksumResults>()
            .Key(key.first, key.second, version.Step, version.TxId)
            .Update<Schema::ChecksumResults::Result>(result.SerializeAsString());
    }

    WriteAttempt(db, key, version, attempt);
    checksums.PruneResults(key, db);
}

bool TController::ObserveChecksum(const TKey& key, const NKikimrReplication::TSchemaChange& schema, NIceDb::TNiceDb& db, TInstant now) {
    auto& attempts = ChecksumStates[key].Attempts;
    const auto version = TRowVersion::FromProto(schema.GetVersion());
    auto* attempt = attempts.FindPtr(version);
    if (!attempt && !attempts.empty() && version < attempts.rbegin()->first) {
        // An older checkpoint or result can be replayed after its finished attempt is collected.
        return true;
    }

    if (schema.HasChecksumResult()) {
        const auto& result = schema.GetChecksumResult();
        if (!attempt && result.GetStatus() != Ydb::StatusIds::SUCCESS) {
            // A terminal failure may arrive before the first checkpoint report.
            attempt = &attempts[version];
            attempt->SetDeadlineUs((now + TDuration::Hours(1)).MicroSeconds());
        }

        if (attempt && !attempt->HasFinishedAtUs()) {
            if (attempt->HasCheckpoint() && !SameAlgorithm(attempt->GetCheckpoint().GetMeta(), result.GetMeta())) {
                Fail(*attempt, Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting checksum result metadata");
            } else if (attempt->HasSourceResult() && attempt->GetSourceResult().SerializeAsString() != result.SerializeAsString()) {
                Fail(*attempt, Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting duplicate checksum result");
            } else {
                *attempt->MutableSourceResult() = result;
            }
            UpdateChecksumAttempt(key, version, *attempt, db, now);
        }
        return true;
    }

    const auto& checkpoint = schema.GetChecksumCheckpoint();
    if (!attempt) {
        attempt = &attempts[version];
        *attempt->MutableCheckpoint() = checkpoint;
        attempt->SetDeadlineUs((now + TDuration::Hours(1)).MicroSeconds());

        auto* target = FindTarget(TWorkerId(key.first, key.second, 0));
        if (!AppData()->FeatureFlags.GetEnableChecksumTable() || !AppData()->FeatureFlags.GetEnableAsyncReplicationChecksumCheck() || !target ||
            !SupportsChecksum(*target))
        {
            Fail(*attempt, Ydb::StatusIds::UNSUPPORTED, "Checksum comparisons are disabled or unsupported for this target");
        }
    } else if (!attempt->HasFinishedAtUs() && !SameAlgorithm(attempt->GetCheckpoint().GetMeta(), checkpoint.GetMeta())) {
        Fail(*attempt, Ydb::StatusIds::PRECONDITION_FAILED, "Conflicting checksum checkpoint metadata");
    }

    if (!attempt->HasFinishedAtUs()) {
        UpdateChecksumAttempt(key, version, *attempt, db, now);
    }

    const auto barrier = SchemaBarriers.find(key);
    return attempt->HasFinishedAtUs() && (barrier == SchemaBarriers.end() || !barrier->second.Schema.HasChecksumCheckpoint() ||
                                             TRowVersion::FromProto(barrier->second.Schema.GetVersion()) != version);
}

void TController::SaveChecksumSnapshot(const TKey& key, TRowVersion snapshot,
        Ydb::StatusIds::StatusCode status, NIceDb::TNiceDb& db, TInstant now) {
    const auto version = TRowVersion::FromProto(SchemaBarriers.at(key).Schema.GetVersion());
    auto& attempt = ChecksumStates.at(key).Attempts.at(version);
    if (!attempt.HasDestinationSnapshot() && !attempt.HasFinishedAtUs()) {
        if (status == Ydb::StatusIds::SUCCESS) {
            snapshot.ToProto(attempt.MutableDestinationSnapshot());
        } else {
            Fail(attempt, status, "Cannot retain destination checksum snapshot");
        }
        UpdateChecksumAttempt(key, version, attempt, db, now);
    }
}

bool TController::HasChecksumReads(const TKey& key) const {
    const auto it = ChecksumStates.find(key);
    if (it == ChecksumStates.end()) {
        return false;
    }

    for (const auto& [_, attempt] : it->second.Attempts) {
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

    const auto* attempt = Attempts.FindPtr(TRowVersion::FromProto(barrier.Schema.GetVersion()));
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
        auto* attempt = state == ChecksumStates.end() ? nullptr : state->second.Attempts.FindPtr(it->second.SourceSnapshot);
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

        if (!checksums.Results.empty()) {
            const bool matched = checksums.Results.rbegin()->second->matches();
            matches += matched;
            mismatches += !matched;
        }

        const auto* barrier = SchemaBarriers.FindPtr(key);
        needsTimer |= checksums.Attempts.size() > 1 || (barrier && checksums.ShouldReleaseBarrier(*barrier));
        for (const auto& [version, attempt] : checksums.Attempts) {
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

void TController::Handle(NChecksum::TEvSnapshot::TPtr& ev, const TActorContext& ctx) {
    for (const auto& [key, actor] : SchemaChangeDstAlterers) {
        if (actor != ev->Sender) {
            continue;
        }

        auto event = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(key.first, key.second, 0);
        event->ChecksumSnapshot = ev->Get()->Snapshot;
        event->ChecksumSnapshotStatus = ev->Get()->Status;
        ctx.Send(new IEventHandle(SelfId(), actor, event.Release()));
        return;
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
                auto* attempt = state->second.Attempts.FindPtr(query->second.SourceSnapshot);
                if (attempt && !attempt->HasFinishedAtUs()) {
                    attempt->SetLocalStatus(Result->Get()->Status);
                    auto& destination = *attempt->MutableDestinationChecksum();
                    destination.set_row_count(Result->Get()->Checksum.RowCount);
                    destination.set_hash(Result->Get()->Checksum.Hash);
                    NYql::IssuesToMessage(Result->Get()->Issues, attempt->MutableIssues());
                    Self->UpdateChecksumAttempt(query->second.Target, query->second.SourceSnapshot, *attempt, db, ctx.Now());
                }
            }
        }

        for (auto& [key, checksums] : Self->ChecksumStates) {
            if (!Self->FindTarget(TWorkerId(key.first, key.second, 0))) {
                continue;
            }

            const auto replication = Self->Find(key.first);
            const bool global = replication->GetConfig().GetConsistencySettings().HasGlobal();
            for (auto& [version, attempt] : checksums.Attempts) {
                if (!attempt.HasFinishedAtUs() && (global || ctx.Now().MicroSeconds() >= attempt.GetDeadlineUs())) {
                    Self->UpdateChecksumAttempt(key, version, attempt, db, ctx.Now());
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

            for (auto it = checksums.Attempts.begin(); it != checksums.Attempts.end();) {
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
                if (version != checksums.Attempts.rbegin()->first && attempt.HasFinishedAtUs() &&
                    (activeBarrier == Self->SchemaBarriers.end() || !activeBarrier->second.Schema.HasChecksumCheckpoint() ||
                        TRowVersion::FromProto(activeBarrier->second.Schema.GetVersion()) != version))
                {
                    auto row = db.Table<Schema::ChecksumResults>().Key(key.first, key.second, version.Step, version.TxId);
                    if (checksums.Results.contains(version)) {
                        row.UpdateToNull<Schema::ChecksumResults::Attempt>();
                    } else {
                        row.Delete();
                    }
                    it = checksums.Attempts.erase(it);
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
    Execute(new TTxChecksum(this), ctx);
}

}
