#include "controller_impl.h"
#include "schema_sync.h"
#include "target_with_stream.h"
#include "util.h"

#include <ydb/core/base/path.h>
#include <ydb/core/protos/replication.pb.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

class TController::TTxSchemaSyncRoundResult: public TTxBase {
    TEvPrivate::TEvSchemaRoundResult::TPtr Ev;
    TReplication::TPtr Replication;
    TInstant Now;
    bool WalkAgain = false;
    bool FellBack = false;
    TVector<std::pair<ui64, ui64>> FailedTargets;

public:
    explicit TTxSchemaSyncRoundResult(TController* self, TEvPrivate::TEvSchemaRoundResult::TPtr& ev)
        : TTxBase("TxSchemaSyncRoundResult", self)
        , Ev(ev)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SCHEMA_SYNC_ROUND_RESULT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        const auto& result = *Ev->Get();
        const auto rid = result.ReplicationId;

        Replication = Self->Find(rid);
        if (!Replication) {
            YDB_LOG_WARN_CTX(ctx, "Unknown replication", {"rid", rid});
            return true;
        }

        if (!Replication->IsExpectedSchemaPoller(Ev->Sender, result.RoundId)) {
            YDB_LOG_DEBUG_CTX(ctx, "Ignore obsolete schema poller", {"rid", rid}, {"round", result.RoundId});
            if (!Replication->DropStaleSchemaPoller(Ev->Sender, result.RoundId)) {
                Replication.Reset();
            }
            return true;
        }

        const auto now = ctx.Now();
        Now = now;
        Replication->FinishSchemaRound(ctx.Monotonic(), result.Success);
        if (result.SourceMismatch) {
            Replication->RevokeSourceVerified();
        }

        if (Replication->GetState() != TReplication::EState::Ready
            && Replication->GetState() != TReplication::EState::Paused)
        {
            if (result.Success) {
                Replication->SetSourceVerified();
            }
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        auto& state = Replication->GetSchemaSync();

        if (!result.Success) {
            YDB_LOG_ERROR_CTX(ctx, "Schema sync round failed", {"rid", rid}, {"error", result.Error});
            if (result.RootNotDirectory && !state.InitialRoundDone && state.Objects.empty()) {
                // A root that is not a directory cannot be followed: fall back to the fixed set of today.
                Replication->DisableSchemaSync();
                FellBack = true;
                FailAllHeldTargets(db, ctx);
                EraseSchemaSync(db, rid, state);
                state = {};
                db.Table<Schema::Replications>().Key(rid).Update(
                    NIceDb::TUpdate<Schema::Replications::Config>(Replication->GetConfig().SerializeAsString()));
                YDB_LOG_NOTICE_CTX(ctx, "Schema sync disabled", {"rid", rid}, {"reason", result.Error});
                return true;
            }
            Self->TabletCounters->Cumulative()[COUNTER_SCHEMA_SYNC_ROUND_FAILURES] += 1;
            state.RoundIssue = result.Error;
            PersistSchemaSyncState(db, rid, state);
            return true;
        }

        if (const auto conflict = AdoptionConflict(result, state, *Replication)) {
            YDB_LOG_ERROR_CTX(ctx, "Source identity not adopted", {"rid", rid}, {"conflict", conflict});
            Replication->RevokeSourceVerified();
            Replication->FinishSchemaRound(ctx.Monotonic(), false); // retry like a failed round
            Self->TabletCounters->Cumulative()[COUNTER_SCHEMA_SYNC_ROUND_FAILURES] += 1;
            state.RoundIssue = conflict;
            PersistSchemaSyncState(db, rid, state);
            return true;
        }
        Replication->SetSourceVerified();

        if (result.LastScanCheck) {
            Replication->SetScanCheckCursor(result.LastScanCheck);
        }
        for (const ui64 tid : result.ScanDone) {
            if (Replication->FindTarget(tid) && !Replication->IsInitialSyncDone(tid)) {
                Replication->MarkInitialSyncDone(tid);
                db.Table<Schema::Targets>().Key(rid, tid).Update(NIceDb::TUpdate<Schema::Targets::InitialSyncDone>(true));
            }
        }

        if (result.Walked && !state.SourceDatabaseIdentity && state.SourceRootIdentities.empty()) {
            // The stream the controller made is on the listed object: the same incarnation, not one to replace.
            THashMap<TString, const TSeenObject*> seenByPath;
            for (const auto& seen : result.Objects) {
                seenByPath[seen.SrcPath] = &seen;
            }
            for (auto& [_, object] : state.Objects) {
                const auto* seen = seenByPath.Value(object.SrcPath, nullptr);
                if (object.State == ESchemaObjectState::Active && object.TargetId && !object.SrcIdentity
                    && IsStreamVerified(object, seen))
                {
                    object.SrcIdentity = seen->Identity;
                    PersistSchemaObject(db, rid, object);
                }
            }
        }
        if (result.Walked) {
            if (!state.SourceDatabaseIdentity) {
                state.SourceDatabaseIdentity = result.SourceDatabaseIdentity;
            }
            state.SourceRootIdentities.insert(result.SourceRootIdentities.begin(), result.SourceRootIdentities.end());
        }
        if (result.Walked) {
            Replication->SetVersionCoversScope(result.VersionCoversScope);
            ApplyRound(db, result, state, ctx);
            if (SetNotReplicatedObjects(state, result.NotReplicatedObjects)) {
                PersistNotReplicatedObjects(db, rid, state.NotReplicatedObjects);
            }
            state.LegacyNotReplicatedCount = 0;
            Replication->SetSchemaWalkAgain(WalkAgain);
        }

        state.RoundIssue = result.Error; // set when an object was left undescribed
        state.LastRoundTime = now;
        if (result.Walked) {
            state.LastWalkTime = now;
        }
        if (result.Version && !WalkAgain) {
            state.Version = result.Version;
        }
        if (!result.Error) {
            // A partial first walk is not the discovery: PAUSE must not stop the rounds yet.
            state.InitialRoundDone = true;
        }
        PersistSchemaSyncState(db, rid, state);

        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::NextTargetId>(Replication->GetNextTargetId()));
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        if (Replication) {
            if (FellBack) {
                Replication->ReportSchemaSyncFallback(ctx);
            }
            for (const auto& key : FailedTargets) {
                Self->StopIndexedTableWorkers(key);
            }
            Replication->Progress(ctx);
            Self->MaybeResumeDeferredAlter(Replication->GetId(), ctx);
        }
    }

private:
    using TSeenObject = TEvPrivate::TEvSchemaRoundResult::TSeenObject;

    // Rows by source path that are not being dropped, and rows holding a destination path: counted once a round.
    THashMap<TString, ui32> LiveSrcRows;
    THashMap<TString, ui32> DstHolders;

    static bool HoldsDstPath(const TSchemaObject& object) {
        return object.TargetId || object.State == ESchemaObjectState::Dropping;
    }

    void CountOccupancy(const TSchemaSyncState& state) {
        LiveSrcRows.clear();
        DstHolders.clear();
        for (const auto& [_, object] : state.Objects) {
            if (object.State != ESchemaObjectState::Dropping) {
                ++LiveSrcRows[object.SrcPath];
            }
            if (HoldsDstPath(object)) {
                ++DstHolders[object.DstPath];
            }
        }
    }

    // Only rows without a target try to join, so the row itself is never a holder.
    bool IsDstPathHeld(const TSchemaObject& row) const {
        Y_DEBUG_ABORT_UNLESS(!HoldsDstPath(row));
        return DstHolders.Value(row.DstPath, 0) > 0;
    }

    bool CanJoin(const TSchemaSyncState&) const {
        return Replication->GetDesiredState() != TReplication::EState::Done;
    }

    void Join(NIceDb::TNiceDb& db, TSchemaObject& object, const TSeenObject& seen, const TActorContext& ctx) {
        const auto rid = Replication->GetId();
        ui64 objectTid = 0;
        const bool late = Replication->GetSchemaSync().InitialRoundDone;
        for (const auto& entry : seen.Targets) {
            const auto tid = Self->PersistNewTarget(db, *Replication, entry);
            // A topic has no workers and never reports a lag.
            if (late || entry.Kind == TReplication::ETargetKind::Topic) {
                Replication->MarkLateTarget(tid);
            }
            if (entry.Kind == object.Kind) {
                objectTid = tid;
            }
        }
        Y_ABORT_UNLESS(objectTid);
        object.TargetId = objectTid;
        ++DstHolders[object.DstPath];
        object.PartitionCount = seen.PartitionCount;
        object.State = ESchemaObjectState::Active;
        object.Issue.clear();
        YDB_LOG_NOTICE_CTX(ctx, "Schema object joined", {"rid", rid}, {"srcPath", object.SrcPath}, {"tid", objectTid});
    }

    std::optional<THashMap<ui64, TVector<ui64>>> HeldByTable; // held target ids by base table id, built once a round

    // The table is still the one we replicate: the held worker error was real.
    void FailHeldTargets(NIceDb::TNiceDb& db, const TSchemaObject& object, ui64 roundId, const TActorContext& ctx) {
        if (!Replication->HasHeldTargets()) {
            return;
        }
        if (!HeldByTable) {
            HeldByTable.emplace();
            const auto targets = Replication->GetTargets();
            THashMap<TString, ui64> tableBySrcPath; // first match wins, as in FindBaseTableTarget
            for (const auto* target : targets) {
                if (target->GetKind() == TReplication::ETargetKind::Table) {
                    tableBySrcPath.emplace(CanonizePath(target->GetSrcPath()), target->GetId());
                }
            }
            for (const auto* target : targets) {
                if (!Replication->IsTargetHeld(target->GetId())) {
                    continue;
                }
                ui64 tableId = target->GetId();
                if (target->GetKind() == TReplication::ETargetKind::IndexTable) {
                    const auto* id = tableBySrcPath.FindPtr(CanonizePath(TString(ExtractParent(target->GetSrcIndexPath()))));
                    if (!id) {
                        continue;
                    }
                    tableId = *id;
                }
                (*HeldByTable)[tableId].push_back(target->GetId());
            }
        }
        const auto* held = HeldByTable->FindPtr(object.TargetId);
        if (!held) {
            return;
        }
        const auto rid = Replication->GetId();
        for (const auto tid : *held) {
            if (!Replication->CanConfirmHold(tid, roundId)) {
                continue;
            }
            auto error = Replication->ReleaseHeldTarget(tid);
            db.Table<Schema::Targets>().Key(rid, tid).UpdateToNull<Schema::Targets::HeldError>();
            auto* target = Replication->FindTarget(tid);
            if (target->GetDstState() == TReplication::EDstState::Removing) {
                continue;
            }
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(*error);
            Self->SetReplicationError(*Replication, *target);
            FailedTargets.emplace_back(rid, tid);
            db.Table<Schema::Targets>().Key(rid, tid).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            db.Table<Schema::Replications>().Key(rid).Update(
                NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
            YDB_LOG_ERROR_CTX(ctx, "Held worker error confirmed", {"rid", rid}, {"tid", tid}, {"error", *error});
        }
    }

    // No round will decide a hold any more: each held worker error fails as it would without schema sync.
    void FailAllHeldTargets(NIceDb::TNiceDb& db, const TActorContext& ctx) {
        const auto rid = Replication->GetId();
        for (auto* target : Replication->GetTargets()) {
            auto error = Replication->ReleaseHeldTarget(target->GetId());
            if (!error) {
                continue;
            }
            db.Table<Schema::Targets>().Key(rid, target->GetId()).UpdateToNull<Schema::Targets::HeldError>();
            if (target->GetDstState() == TReplication::EDstState::Removing) {
                continue;
            }
            target->SetDstState(TReplication::EDstState::Error);
            target->SetIssue(*error);
            Self->SetReplicationError(*Replication, *target);
            FailedTargets.emplace_back(rid, target->GetId());
            db.Table<Schema::Targets>().Key(rid, target->GetId()).Update(
                NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
                NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
            db.Table<Schema::Replications>().Key(rid).Update(
                NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
                NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
            YDB_LOG_ERROR_CTX(ctx, "Held worker error failed by the fallback", {"rid", rid}, {"tid", target->GetId()},
                {"error", *error});
        }
    }

    void UpdateTopicIssue(NIceDb::TNiceDb& db, TSchemaObject& object, const TString& reason, const TActorContext& ctx) {
        TString issue;
        if (reason) {
            issue = TStringBuilder() << "Source topic cannot be followed: " << reason;
            TruncatedIssue(issue);
        }
        if (object.Issue == issue) {
            return;
        }
        object.Issue = std::move(issue);
        PersistSchemaObject(db, Replication->GetId(), object);
        if (object.Issue) {
            YDB_LOG_ERROR_CTX(ctx, "Source topic cannot be followed", {"rid", Replication->GetId()},
                {"tid", object.TargetId}, {"srcPath", object.SrcPath}, {"reason", reason});
        }
    }

    // Strict policy only. Never Block: that would drop the destination topic.
    void FailTopicTarget(NIceDb::TNiceDb& db, const TSchemaObject& object, const TActorContext& ctx) {
        auto* target = Replication->FindTarget(object.TargetId);
        if (!target || target->GetDstState() == TReplication::EDstState::Error
            || target->GetDstState() == TReplication::EDstState::Removing)
        {
            return;
        }
        if (target->GetDstState() == TReplication::EDstState::Creating
            || target->GetDstState() == TReplication::EDstState::Alter)
        {
            // Stopping a create or alter orphans the mirror or cancels a detach: decide after it ends.
            WalkAgain = true;
            return;
        }
        const auto rid = Replication->GetId();
        target->SetDstState(TReplication::EDstState::Error);
        target->SetIssue(object.Issue);
        Self->SetReplicationError(*Replication, *target);
        db.Table<Schema::Targets>().Key(rid, target->GetId()).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()),
            NIceDb::TUpdate<Schema::Targets::Issue>(target->GetIssue()));
        db.Table<Schema::Replications>().Key(rid).Update(
            NIceDb::TUpdate<Schema::Replications::State>(Replication->GetState()),
            NIceDb::TUpdate<Schema::Replications::Issue>(Replication->GetIssue()));
        YDB_LOG_ERROR_CTX(ctx, "Source topic cannot be followed: replication failed", {"rid", rid},
            {"tid", target->GetId()}, {"srcPath", object.SrcPath});
    }

    // The stored count is the one acted on: a restart re-runs the alter, which only adds up to it.
    void FollowPartitions(NIceDb::TNiceDb& db, TSchemaObject& object, const TSeenObject& seen, const TActorContext& ctx) {
        if (seen.PartitionCount <= object.PartitionCount || AppData()->FeatureFlags.GetEnableTopicSchemaReplication())
        {
            return;
        }
        auto* target = Replication->FindTarget(object.TargetId);
        if (target && target->GetDstState() == TReplication::EDstState::Error) {
            return; // failed for good: nothing to wait for; the stored count keeps the increase for a later walk
        }
        if (!target || target->GetDstState() != TReplication::EDstState::Ready
            || Replication->GetState() != TReplication::EState::Ready
            || Replication->GetDesiredState() != TReplication::EState::Ready)
        {
            WalkAgain = true;
            return;
        }
        const auto rid = Replication->GetId();
        YDB_LOG_NOTICE_CTX(ctx, "Follow source topic partitions", {"rid", rid}, {"tid", target->GetId()},
            {"srcPath", object.SrcPath}, {"from", object.PartitionCount}, {"to", seen.PartitionCount});
        target->SetDstState(TReplication::EDstState::Alter);
        object.PartitionCount = seen.PartitionCount;
        PersistSchemaObject(db, rid, object);
        db.Table<Schema::Targets>().Key(rid, target->GetId()).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()));
    }

    // A catalog filled before any identity was stored (an upgrade) adopts one only from a source holding its objects.
    static TString AdoptionConflict(const TEvPrivate::TEvSchemaRoundResult& result, const TSchemaSyncState& state,
            const TReplication& replication)
    {
        if (!result.Walked || !state.IsAdopting() || (!result.SourceDatabaseIdentity && result.SourceRootIdentities.empty())) {
            return {};
        }
        if (result.DisputedCreation) {
            // A TxId match is cluster-local: while the creation step is disputed it proves nothing.
            return TStringBuilder() << "Source identity not adopted: listing and describe disagree on the creation of "
                << result.DisputedCreation;
        }
        if (result.UndescribedFollowed) {
            // Without a describe matching the listed creation step, the TxId match is cluster-local too.
            return TStringBuilder() << "Source identity not adopted: " << result.UndescribedFollowed << " could not be described";
        }
        THashMap<TString, const TSeenObject*> seenByPath;
        for (const auto& seen : result.Objects) {
            seenByPath[seen.SrcPath] = &seen;
        }
        // Creation TxIds can repeat across clusters: every replicated object must match in kind and TxId.
        bool linked = false;
        bool verified = false;
        TString missing; // the stream name is not cluster-local: without it an object proves nothing
        TString pending; // a stream create waits for a verified source, so it cannot be the evidence
        TString shared;
        for (const auto& [_, object] : state.Objects) {
            if (object.State != ESchemaObjectState::Active || !object.TargetId) {
                continue;
            }
            linked = true;
            const auto* seen = seenByPath.Value(object.SrcPath, nullptr);
            const auto* target = replication.FindTarget(object.TargetId);
            if (target && target->GetStreamState() == TReplication::EStreamState::Creating) {
                if (!IsStreamVerified(object, seen) && !pending) {
                    pending = object.SrcPath;
                }
            } else if (seen && seen->MissingStream && !missing) {
                missing = seen->MissingStream;
            }
            if (!object.SrcIdentity) {
                // A legacy target adopted without an identity: only its stream on the listed object proves anything.
                verified |= IsStreamVerified(object, seen);
                continue;
            }
            if (!seen) {
                return TStringBuilder() << "Source identity not adopted: the replicated " << ObjectNoun(object) << ' '
                    << object.SrcPath << " is not in the source";
            }
            if ((seen->Kind == TReplication::ETargetKind::Topic) != (object.Kind == TReplication::ETargetKind::Topic)) {
                return TStringBuilder() << "Source identity not adopted: " << object.SrcPath << " is not a "
                    << ObjectNoun(object) << " in the source";
            }
            if (seen->Identity != object.SrcIdentity) {
                return TStringBuilder() << "Source identity not adopted: " << object.SrcPath
                    << " is another " << ObjectNoun(object) << " than the replicated one";
            }
            verified |= seen->StreamVerified;
            if (target && target->GetKind() == TReplication::ETargetKind::Topic
                && target->GetStreamConsumerName() == ReplicationConsumerName)
            {
                shared = object.SrcPath;
            }
        }
        if (linked && !verified && missing) {
            return TStringBuilder() << "Source identity not adopted: " << missing;
        }
        if (linked && !verified) {
            TStringBuilder issue;
            issue << "Source identity not adopted: no replicated object was verified at the source";
            if (pending) {
                issue << " (" << pending << " waits for its stream to be created)";
            } else if (shared) {
                issue << " (" << shared << " reads through the shared consumer " << ReplicationConsumerName << ')';
            }
            return issue;
        }
        return {};
    }

    static bool IsStreamVerified(const TSchemaObject& object, const TSeenObject* seen) {
        return seen && seen->StreamVerified
            && (seen->Kind == TReplication::ETargetKind::Topic) == (object.Kind == TReplication::ETargetKind::Topic);
    }

    static TStringBuf ObjectNoun(const TSchemaObject& object) {
        return object.Kind == TReplication::ETargetKind::Topic ? "topic" : "table";
    }


    // Every target made with a catalog has a row, so an unlinked one was made before it (rolling upgrade).
    std::optional<THashMap<TString, TVector<TReplication::ITarget*>>> LegacyTargets; // by canonical dst path
    THashSet<ui64> AdoptionDeferred;

    // Unlinked targets this walk did not defer cannot be adopted: their probe and held worker errors go on.
    void ClassifyUnlinked(NIceDb::TNiceDb& db, TSchemaSyncState& state, const THashMap<TString, const TSeenObject*>& seenByPath,
            const THashSet<TString>& indeterminate, ui64 roundId, const TActorContext& ctx)
    {
        THashSet<ui64> linked;
        state.Identified.clear();
        for (const auto& [_, object] : state.Objects) {
            linked.insert(object.TargetId);
            if (object.TargetId && object.SrcIdentity) {
                state.Identified.insert(object.TargetId);
            }
        }
        state.Unadoptable.clear();
        for (auto* target : Replication->GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::IndexTable || linked.contains(target->GetId())
                || AdoptionDeferred.contains(target->GetId()))
            {
                continue;
            }
            const auto srcPath = CanonizePath(target->GetSrcPath());
            const auto* seen = seenByPath.Value(srcPath, nullptr);
            if ((seen && !seen->Finished) || indeterminate.contains(srcPath)) {
                continue;
            }
            state.Unadoptable.insert(target->GetId());
            FailHeldTargets(db, TSchemaObject{.TargetId = target->GetId()}, roundId, ctx);
        }
    }

    TVector<TReplication::ITarget*>& LegacyTargetsAt(const TString& dstPath) {
        if (!LegacyTargets) {
            LegacyTargets.emplace();
            THashSet<ui64> linked;
            for (const auto& [_, object] : Replication->GetSchemaSync().Objects) {
                linked.insert(object.TargetId);
            }
            for (auto* target : Replication->GetTargets()) {
                if ((target->GetKind() == TReplication::ETargetKind::Table || target->GetKind() == TReplication::ETargetKind::Topic)
                    && !linked.contains(target->GetId())
                    && target->GetDstState() != TReplication::EDstState::Removing
                    && target->GetStreamState() != TReplication::EStreamState::Removing
                    && target->GetStreamState() != TReplication::EStreamState::Removed)
                {
                    (*LegacyTargets)[CanonizePath(target->GetDstPath())].push_back(target);
                }
            }
        }
        return (*LegacyTargets)[CanonizePath(dstPath)];
    }

    // True when the row must not join: adopted (index targets follow the base table) or destination used outside the catalog.
    bool TryAdopt(TSchemaObject& row, const TSeenObject& seen, const TActorContext& ctx) {
        auto& legacy = LegacyTargetsAt(row.DstPath);
        if (legacy.empty() || IsDstPathHeld(row)) {
            return false;
        }
        auto* target = legacy.size() == 1 ? legacy.front() : nullptr;
        if (!target || target->GetKind() != row.Kind || CanonizePath(target->GetSrcPath()) != row.SrcPath) {
            row.Issue = "Destination path is used by a target outside the catalog";
            return true;
        }
        if (!seen.Targets || (row.Kind == TReplication::ETargetKind::Table && !seen.DstIndexes)) {
            row.Issue = seen.Issue; // e.g. a source index build
            AdoptionDeferred.insert(target->GetId());
            return true; // not described: wait for a round that does
        }
        const bool streamSeen = target->GetKind() == TReplication::ETargetKind::Topic
            ? IsTopicConsumerListed(seen.Streams, seen.ReplicationConsumer, target->GetStreamConsumerName())
            : IsIn(seen.Streams, target->GetStreamName());
        const bool streamReady = target->GetStreamState() == TReplication::EStreamState::Ready;
        if (streamReady && !streamSeen && target->GetKind() == TReplication::ETargetKind::Topic
            && IsTopicConsumerUnmarked(seen.Streams, seen.ReplicationConsumer, target->GetStreamConsumerName()))
        {
            // Neither the same source nor a new one: replacing could drop a healthy mirror, so the target stays as is.
            row.Issue = TStringBuilder() << "Cannot tell whether the source topic is still replicated: consumer "
                << target->GetStreamConsumerName() << " is not marked by _ydb_replication_consumer";
            return true;
        }
        if (streamReady && !streamSeen && !Ev->Get()->LegacyReadyStreams.contains(target->GetId())) {
            AdoptionDeferred.insert(target->GetId());
            return true; // Ready after the describe: a pending row makes the next walk confirm it
        }
        legacy.clear();
        // A stream missing from the source means an earlier incarnation: the unknown identity makes the next walk replace it.
        const bool sameSource = !streamReady || streamSeen;
        row.TargetId = target->GetId();
        ++DstHolders[row.DstPath];
        row.SrcIdentity = sameSource ? seen.Identity : TString();
        if (!sameSource) {
            Replication->RequestSchemaRound();
        }
        row.PartitionCount = 0; // the destination's count is unknown: TryJoin follows the source one
        if (seen.DstIndexes) {
            TVector<TNotReplicatedObject> skipped;
            for (const auto& index : seen.Indexes) {
                if (!IsIn(*seen.DstIndexes, index)) {
                    skipped.push_back({index, "Index is missing on the destination table"});
                }
            }
            SortBy(skipped, [](const auto& index) { return index.SrcPath; });
            SetNotReplicatedIndexes(row, skipped);
        }
        row.State = ESchemaObjectState::Active;
        row.Issue.clear();
        YDB_LOG_NOTICE_CTX(ctx, "Legacy target adopted", {"rid", Replication->GetId()}, {"srcPath", row.SrcPath},
            {"tid", row.TargetId}, {"sameSource", sameSource});
        return true;
    }

    void TryJoin(NIceDb::TNiceDb& db, const TSchemaSyncState& state, TSchemaObject& row, const TSeenObject& seen,
            const TActorContext& ctx)
    {
        if (TryAdopt(row, seen, ctx)) {
            if (row.Kind == TReplication::ETargetKind::Topic && row.TargetId && row.SrcIdentity) {
                UpdateTopicIssue(db, row, seen.Issue, ctx);
                if (!seen.Issue) {
                    FollowPartitions(db, row, seen, ctx);
                }
            }
            return;
        }
        if (IsDstPathHeld(row)) {
            row.Issue = "Destination path is held by an earlier object";
        } else if (row.State == ESchemaObjectState::Blocked && !IsBlockedRetryDue(row, Now)) {
            return;
        } else if (row.Kind == TReplication::ETargetKind::Topic && !AppData()->FeatureFlags.GetEnableTopicReplication()) {
            row.Issue = "Topic replication is disabled by EnableTopicReplication";
        } else if (seen.Issue && (!seen.Targets || row.Kind == TReplication::ETargetKind::Topic)) {
            row.Issue = seen.Issue; // a topic described only for adoption must not join
        } else if (CanJoin(state) && seen.Targets) {
            Join(db, row, seen, ctx);
        }
    }

    void StartDropPath(NIceDb::TNiceDb& db, ui64 objectId, const TString& reason, const TActorContext& ctx) {
        auto& object = Replication->GetSchemaSync().Objects.at(objectId);
        YDB_LOG_NOTICE_CTX(ctx, "Schema object drop path", {"rid", Replication->GetId()},
            {"srcPath", object.SrcPath}, {"reason", reason});
        object.State = ESchemaObjectState::Dropping;
        object.Issue = reason;
        PersistSchemaObject(db, Replication->GetId(), object);
        Self->StartSchemaObjectRemoval(db, *Replication, objectId);
    }

    void ApplyRound(NIceDb::TNiceDb& db, const TEvPrivate::TEvSchemaRoundResult& result,
            TSchemaSyncState& state, const TActorContext& ctx)
    {
        const auto rid = Replication->GetId();

        THashMap<TString, const TSeenObject*> seenByPath;
        for (const auto& table : result.Objects) {
            seenByPath[table.SrcPath] = &table;
        }
        THashMap<TString, bool> gone;
        for (const auto& check : result.Absent) {
            gone[check.SrcPath] = check.Gone;
        }

        // Rows leaving: erase the finished ones, push the others on (a create may have finished meanwhile).
        TVector<ui64> leaving;
        for (const auto& [id, object] : state.Objects) {
            if (object.State == ESchemaObjectState::Dropping || (object.State == ESchemaObjectState::Blocked && object.TargetId)) {
                leaving.push_back(id);
            }
        }
        const auto failedRemovals = leaving.empty() ? THashSet<ui64>() : Replication->CollectFailedRemovalTables();
        for (const auto id : leaving) {
            if (IsRemovalBackingOff(state.Objects.at(id), Now, failedRemovals)) {
                continue; // DONE and DROP retry a failed removal at once; rounds wait out its backoff
            }
            if (state.Objects.at(id).State == ESchemaObjectState::Dropping) {
                Self->StartSchemaObjectRemoval(db, *Replication, id);
            } else {
                Self->RemoveSchemaObjectTargets(db, *Replication, id);
            }
        }

        // Known rows first: their decisions free destination paths for new rows.
        THashSet<TString> matched;
        TVector<ui64> toErase;
        TVector<ui64> retry;
        TVector<std::pair<ui64, TString>> toDrop;
        for (auto& [id, object] : state.Objects) {
            if (object.State == ESchemaObjectState::Dropping || (object.State == ESchemaObjectState::Blocked && object.TargetId)) {
                continue;
            }

            const auto* seen = seenByPath.Value(object.SrcPath, nullptr);
            if (seen && seen->Identity == object.SrcIdentity) {
                FailHeldTargets(db, object, result.RoundId, ctx);
                matched.insert(object.SrcPath);
                if (object.MissingCount) {
                    object.MissingCount = 0;
                    PersistSchemaObject(db, rid, object);
                }
                if (!object.TargetId) {
                    retry.push_back(id);
                } else if (object.Kind == TReplication::ETargetKind::Topic && seen->Finished && !seen->Undescribed) {
                    // A table's issue only explains a deferred join.
                    UpdateTopicIssue(db, object, seen->Issue, ctx);
                    if (!seen->Issue) {
                        FollowPartitions(db, object, *seen, ctx);
                    } else if (FailsReplicationOnObjectError()) {
                        FailTopicTarget(db, object, ctx);
                    }
                }
                continue;
            }

            if (!object.TargetId) {
                // Nothing replicated yet: a row without a target is simply forgotten.
                toErase.push_back(id);
                continue;
            }

            if (seen) {
                if (!seen->Finished) {
                    continue;
                }
                toDrop.emplace_back(id, TStringBuilder() << "Source " << ObjectNoun(object) << " was re-created");
                continue;
            }

            ++object.MissingCount;
            PersistSchemaObject(db, rid, object);
            if (object.MissingCount >= 2 && gone.Value(object.SrcPath, false)) {
                toDrop.emplace_back(id, TStringBuilder() << "Source " << ObjectNoun(object) << " was dropped");
            }
        }

        for (const auto& [id, reason] : toDrop) {
            StartDropPath(db, id, reason, ctx);
        }

        for (const auto id : toErase) {
            EraseSchemaObject(db, rid, id);
            state.Objects.erase(id);
        }

        CountOccupancy(state);

        for (const auto id : retry) {
            if (!state.Objects.contains(id)) {
                continue;
            }
            auto& row = state.Objects.at(id);
            TryJoin(db, state, row, *seenByPath.at(row.SrcPath), ctx);
            PersistSchemaObject(db, rid, row);
        }

        for (const auto& seen : result.Objects) {
            if (!seen.Finished || matched.contains(seen.SrcPath) || LiveSrcRows.Value(seen.SrcPath, 0)) {
                continue;
            }

            TSchemaObject fresh;
            fresh.Id = state.NextObjectId++;
            fresh.SrcPath = seen.SrcPath;
            fresh.DstPath = seen.DstPath;
            fresh.SrcIdentity = seen.Identity;
            fresh.State = ESchemaObjectState::Pending;
            fresh.Kind = seen.Kind;
            fresh.PartitionCount = seen.PartitionCount;
            auto& row = state.Objects.emplace(fresh.Id, std::move(fresh)).first->second;
            ++LiveSrcRows[row.SrcPath];

            TryJoin(db, state, row, seen, ctx);
            PersistSchemaObject(db, rid, row);
        }

        ClassifyUnlinked(db, state, seenByPath, result.Indeterminate, result.RoundId, ctx);
    }

}; // TTxSchemaSyncRoundResult

TSchemaObject* TController::FindSchemaObject(TReplication& replication, const TReplication::ITarget& target) const {
    if (!IsSchemaSync(replication.GetConfig())) {
        return nullptr;
    }
    const auto* table = target.GetKind() == TReplication::ETargetKind::IndexTable
        ? replication.FindBaseTableTarget(target)
        : &target;
    return table ? replication.GetSchemaSync().FindByTargetId(table->GetId()) : nullptr;
}

bool TController::AwaitsAdoption(TReplication& replication, const TReplication::ITarget& target) const {
    if (!IsSchemaSync(replication.GetConfig())) {
        return false;
    }
    const auto* table = target.GetKind() == TReplication::ETargetKind::IndexTable
        ? replication.FindBaseTableTarget(target)
        : &target;
    auto& state = replication.GetSchemaSync();
    return table && !state.FindByTargetId(table->GetId()) && !state.Unadoptable.contains(table->GetId());
}

TVector<ui64> TController::CollectSchemaObjectTargets(TReplication& replication, const TSchemaObject& object) const {
    TVector<ui64> targets;
    auto* table = replication.FindTarget(object.TargetId);
    if (!table) {
        return targets;
    }
    for (auto* target : replication.GetTargets()) {
        if (target == table || (target->GetKind() == TReplication::ETargetKind::IndexTable
            && replication.FindBaseTableTarget(*target) == table))
        {
            targets.push_back(target->GetId());
        }
    }
    return targets;
}

// Starts the removal of every target of the object that is not in the middle of a create; idempotent, retried.
void TController::RemoveSchemaObjectTargets(NIceDb::TNiceDb& db, TReplication& replication, ui64 objectId, bool retryFailed) {
    const auto rid = replication.GetId();
    auto* object = replication.GetSchemaSync().Objects.FindPtr(objectId);
    if (!object) {
        return;
    }
    const auto targets = CollectSchemaObjectTargets(replication, *object);
    bool retried = false;
    for (const auto tid : targets) {
        if (replication.ReleaseHeldTarget(tid)) {
            db.Table<Schema::Targets>().Key(rid, tid).UpdateToNull<Schema::Targets::HeldError>();
        }
    }

    for (const auto tid : targets) {
        auto* target = replication.FindTarget(tid);
        if (!target || target->GetDstState() == TReplication::EDstState::Removing) {
            continue;
        }

        if (IsParkedTable(*target) || (!retryFailed && IsFailedTargetRemoval(*target))) {
            continue;
        }
        retried |= IsFailedTargetRemoval(*target);

        const auto stream = target->GetStreamState();
        const auto dst = target->GetDstState();
        if (target->GetKind() == TReplication::ETargetKind::IndexTable && stream != TReplication::EStreamState::Creating
            && !target->GetDstPathId() && (dst == TReplication::EDstState::Creating || dst == TReplication::EDstState::Alter))
        {
            // An index creator never creates anything, it only waits for the table: stop it.
            target->SetDstState(TReplication::EDstState::Error);
        } else if (stream == TReplication::EStreamState::Creating
            || (!target->GetDstPathId() && (dst == TReplication::EDstState::Creating || dst == TReplication::EDstState::Alter)))
        {
            // A create is in flight: its result resumes the removal, so nothing it makes is left behind.
            continue;
        }

        const bool hasStream = target->GetStreamName() && stream != TReplication::EStreamState::Removed;
        if (target->GetDstPathId()) {
            target->SetDstState(TReplication::EDstState::Removing);
            target->SetStreamState(hasStream ? TReplication::EStreamState::Removing : TReplication::EStreamState::Removed);
        } else if (hasStream) {
            // No destination of ours: never drop what is at the path, only the stream.
            target->SetStreamState(TReplication::EStreamState::Removing);
        } else {
            RemoveTarget(db, replication, tid);
            continue;
        }

        // Its workers are leaving and its destination is being dropped: the barrier can never finish.
        EraseSchemaBarrier(db, {rid, tid});
        db.Table<Schema::Targets>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::Targets::DstState>(target->GetDstState()));
        db.Table<Schema::SrcStreams>().Key(rid, tid).Update(
            NIceDb::TUpdate<Schema::SrcStreams::State>(target->GetStreamState()));
    }

    // Retrying failed targets starts a new attempt: its first failure advances the delay again.
    object = replication.GetSchemaSync().Objects.FindPtr(objectId);
    if (retried && object && object->RemovalAttemptDelayed) {
        object->RemovalAttemptDelayed = false;
        PersistSchemaObject(db, rid, *object);
    }
}

void TController::ResumeSchemaObjectRemoval(NIceDb::TNiceDb& db, TReplication& replication, const TReplication::ITarget& target,
        std::optional<TInstant> now)
{
    auto* object = FindSchemaObject(replication, target);
    if (object && object->TargetId && object->State != ESchemaObjectState::Active) {
        RemoveSchemaObjectTargets(db, replication, object->Id, !now || IsRemovalRetryDue(*object, *now));
    }
}

void TController::BlockSchemaObject(NIceDb::TNiceDb& db, TReplication& replication, ui64 objectId, const TString& issue,
        TInstant now)
{
    auto* object = replication.GetSchemaSync().Objects.FindPtr(objectId);
    if (!object) {
        return;
    }
    if (object->State != ESchemaObjectState::Dropping) {
        object->State = ESchemaObjectState::Blocked;
        object->RetryDelay = Min(Max(object->RetryDelay * 2, TDuration::Seconds(30)), TDuration::Hours(1));
        object->RetryAfter = now + object->RetryDelay;
    }
    object->Issue = issue;
    PersistSchemaObject(db, replication.GetId(), *object);
    RemoveSchemaObjectTargets(db, replication, objectId, IsRemovalRetryDue(*object, now));
}

void TController::StartSchemaObjectRemoval(NIceDb::TNiceDb& db, TReplication& replication, ui64 objectId) {
    RemoveSchemaObjectTargets(db, replication, objectId);
    auto* object = replication.GetSchemaSync().Objects.FindPtr(objectId);
    if (object && !object->TargetId) {
        EraseSchemaObject(db, replication.GetId(), objectId);
        replication.GetSchemaSync().Objects.erase(objectId);
    }
}

bool TController::HasIndexTargets(const TReplication& replication, const TReplication::ITarget& table) {
    return AnyOf(replication.GetTargets(), [&](const auto* target) {
        return replication.FindBaseTableTarget(*target) == &table;
    });
}

bool TController::IsParkedTable(const TReplication::ITarget& target) {
    return target.GetKind() == TReplication::ETargetKind::Table
        && target.GetDstState() == TReplication::EDstState::Done
        && target.GetStreamState() == TReplication::EStreamState::Removed
        && !target.GetDstPathId();
}

bool TController::IsSchemaSyncRemoval(TReplication& replication, const TReplication::ITarget& target) const {
    if (!IsSchemaSync(replication.GetConfig())) {
        return false;
    }
    if (target.GetDstState() == TReplication::EDstState::Removing
        || target.GetStreamState() == TReplication::EStreamState::Removing
        || target.GetStreamState() == TReplication::EStreamState::Removed)
    {
        return true;
    }
    // A removal that waits for an outstanding create shows only in its object.
    const auto* object = FindSchemaObject(replication, target);
    return object && (object->State == ESchemaObjectState::Dropping || object->State == ESchemaObjectState::Blocked);
}

// A failed join still cleaning up its stream is not a failed removal.
bool TController::IsFailedSchemaSyncRemoval(TReplication& replication, const TReplication::ITarget& target) const {
    return IsFailedTargetRemoval(target) && IsSchemaSyncRemoval(replication, target);
}

bool TController::RetryFailedSchemaSyncRemovals(NIceDb::TNiceDb& db, TReplication& replication) {
    bool retried = false;
    for (auto* target : replication.GetTargets()) {
        if (IsFailedSchemaSyncRemoval(replication, *target)) {
            ResumeSchemaObjectRemoval(db, replication, *target, std::nullopt);
            retried = true;
        }
    }
    return retried;
}

void TController::EraseSchemaSyncOnDone(NIceDb::TNiceDb& db, TReplication& replication) {
    if (replication.GetState() != TReplication::EState::Done || !IsSchemaSync(replication.GetConfig())) {
        return;
    }
    // An object that never joined stays listed with its reason: nothing replicates it.
    static constexpr TStringBuf notJoined = "Not replicated: DONE before the object joined";
    // Rounds confirm a bounded number of scans and DONE does not check the rest: listed, unlinked from its target.
    static constexpr TStringBuf notScanned = "Initial scan not checked: DONE before its completion was confirmed";
    static constexpr TStringBuf notAdopted = "Replica may not follow this source: DONE before its legacy target was adopted";
    const auto rid = replication.GetId();
    auto& state = replication.GetSchemaSync();
    // Table targets whose own initial sync or that of one of their index targets is not done.
    THashSet<ui64> unsyncedTables;
    if (replication.GetConfig().GetInitialScan()) {
        THashMap<TString, ui64> tables;
        for (const auto* target : replication.GetTargets()) {
            if (target->GetKind() == TReplication::ETargetKind::Table) {
                tables.emplace(CanonizePath(target->GetSrcPath()), target->GetId());
            }
        }
        for (const auto* target : replication.GetTargets()) {
            if (replication.IsInitialSyncDone(target->GetId())) {
                continue;
            }
            if (target->GetKind() == TReplication::ETargetKind::Table) {
                unsyncedTables.insert(target->GetId());
            } else if (target->GetKind() == TReplication::ETargetKind::IndexTable) {
                if (const auto* tid = tables.FindPtr(CanonizePath(TString(ExtractParent(target->GetSrcIndexPath()))))) {
                    unsyncedTables.insert(*tid);
                }
            }
        }
    }
    // A target made before the catalog replicates its object without a row: a deferred adoption is not unjoined.
    THashSet<ui64> linked;
    for (const auto& [_, object] : state.Objects) {
        linked.insert(object.TargetId);
    }
    THashMap<TString, const TReplication::ITarget*> legacyBySrcPath;
    for (const auto* target : replication.GetTargets()) {
        if (EqualToOneOf(target->GetKind(), TReplication::ETargetKind::Table, TReplication::ETargetKind::Topic)
            && !linked.contains(target->GetId()))
        {
            legacyBySrcPath.emplace(CanonizePath(target->GetSrcPath()), target);
        }
    }
    TMap<ui64, TSchemaObject> kept;
    for (auto& [id, object] : state.Objects) {
        const auto* legacy = object.TargetId ? nullptr : legacyBySrcPath.Value(object.SrcPath, nullptr);
        if (legacy && legacy->GetKind() == object.Kind && CanonizePath(legacy->GetDstPath()) == CanonizePath(object.DstPath)) {
            // Only adoption proves the legacy target follows this source rather than an earlier one at its path.
            object.Issue = TString(notAdopted);
            PersistSchemaObject(db, rid, object);
            kept.emplace(id, std::move(object));
            continue;
        }
        const bool unsynced = unsyncedTables.contains(object.TargetId);
        // A table that lacks indexes on the replica is listed with them, unlinked from its target.
        if (object.State == ESchemaObjectState::Active && (unsynced || !object.TargetId || !object.NotReplicatedIndexes.empty())) {
            if (object.TargetId) {
                object.TargetId = 0;
                if (unsynced) {
                    object.Issue = TString(notScanned);
                }
                PersistSchemaObject(db, rid, object);
            }
            kept.emplace(id, std::move(object));
            continue;
        }
        const bool unjoined = !object.TargetId
            && (object.State == ESchemaObjectState::Pending || object.State == ESchemaObjectState::Blocked);
        if (!unjoined) {
            EraseSchemaObject(db, rid, id);
            continue;
        }
        if (!object.Issue.StartsWith(notJoined)) {
            object.Issue = object.Issue ? TString(TStringBuilder() << notJoined << ": " << object.Issue) : TString(notJoined);
            PersistSchemaObject(db, rid, object);
        }
        kept.emplace(id, std::move(object));
    }
    // The last walk's topics that are not replicated stay listed as rows with their reasons.
    THashSet<TString> keptPaths;
    for (const auto& [_, object] : kept) {
        if (object.Kind == TReplication::ETargetKind::Topic) {
            keptPaths.insert(object.SrcPath);
        }
    }
    for (const auto& entry : state.NotReplicatedObjects) {
        if (!entry.Topic || !keptPaths.insert(entry.SrcPath).second) {
            continue;
        }
        // An unadopted legacy mirror at the path may still follow an earlier topic there.
        const auto* legacy = legacyBySrcPath.Value(entry.SrcPath, nullptr);
        const TStringBuf prefix = legacy && legacy->GetKind() == TReplication::ETargetKind::Topic
            ? notAdopted : TStringBuf("Not replicated");
        TSchemaObject object{.Id = state.NextObjectId++, .SrcPath = entry.SrcPath, .State = ESchemaObjectState::Blocked,
            .Issue = TStringBuilder() << prefix << ": " << entry.Reason, .Kind = TReplication::ETargetKind::Topic};
        PersistSchemaObject(db, rid, object);
        kept.emplace(object.Id, std::move(object));
    }
    db.Table<Schema::SchemaSync>().Key(rid).Delete();
    state = {};
    state.Objects = std::move(kept);
}

void TController::UpdateSchemaSyncCounters(ui64 rid) {
    auto replication = Find(rid);
    // Rows kept at DONE only describe what was left out; nothing degrades any more.
    if (!replication || !IsSchemaSync(replication->GetConfig()) || replication->GetState() == TReplication::EState::Done) {
        SchemaSyncCounts.erase(rid);
        return UpdateSchemaSyncCounters();
    }
    const auto& state = replication->GetSchemaSync();
    TSchemaSyncCounts counts;
    counts.FailedTargets = CountFailedTargets(*replication);
    counts.NotReplicatedObjects = state.NotReplicatedObjects.size() + state.LegacyNotReplicatedCount;
    for (const auto& [_, object] : state.Objects) {
        counts.NotReplicatedObjects += object.NotReplicatedIndexes.size();
        counts.BlockedObjects += object.State == ESchemaObjectState::Blocked;
        counts.PendingObjects += object.State == ESchemaObjectState::Pending;
    }
    SchemaSyncCounts[rid] = counts;
    UpdateSchemaSyncCounters();
}

void TController::UpdateSchemaSyncCounters() {
    TSchemaSyncCounts total;
    for (const auto& [_, counts] : SchemaSyncCounts) {
        total.FailedTargets += counts.FailedTargets;
        total.NotReplicatedObjects += counts.NotReplicatedObjects;
        total.BlockedObjects += counts.BlockedObjects;
        total.PendingObjects += counts.PendingObjects;
    }
    TabletCounters->Simple()[COUNTER_SCHEMA_SYNC_FAILED_TARGETS] = total.FailedTargets;
    TabletCounters->Simple()[COUNTER_SCHEMA_SYNC_NOT_REPLICATED_OBJECTS] = total.NotReplicatedObjects;
    TabletCounters->Simple()[COUNTER_SCHEMA_SYNC_BLOCKED_OBJECTS] = total.BlockedObjects;
    TabletCounters->Simple()[COUNTER_SCHEMA_SYNC_PENDING_OBJECTS] = total.PendingObjects;
}

void TController::RunTxSchemaSyncRoundResult(TEvPrivate::TEvSchemaRoundResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxSchemaSyncRoundResult(this, ev), ctx);
}

}
