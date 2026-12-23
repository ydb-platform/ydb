#include "controller_impl.h"
#include "secret_resolver.h"
#include "target_table.h"
#include "target_topic.h"
#include "target_cdc.h"
#include "target_transfer.h"

#include <ydb/core/base/path.h>
#include <ydb/core/tx/replication/controller/protos/cdc_target.pb.h>
#include <ydb/core/tx/replication/controller/protos/schema_barrier.pb.h>

#include <util/string/split.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::REPLICATION_CONTROLLER

namespace NKikimr::NReplication::NController {

namespace {

void DeleteCompletedSplitMergeWorkers(NIceDb::TNiceDb& db, const TVector<TWorkerId>& parents) {
    using Schema = TControllerSchema;
    for (const auto& parent : parents) {
        db.Table<Schema::CompletedSplitMergeWorkers>().Key(parent.ReplicationId(), parent.TargetId(), parent.WorkerId()).Delete();
    }
}

}

class TController::TTxInit: public TTxBase {
    bool CanRestoreAuthenticationRevision = false;

    template <typename TRowset>
    class TSysParamLoader: public ISysParamLoader {
    public:
        explicit TSysParamLoader(TRowset& rowset)
            : Rowset(rowset)
        {
        }

        ui64 LoadInt() { return Rowset.template GetValue<Schema::SysParams::IntValue>(); }
        TString LoadText() { return Rowset.template GetValue<Schema::SysParams::TextValue>(); }
        TString LoadBinary() { return Rowset.template GetValue<Schema::SysParams::BinaryValue>(); }

    private:
        TRowset& Rowset;
    };

    bool LoadSysParams(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::SysParams>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        auto loader = MakeHolder<TSysParamLoader<decltype(rowset)>>(rowset);
        while (!rowset.EndOfSet()) {
            Self->SysParams.Load(rowset.GetValue<Schema::SysParams::Id>(), loader.Get());
            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadControllerBoots(NIceDb::TNiceDb& db) {
        using TBoots = Schema::ControllerBoots;
        auto rows = db.Table<TBoots>().Select();
        if (!rows.IsReady()) {
            return false;
        }

        // A write by an older controller breaks the chain. It could have
        // replaced the error without clearing the recovery marker.
        ui32 previous = 0;
        bool continuous = true;
        CanRestoreAuthenticationRevision = false;
        while (!rows.EndOfSet()) {
            const auto generation = rows.GetValue<TBoots::Generation>();
            if (previous) {
                continuous = continuous && rows.GetValue<TBoots::PreviousDataGeneration>() == previous;
                db.Table<TBoots>().Key(previous).Delete();
            }
            if (generation == Self->Executor()->Generation()) {
                CanRestoreAuthenticationRevision = previous && continuous;
            }
            previous = generation;
            if (!rows.Next()) {
                return false;
            }
        }
        return true;
    }

    bool LoadReplications(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::Replications>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto rid = rowset.GetValue<Schema::Replications::Id>();
            const auto pathId = TPathId(
                rowset.GetValue<Schema::Replications::PathOwnerId>(),
                rowset.GetValue<Schema::Replications::PathLocalId>()
            );
            const auto config = rowset.GetValue<Schema::Replications::Config>();
            const auto state = rowset.GetValue<Schema::Replications::State>();
            const auto issue = rowset.GetValue<Schema::Replications::Issue>();
            const auto nextTid = rowset.GetValue<Schema::Replications::NextTargetId>();
            const auto desiredState = rowset.GetValue<Schema::Replications::DesiredState>();
            const auto database = rowset.GetValue<Schema::Replications::Database>();

            auto replication = Self->Add(rid, pathId, config, database);
            replication->SetState(state, issue);
            if (rowset.GetValueOrDefault<Schema::Replications::SourceOffsetMismatch>(false)) {
                Self->ReplicationsWithSourceOffsetMismatch.insert(rid);
            }
            replication->SetNextTargetId(nextTid);
            replication->SetDesiredState(desiredState);
            const auto storedRevision = rowset.GetValueOrDefault<Schema::Replications::AuthenticationRecoverySecretRevision>(TString());
            const auto failedTarget = rowset.GetValueOrDefault<Schema::Replications::AuthenticationRecoveryTargetId>(0);
            if (CanRestoreAuthenticationRevision
                && state == TReplication::EState::Error && desiredState == TReplication::EState::Ready)
            {
                if (storedRevision == MissingIndexStreamRecoveryMarker) {
                    replication->SetAuthenticationError(storedRevision, 0);
                } else if (failedTarget && GetSecretRefreshDelay(storedRevision, storedRevision)) {
                    replication->SetAuthenticationError(storedRevision, failedTarget);
                }
            }
            if (replication->GetAuthenticationErrorRevision() != storedRevision
                || replication->GetAuthenticationErrorTargetId() != failedTarget)
            {
                PersistReplicationState(db, *replication);
            }
            Self->CommittedVersions[rid] = TRowVersion(
                rowset.GetValueOrDefault<Schema::Replications::CommittedStep>(0),
                rowset.GetValueOrDefault<Schema::Replications::CommittedTxId>(0));
            if (rowset.GetValueOrDefault<Schema::Replications::FirstCommitProposed>(true)) {
                Self->ReplicationsWithProposedFirstCommit.insert(rid);
            }
            if (rowset.GetValueOrDefault<Schema::Replications::DeferredAlter>(false)) {
                Self->DeferredAlters.insert(rid);
            }

            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadSchemaSync(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::SchemaSync>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto rid = rowset.GetValue<Schema::SchemaSync::ReplicationId>();
            auto replication = Self->Find(rid);
            Y_VERIFY_S(replication, "Unknown replication: " << rid);

            auto& state = replication->GetSchemaSync();
            if (rowset.HaveValue<Schema::SchemaSync::Version>()) {
                state.Version = rowset.GetValue<Schema::SchemaSync::Version>();
            }
            state.LastRoundTime = TInstant::MicroSeconds(rowset.GetValueOrDefault<Schema::SchemaSync::LastRoundTime>(0));
            state.LastWalkTime = TInstant::MicroSeconds(rowset.GetValueOrDefault<Schema::SchemaSync::LastWalkTime>(0));
            state.InitialRoundDone = rowset.GetValueOrDefault<Schema::SchemaSync::InitialRoundDone>(false);
            state.RoundIssue = rowset.GetValue<Schema::SchemaSync::RoundIssue>();
            state.NextObjectId = rowset.GetValueOrDefault<Schema::SchemaSync::NextObjectId>(1);
            if (rowset.HaveValue<Schema::SchemaSync::NotReplicated>()) {
                state.NotReplicatedObjects = ParseNotReplicatedObjects(rowset.GetValue<Schema::SchemaSync::NotReplicated>());
            } else {
                state.LegacyNotReplicatedCount = rowset.GetValueOrDefault<Schema::SchemaSync::NotReplicatedCount>(0);
            }
            state.SourceDatabaseIdentity = rowset.GetValue<Schema::SchemaSync::SourceDatabaseIdentity>();
            state.SourceRootIdentities = ParseRootIdentities(rowset.GetValue<Schema::SchemaSync::SourceRootIdentities>());

            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadSchemaObjects(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::SchemaObjects>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto rid = rowset.GetValue<Schema::SchemaObjects::ReplicationId>();
            auto replication = Self->Find(rid);
            Y_VERIFY_S(replication, "Unknown replication: " << rid);

            TSchemaObject object;
            object.Id = rowset.GetValue<Schema::SchemaObjects::Id>();
            object.SrcPath = rowset.GetValue<Schema::SchemaObjects::SrcPath>();
            object.DstPath = rowset.GetValue<Schema::SchemaObjects::DstPath>();
            object.SrcIdentity = rowset.GetValue<Schema::SchemaObjects::SrcIdentity>();
            object.State = rowset.GetValue<Schema::SchemaObjects::State>();
            object.TargetId = rowset.GetValueOrDefault<Schema::SchemaObjects::TargetId>(0);
            object.MissingCount = rowset.GetValueOrDefault<Schema::SchemaObjects::MissingCount>(0);
            object.Issue = rowset.GetValue<Schema::SchemaObjects::Issue>();
            object.NotReplicatedIndexes = MergeNotReplicatedReasons(
                rowset.GetValueOrDefault<Schema::SchemaObjects::NotReplicatedIndexes>(),
                rowset.GetValueOrDefault<Schema::SchemaObjects::NotReplicatedReasons>());
            object.Kind = rowset.GetValueOrDefault<Schema::SchemaObjects::Kind>();
            object.PartitionCount = rowset.GetValueOrDefault<Schema::SchemaObjects::PartitionCount>();
            object.RetryAfter = TInstant::MicroSeconds(rowset.GetValueOrDefault<Schema::SchemaObjects::RetryAfter>());
            object.RetryDelay = TDuration::MicroSeconds(rowset.GetValueOrDefault<Schema::SchemaObjects::RetryDelay>());
            object.RemovalRetryAfter = TInstant::MicroSeconds(rowset.GetValueOrDefault<Schema::SchemaObjects::RemovalRetryAfter>());
            object.RemovalRetryDelay = TDuration::MicroSeconds(rowset.GetValueOrDefault<Schema::SchemaObjects::RemovalRetryDelay>());
            object.RemovalAttemptDelayed = rowset.GetValueOrDefault<Schema::SchemaObjects::RemovalAttemptDelayed>();
            if (object.TargetId && object.SrcIdentity) {
                replication->GetSchemaSync().Identified.insert(object.TargetId);
            }
            replication->GetSchemaSync().Objects[object.Id] = std::move(object);

            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadTargets(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::Targets>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto rid = rowset.GetValue<Schema::Targets::ReplicationId>();
            const auto tid = rowset.GetValue<Schema::Targets::Id>();
            const auto kind = rowset.GetValue<Schema::Targets::Kind>();
            const auto srcPath = rowset.GetValue<Schema::Targets::SrcPath>();
            const auto dstPath = rowset.GetValue<Schema::Targets::DstPath>();
            const auto dstState = rowset.GetValue<Schema::Targets::DstState>();
            const auto srcIsImpl = rowset.GetValue<Schema::Targets::SrcIsImpl>();
            const auto issue = rowset.GetValue<Schema::Targets::Issue>();
            const auto workerSetComplete =
                rowset.GetValueOrDefault<Schema::Targets::WorkerSetComplete>(false);
            const auto dstPathId = TPathId(
                rowset.GetValue<Schema::Targets::DstPathOwnerId>(),
                rowset.GetValue<Schema::Targets::DstPathLocalId>()
            );

            auto replication = Self->Find(rid);
            Y_VERIFY_S(replication, "Unknown replication: " << rid);

            TReplication::ITarget::IConfig::TPtr config;
            switch (kind) {
            case TReplication::ETargetKind::Table:
                config = std::make_shared<TTargetTable::TTableConfig>(srcPath, dstPath);
                break;
            case TReplication::ETargetKind::IndexTable:
                config = std::make_shared<TTargetIndexTable::TIndexTableConfig>(srcPath, dstPath, srcIsImpl);
                break;
            case TReplication::ETargetKind::Transfer:
                config = std::make_shared<TTargetTransfer::TTransferConfig>(srcPath, dstPath, replication->GetConfig());
                break;
            case TReplication::ETargetKind::CdcTopic: {
                NKikimrReplicationController::TCdcTarget cdc;
                Y_ABORT_UNLESS(cdc.ParseFromString(rowset.GetValue<Schema::Targets::CdcState>()));
                config = TTargetCdcTopic::MakeConfig(srcPath, dstPath, cdc);
                break;
            }
            case TReplication::ETargetKind::Topic:
                config = std::make_shared<TTargetTopic::TTopicConfig>(srcPath, dstPath);
                break;
            }

            auto* target = replication->AddTarget(tid, kind, config);
            Y_ABORT_UNLESS(target);

            // Resume legacy attachment through the current destination validation path.
            target->SetDstState(dstState == TReplication::EDstState::Attaching
                ? TReplication::EDstState::Alter
                : dstState);
            target->SetDstPathId(dstPathId);
            target->SetIssue(issue);
            TVector<TString> notReplicatedIndexes;
            StringSplitter(rowset.GetValueOrDefault<Schema::Targets::NotReplicatedIndexes>(TString()))
                .Split('/').SkipEmpty().Collect(&notReplicatedIndexes);
            target->SetNotReplicatedIndexes(notReplicatedIndexes);
            const auto indexBuild = rowset.GetValueOrDefault<Schema::Targets::IndexBuild>(TString());
            if (indexBuild) {
                target->SetIndexBuild(true);
                Y_ABORT_UNLESS(Self->IndexBuilds[std::make_pair(rid, tid)].ParseFromString(indexBuild));
            }

            if (workerSetComplete) {
                Self->CompleteWorkerSets.insert({rid, tid});
            }
            if (rowset.GetValueOrDefault<Schema::Targets::InitialSyncDone>(false)) {
                replication->MarkInitialSyncDone(tid);
            }
            if (rowset.HaveValue<Schema::Targets::HeldError>()) {
                replication->HoldTarget(tid, rowset.GetValue<Schema::Targets::HeldError>());
            }
            const auto barrierPhase = rowset.GetValueOrDefault<Schema::Targets::SchemaBarrierPhase>(0);
            if (barrierPhase) {
                auto& barrier = Self->SchemaBarriers[{rid, tid}];
                barrier.Phase = static_cast<ESchemaBarrierPhase>(barrierPhase);
                Y_ABORT_UNLESS(barrier.Schema.ParseFromString(
                    rowset.GetValue<Schema::Targets::SchemaBarrierChange>()));
                barrier.DstAlterTxId = rowset.GetValueOrDefault<Schema::Targets::DstAlterTxId>(0);
                barrier.DstAlterBuildIndex = rowset.GetValueOrDefault<Schema::Targets::DstAlterBuildIndex>(TString());
                NKikimrReplicationController::TSchemaBarrierFlushTxIds writeTxIdsBeforeSchemaChange;
                Y_ABORT_UNLESS(writeTxIdsBeforeSchemaChange.ParseFromString(
                    rowset.GetValueOrDefault<Schema::Targets::SchemaBarrierFlushTxIds>(TString())));
                barrier.WriteTxIdsBeforeSchemaChange.assign(
                    writeTxIdsBeforeSchemaChange.GetWriteTxIds().begin(),
                    writeTxIdsBeforeSchemaChange.GetWriteTxIds().end());
            }

            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool ApplySchemaObjectNotReplicatedIndexes() {
        for (const auto& [_, replication] : Self->Replications) {
            if (!IsSchemaSync(replication->GetConfig())) {
                continue;
            }
            for (const auto& [_, object] : replication->GetSchemaSync().Objects) {
                auto* target = object.TargetId ? replication->FindTarget(object.TargetId) : nullptr;
                if (target && target->GetKind() == TReplication::ETargetKind::Table) {
                    target->SetNotReplicatedIndexes(SrcPaths(object.NotReplicatedIndexes));
                }
            }
        }
        return true;
    }

    bool LoadSrcStreams(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::SrcStreams>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto rid = rowset.GetValue<Schema::SrcStreams::ReplicationId>();
            const auto tid = rowset.GetValue<Schema::SrcStreams::TargetId>();
            const auto name = rowset.GetValue<Schema::SrcStreams::Name>();
            const auto state = rowset.GetValue<Schema::SrcStreams::State>();
            const auto consumerName = rowset.GetValueOrDefault<Schema::SrcStreams::ConsumerName>(ReplicationConsumerName);

            auto replication = Self->Find(rid);
            Y_VERIFY_S(replication, "Unknown replication: " << rid);

            auto* target = replication->FindTarget(tid);
            Y_VERIFY_S(target, "Unknown target"
                << ": rid# " << rid
                << ", tid# " << tid);

            target->SetStreamName(name);
            replication->SetIndexStreamCreationStep(tid, rowset.GetValueOrDefault<Schema::SrcStreams::CreationStep>(0));
            target->SetStreamState(state);
            if ((state == TReplication::EStreamState::Removed || state == TReplication::EStreamState::Ready)
                && target->GetDstState() != TReplication::EDstState::Removing
                && rowset.GetValueOrDefault<Schema::SrcStreams::MissingIndexStream>(false))
            {
                replication->MarkMissingIndexStream(tid);
                // An older controller can set this target Ready during a PAUSE/RESUME.
                if (target->GetDstState() == TReplication::EDstState::Ready) {
                    target->SetDstState(TReplication::EDstState::Error);
                    db.Table<Schema::Targets>().Key(rid, tid).Update<Schema::Targets::DstState>(target->GetDstState());
                    if (replication->GetOperationalState() == TReplication::EState::Ready) {
                        replication->SetState(TReplication::EState::Ready);
                        PersistReplicationState(db, *replication);
                    }
                }
            }
            target->SetStreamConsumerName(consumerName);
            if (rowset.HaveValue<Schema::SrcStreams::SchemaChanges>()) {
                target->SetStreamSchemaChanges(rowset.GetValue<Schema::SrcStreams::SchemaChanges>());
            }

            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadTxIds(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::TxIds>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        TAssignedTxIds assignedTxIds;
        while (!rowset.EndOfSet()) {
            const auto txId = rowset.GetValue<Schema::TxIds::WriteTxId>();
            const auto version = TRowVersion(
                rowset.GetValue<Schema::TxIds::VersionStep>(),
                rowset.GetValue<Schema::TxIds::VersionTxId>()
            );
            const auto from = TRowVersion(
                rowset.GetValueOrDefault<Schema::TxIds::FromVersionStep>(version.Step),
                rowset.GetValueOrDefault<Schema::TxIds::FromVersionTxId>(version.TxId)
            );

            auto res = assignedTxIds.emplace(TWriteTxRange{.From = from, .To = version}, txId);
            Y_VERIFY_S(res.second, "Duplicate version: " << version);

            if (!rowset.Next()) {
                return false;
            }
        }

        Self->GlobalWriteTxs = TGlobalWriteTxs(GlobalWriteTxsConfig, Self->AllocatedTxIds, std::move(assignedTxIds));
        return true;
    }

    bool LoadProcessedSourceOffsets(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::ProcessedSourceOffsets>().Select();
        if (!rowset.IsReady()) {
            return false;
        }
        while (!rowset.EndOfSet()) {
            const TWorkerId id(rowset.GetValue<Schema::ProcessedSourceOffsets::ReplicationId>(),
                rowset.GetValue<Schema::ProcessedSourceOffsets::TargetId>(),
                rowset.GetValue<Schema::ProcessedSourceOffsets::WorkerId>());
            const auto nextOffset = rowset.GetValue<Schema::ProcessedSourceOffsets::NextOffset>();
            Self->ProcessedSourceOffsets[id] = {nextOffset, nextOffset};
            if (!rowset.Next()) {
                return false;
            }
        }
        return true;
    }

    bool LoadWorkers(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::Workers>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto id = TWorkerId(
                rowset.GetValue<Schema::Workers::ReplicationId>(),
                rowset.GetValue<Schema::Workers::TargetId>(),
                rowset.GetValue<Schema::Workers::WorkerId>()
            );
            const auto version = TRowVersion(
                rowset.GetValue<Schema::Workers::HeartbeatVersionStep>(),
                rowset.GetValue<Schema::Workers::HeartbeatVersionTxId>()
            );

            auto* worker = Self->GetOrCreateWorker(id);
            // Zero denotes a registered worker that has not reported a
            // heartbeat yet and must not join a recovered heartbeat quorum.
            if (version != TRowVersion::Min() && Self->IsHeartbeatParticipant(id)) {
                worker->SetHeartbeat(version);
                Self->WorkersWithHeartbeat.insert(id);
                Self->WorkersByHeartbeat[version].insert(id);
            }

            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadCompletedSplitMergeWorkers(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::CompletedSplitMergeWorkers>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            Self->SplitMergeTransitions.CompleteTransition(TWorkerId(
                rowset.GetValue<Schema::CompletedSplitMergeWorkers::ReplicationId>(),
                rowset.GetValue<Schema::CompletedSplitMergeWorkers::TargetId>(),
                rowset.GetValue<Schema::CompletedSplitMergeWorkers::WorkerId>()));
            if (!rowset.Next()) {
                return false;
            }
        }

        return true;
    }

    bool LoadSchemaBarrierWorkers(NIceDb::TNiceDb& db) {
        auto workers = db.Table<Schema::SchemaBarrierWorkers>().Select();
        if (!workers.IsReady()) {
            return false;
        }
        while (!workers.EndOfSet()) {
            const auto key = std::make_pair(
                workers.GetValue<Schema::SchemaBarrierWorkers::ReplicationId>(),
                workers.GetValue<Schema::SchemaBarrierWorkers::TargetId>());
            auto it = Self->SchemaBarriers.find(key);
            Y_ABORT_UNLESS(it != Self->SchemaBarriers.end(), "Barrier member without barrier");
            const auto id = TWorkerId(key.first, key.second,
                workers.GetValue<Schema::SchemaBarrierWorkers::WorkerId>());
            it->second.ExpectedWorkers.insert(id);
            if (workers.GetValue<Schema::SchemaBarrierWorkers::Reported>()) {
                it->second.ReportedWorkers.insert(id);
                it->second.WorkerOffsets[id] = workers.GetValue<Schema::SchemaBarrierWorkers::Offset>();
            }

            if (workers.GetValueOrDefault<Schema::SchemaBarrierWorkers::IndexMetadata>(false)) {
                it->second.IndexMetadataWorkers.insert(id);
            }

            if (workers.GetValue<Schema::SchemaBarrierWorkers::Applied>()) {
                it->second.AppliedWorkers.insert(id);
            }
            if (workers.GetValue<Schema::SchemaBarrierWorkers::Completed>()) {
                it->second.CompletedWorkers.insert(id);
            }
            if (!workers.Next()) {
                return false;
            }
        }
        return true;
    }

    bool LoadIndexBuildWorkers(NIceDb::TNiceDb& db) {
        auto rowset = db.Table<Schema::IndexBuildWorkers>().Select();
        if (!rowset.IsReady()) {
            return false;
        }

        while (!rowset.EndOfSet()) {
            const auto id = TWorkerId(
                rowset.GetValue<Schema::IndexBuildWorkers::ReplicationId>(),
                rowset.GetValue<Schema::IndexBuildWorkers::TargetId>(),
                rowset.GetValue<Schema::IndexBuildWorkers::WorkerId>());
            Y_ABORT_UNLESS(Self->IndexBuildProgress[id].ParseFromString(
                rowset.GetValue<Schema::IndexBuildWorkers::Progress>()));
            if (!rowset.Next()) {
                return false;
            }
        }
        return true;
    }

    bool ForgetTransitionsOfLoadedWorkers(NIceDb::TNiceDb& db) {
        TVector<TWorkerId> parents;
        for (const auto& [id, _] : Self->Workers) {
            if (Self->SplitMergeTransitions.IsTransitionCompleted(id)) {
                parents.push_back(id);
            }
        }
        Self->SplitMergeTransitions.ForgetTransitions(parents);
        DeleteCompletedSplitMergeWorkers(db, parents);
        return true;
    }

    bool LoadChecksumResults(NIceDb::TNiceDb& db) {
        using T = Schema::ChecksumResults;
        auto rows = db.Table<T>().Select();
        if (!rows.IsReady()) {
            return false;
        }

        while (!rows.EndOfSet()) {
            const auto key = std::make_pair(rows.GetValue<T::ReplicationId>(), rows.GetValue<T::TargetId>());
            const TRowVersion version(rows.GetValue<T::SourceStep>(), rows.GetValue<T::SourceTxId>());
            auto& checksums = Self->ChecksumStates[key];
            if (rows.HaveValue<T::ReplicaChecksumTable>()) {
                checksums.RestoreCheck(version, rows.GetValue<T::ReplicaChecksumTable>());
            }
            if (rows.HaveValue<T::Result>()) {
                checksums.RestoreResult(version, rows.GetValue<T::Result>());
            }
            if (!rows.Next()) {
                return false;
            }
        }

        for (auto& [key, checksums] : Self->ChecksumStates) {
            checksums.PruneResults(key, db);
        }

        return true;
    }

    inline bool Load(NIceDb::TNiceDb& db) {
        Self->Reset();
        return LoadSysParams(db)
            && LoadControllerBoots(db)
            && LoadReplications(db)
            && LoadSchemaSync(db)
            && LoadSchemaObjects(db)
            && LoadTargets(db)
            && ApplySchemaObjectNotReplicatedIndexes()
            && LoadSrcStreams(db)
            && LoadTxIds(db)
            && LoadWorkers(db)
            && LoadCompletedSplitMergeWorkers(db)
            && LoadSchemaBarrierWorkers(db)
            && LoadIndexBuildWorkers(db)
            && LoadProcessedSourceOffsets(db)
            && LoadChecksumResults(db)
            && ForgetTransitionsOfLoadedWorkers(db)
            && MarkCatalogTargetsLate();
    }

    // Whether a catalog target joined late is not persisted: after a restart none of them hides the lag until it reports.
    bool MarkCatalogTargetsLate() {
        for (const auto& [_, replication] : Self->Replications) {
            if (!IsSchemaSync(replication->GetConfig())) {
                continue;
            }
            // One pass: a catalog object owns its table target and the index targets under that table.
            THashSet<ui64> tables;
            THashSet<TString> tablePaths;
            for (const auto& [_, object] : replication->GetSchemaSync().Objects) {
                if (const auto* table = object.TargetId ? replication->FindTarget(object.TargetId) : nullptr) {
                    tables.insert(table->GetId());
                    tablePaths.insert(CanonizePath(table->GetSrcPath()));
                }
            }
            for (const auto* target : replication->GetTargets()) {
                const bool owned = target->GetKind() == TReplication::ETargetKind::IndexTable
                    ? tablePaths.contains(CanonizePath(TString(ExtractParent(target->GetSrcIndexPath()))))
                    : tables.contains(target->GetId());
                if (owned) {
                    replication->MarkLateTarget(target->GetId());
                }
            }
        }
        return true;
    }

public:
    explicit TTxInit(TSelf* self)
        : TTxBase("TxInit", self)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_INIT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Execute");

        NIceDb::TNiceDb db(txc.DB);
        return Load(db);
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT(TxLogPrefix);
        YDB_LOG_DEBUG_CTX(ctx, "Complete");

        Self->SwitchToWork(ctx);
    }

}; // TTxInit

void TController::RunTxInit(const TActorContext& ctx) {
    Execute(new TTxInit(this), ctx);
}

}
