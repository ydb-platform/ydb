#include "distconf.h"
#include "distconf_quorum.h"

namespace NKikimr::NStorage {

    void TDistributedConfigKeeper::ObserveVotingLayout(const NKikimrBlobStorage::TConfigVoters& layout) {
        if (layout.GetGeneration() <= VotingLayout.GetGeneration() || !layout.DisksSize()) {
            return;
        }
        VotingLayout = layout;
        QuorumValid = false;
        if (Binding && Binding->SessionId) {
            auto push = std::make_unique<TEvNodeConfigPush>();
            *push->Record.MutableVotingLayout() = VotingLayout;
            SendEvent(*Binding, std::move(push));
        }
    }

    void TDistributedConfigKeeper::ObservePendingCommit(const NKikimrBlobStorage::TPDiskMetadataRecord& record) {
        const auto& pending = record.GetProposedStorageConfig();
        if (StorageConfig && UsesConfigBallot(*StorageConfig) && pending.GetGeneration() > VotingLayout.GetGeneration()
                && !record.GetCommitPendingFingerprint().empty() && IsValidConfigBallotRecord(record)
                && UsesConfigBallot(pending) && pending.GetClusterUUID() == StorageConfig->GetClusterUUID()
                && pending.GetSelfAssemblyUUID() == StorageConfig->GetSelfAssemblyUUID()) {
            ObserveVotingLayout(GetConfigVoters(pending));
        }
    }

    void TDistributedConfigKeeper::WriteConfigVotes(ui64 cookie, TScatterTask& task, const NKikimrBlobStorage::TConfigBallot& ballot,
            const NKikimrBlobStorage::TStorageConfig* proposed, bool commit) {
        if (!IsValidConfigBallot(ballot)) {
            return;
        }
        task.ConfigVote = std::make_unique<TConfigVoteState>();
        const bool accept = proposed && !commit;
        if (!SelfManagementEnabled || !LocalCommittedStorageConfig || !UsesConfigBallot(*LocalCommittedStorageConfig)
                || (accept && proposed->GetPrevConfig().GetGeneration() <= LocalCommittedStorageConfig->GetGeneration()
                    && !MatchesConfigOrParent(*proposed, *LocalCommittedStorageConfig))) {
            return;
        }

        const TActorId warden = MakeBlobStorageNodeWardenID(SelfId().NodeId());
        const auto& layout = task.Request.HasVotingLayout() ? task.Request.GetVotingLayout() : VotingLayout;
        TStorageConfigPtr config;
        for (const auto& disk : layout.GetDisks()) {
            if (TNodeIdentifier(disk.GetNodeId()) != SelfNode || !disk.HasGuid()) {
                continue;
            }
            const auto& path = disk.GetPath();
            if (proposed && !config) {
                config = std::make_shared<const NKikimrBlobStorage::TStorageConfig>(*proposed);
            }
            if (accept) {
                const ui64 parent = proposed->GetPrevConfig().GetGeneration();
                if (const auto it = PersistQ.find(path); it != PersistQ.end()
                        && it->second.front().Metadata->GetCommittedStorageConfig().GetGeneration() < parent) {
                    continue;
                }
                PendingAcceptParents[path] = parent;
            }
            task.ConfigVote->PendingPaths.insert(path);
            ++task.AsyncOperationsPending;
            auto request = NActors::MakeEventUnique<TEvNodeWardenWriteMetadata>(path, ballot, config, commit);
            request->Vote->ExpectedGuid = disk.GetGuid();
            request->Vote->VotingCluster.emplace(LocalCommittedStorageConfig->GetSelfAssemblyUUID());
            Send(warden, request.release(), 0, cookie);
        }
    }

    void TDistributedConfigKeeper::CheckVoterAfterRestart(const TString& path) {
        if (!LocalCommittedStorageConfig || !UsesConfigBallot(*LocalCommittedStorageConfig) || !MetadataByPath.contains(path)) {
            return;
        }
        const auto voters = GetConfigVoters(*LocalCommittedStorageConfig,
            BridgeInfo ? BridgeInfo->SelfNodePile->BridgePileId : TBridgePileId());
        for (const auto& disk : voters.GetDisks()) {
            if (disk.GetNodeId().GetNodeId() == SelfId().NodeId() && disk.GetPath() == path) {
                PersistConfig({}, {path});
                return;
            }
        }
    }

    void TDistributedConfigKeeper::Handle(TEvNodeWardenWriteMetadataResult::TPtr ev) {
        if (ev->Get()->EmptyVoter && !PersistQ.contains(ev->Get()->VotePath) && !PathsToRetry.contains(ev->Get()->VotePath)) {
            CheckVoterAfterRestart(ev->Get()->VotePath);
        }
        if (const auto& result = *ev->Get(); result.Outcome == NPDisk::EPDiskMetadataOutcome::OK && result.Record) {
            // Even a late vote must prevent acknowledgements of older beats.
            ObserveLeaseMetadata(result.VotePath, *result.Record);
            ObservePendingCommit(*result.Record);
        }
        const auto it = ScatterTasks.find(ev->Cookie);
        if (it == ScatterTasks.end()) {
            return;
        }
        auto& task = it->second;
        auto& result = *ev->Get();
        if (task.LocalContributionExpired || !task.ConfigVote || !task.ConfigVote->PendingPaths.erase(result.VotePath)) {
            return;
        }
        const bool prepare = task.Request.HasPrepareStorageConfig();
        const auto& proposal = task.Request.GetProposeStorageConfig();
        const auto& ballot = prepare ? task.Request.GetPrepareStorageConfig() : proposal.GetBallot();
        const bool ok = !result.Rejected && result.Outcome == NPDisk::EPDiskMetadataOutcome::OK && result.Record
            && ConfigBallotOrder(result.Record->GetPromisedBallot()) == ConfigBallotOrder(ballot);
        if (prepare) {
            auto *response = task.Response.MutablePrepareStorageConfig();
            response->SetHigherRound(Max(response->GetHigherRound(), result.HigherRound));
            if (ok) {
                TEvGather::TPrepareStorageConfig::TGroup group;
                group.MutableRecord()->Swap(&*result.Record);
                auto *disk = group.AddDisks();
                SelfNode.Serialize(disk->MutableNodeId());
                SetDiskPathAndGuid(disk, result.VotePath, result.Guid);
                MergePreparedGroup(task, group);
            }
        } else {
            auto *response = task.Response.MutableProposeStorageConfig();
            response->SetHigherRound(Max(response->GetHigherRound(), result.HigherRound));
            if (ok) {
                const auto& record = *result.Record;
                const TStorageConfigMeta value(proposal.GetConfig());
                const bool matches = TStorageConfigMeta(record.GetCommittedStorageConfig()) == value ||
                    (TStorageConfigMeta(record.GetProposedStorageConfig()) == value && (proposal.GetCommit()
                        ? record.GetCommitPendingFingerprint() == value.GetFingerprint()
                        : ConfigBallotOrder(record.GetAcceptedBallot()) == ConfigBallotOrder(ballot)));
                if (matches) {
                    SetDiskPathAndGuid(GetLocalProposeStatus(task)->AddSuccessfulDrives(), result.VotePath, result.Guid);
                }
            }
        }
        FinishAsyncOperation(ev->Cookie);
    }

    void TDistributedConfigKeeper::MergePreparedGroup(TScatterTask& task, TEvGather::TPrepareStorageConfig::TGroup& source) {
        auto& state = *task.ConfigVote;
        const auto& record = source.GetRecord();
        if (!record.HasCommittedStorageConfig() ||
                ConfigBallotOrder(record.GetPromisedBallot()) != ConfigBallotOrder(task.Request.GetPrepareStorageConfig())) {
            return;
        }
        const auto [round, rootId] = ConfigBallotOrder(record.GetAcceptedBallot());
        const auto key = std::tuple{TStorageConfigMeta(record.GetCommittedStorageConfig()),
            TStorageConfigMeta(record.GetProposedStorageConfig()), round, rootId, !record.GetCommitPendingFingerprint().empty()};
        TEvGather::TPrepareStorageConfig::TGroup *group = nullptr;
        for (auto& disk : *source.MutableDisks()) {
            if (!state.Disks.Add(disk.GetNodeId().GetNodeId(), disk)) {
                continue;
            }
            if (!group) {
                auto *response = task.Response.MutablePrepareStorageConfig();
                const auto [it, inserted] = state.Groups.emplace(key, response->GroupsSize());
                group = inserted ? response->AddGroups() : response->MutableGroups(it->second);
                if (inserted) {
                    group->MutableRecord()->Swap(source.MutableRecord());
                }
            }
            group->AddDisks()->Swap(&disk);
        }
    }

    void TDistributedConfigKeeper::Perform(TEvGather::TPrepareStorageConfig *response,
            const NKikimrBlobStorage::TConfigBallot& ballot, TScatterTask& task) {
        response->MutableBallot()->CopyFrom(ballot);
        if (!task.ConfigVote) {
            return;
        }
        for (auto& reply : task.CollectedResponses) {
            if (reply.GetAborted() || !reply.HasPrepareStorageConfig()) {
                continue;
            }
            auto *child = reply.MutablePrepareStorageConfig();
            if (ConfigBallotOrder(child->GetBallot()) != ConfigBallotOrder(ballot)) {
                continue;
            }
            response->SetHigherRound(Max(response->GetHigherRound(), child->GetHigherRound()));
            for (auto& group : *child->MutableGroups()) {
                MergePreparedGroup(task, group);
            }
        }
    }

} // namespace NKikimr::NStorage
