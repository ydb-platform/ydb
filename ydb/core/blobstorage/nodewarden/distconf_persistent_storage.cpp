#include "distconf.h"
#include "distconf_quorum.h"
#include <google/protobuf/util/json_util.h>

#include <library/cpp/openssl/crypto/sha.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    TActorId TDistributedConfigKeeper::ReadConfig(std::vector<TString> paths, ui64 cookie) {
        class TReaderActor : public TActorBootstrapped<TReaderActor> {
            const std::vector<TString> Paths;
            const ui64 Cookie;
            ui32 RepliesPending = 0;
            std::unique_ptr<TEvPrivate::TEvStorageConfigLoaded> Response = std::make_unique<TEvPrivate::TEvStorageConfigLoaded>();
            TActorId ParentId;

        public:
            TReaderActor(std::vector<TString> paths, ui64 cookie)
                : Paths(std::move(paths))
                , Cookie(cookie)
            {}

            void Bootstrap(TActorId parentId) {
                ParentId = parentId;

                YDB_LOG_DEBUG("TReaderActor bootstrap",
                    {"marker", "NWDC40"},
                    {"paths", Paths});

                const TActorId nodeWardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
                for (size_t index = 0; index < Paths.size(); ++index) {
                    Send(nodeWardenId, new TEvNodeWardenReadMetadata(Paths[index]), 0, index);
                    ++RepliesPending;
                }

                Become(&TThis::StateFunc);
                CheckIfDone();
            }

            void Handle(TEvNodeWardenReadMetadataResult::TPtr ev) {
                auto *msg = ev->Get();
                const size_t index = ev->Cookie;
                Y_ABORT_UNLESS(index < Paths.size());
                const TString& path = Paths[index];
                auto& record = msg->Record;

                YDB_LOG_DEBUG("TReaderActor result",
                    {"marker", "NWDC50"},
                    {"path", path},
                    {"outcome", msg->Outcome},
                    {"guid", msg->Guid},
                    {"record", record});

                switch (msg->Outcome) {
                    case NPDisk::EPDiskMetadataOutcome::OK:
                        if (HasLegacyProposal(record) && !CheckFingerprint(record.GetProposedStorageConfig())) {
                            Y_DEBUG_ABORT("ProposedStorageConfig metadata fingerprint incorrect");
                            Response->Errors.push_back(path);
                        } else if (record.HasCommittedStorageConfig() && !CheckFingerprint(record.GetCommittedStorageConfig())) {
                            Y_DEBUG_ABORT("CommittedStorageConfig metadata fingerprint incorrect");
                            Response->Errors.push_back(path);
                        } else {
                            Response->MetadataPerPath.emplace_back(path, std::move(record), msg->Guid);
                        }
                        break;

                    case NPDisk::EPDiskMetadataOutcome::NO_METADATA:
                        Response->NoMetadata.emplace_back(path, msg->Guid);
                        break;

                    case NPDisk::EPDiskMetadataOutcome::ERROR:
                        Response->Errors.push_back(path);
                        break;
                }
                --RepliesPending;
                if (Cookie && RepliesPending) {
                    Response->Complete = false;
                    Send(ParentId, Response.release(), 0, Cookie);
                    Response = std::make_unique<TEvPrivate::TEvStorageConfigLoaded>();
                }
                CheckIfDone();
            }

            void CheckIfDone() {
                if (!RepliesPending) {
                    Send(ParentId, Response.release(), 0, Cookie);
                    PassAway();
                }
            }

            STRICT_STFUNC(StateFunc,
                hFunc(TEvNodeWardenReadMetadataResult, Handle);
                cFunc(TEvents::TSystem::Poison, PassAway);
            )
        };
        return Register(new TReaderActor(std::move(paths), cookie));
    }

    void TDistributedConfigKeeper::WriteConfig(std::unique_ptr<TEvNodeWardenWriteMetadata> request, ui64 cookie) {
        class TWriterActor : public TActorBootstrapped<TWriterActor> {
            const TString Path;
            std::unique_ptr<TEvNodeWardenWriteMetadata> Request;
            const ui64 Cookie;
            TActorId ParentId;

        public:
            TWriterActor(std::unique_ptr<TEvNodeWardenWriteMetadata> request, ui64 cookie)
                : Path(request->Path)
                , Request(std::move(request))
                , Cookie(cookie)
            {}

            void Bootstrap(TActorId parentId) {
                ParentId = parentId;

                YDB_LOG_DEBUG("TWriterActor bootstrap",
                    {"marker", "NWDC51"},
                    {"path", Path},
                    {"record", Request->Record});

                const TActorId nodeWardenId = MakeBlobStorageNodeWardenID(SelfId().NodeId());
                Send(nodeWardenId, Request.release());

                Become(&TThis::StateFunc);
            }

            void Handle(TEvNodeWardenWriteMetadataResult::TPtr ev) {
                YDB_LOG_DEBUG("TWriterActor result",
                    {"marker", "NWDC52"},
                    {"path", Path},
                    {"outcome", ev->Get()->Outcome},
                    {"guid", ev->Get()->Guid});

                auto& result = *ev->Get();
                auto response = std::make_unique<TEvPrivate::TEvStorageConfigStored>();
                response->StatusPerPath.push_back({Path, result.Outcome == NPDisk::EPDiskMetadataOutcome::OK,
                    result.Guid, result.Rejected, std::move(result.Record), result.CheckpointRetry});
                Send(ParentId, response.release(), 0, Cookie);
                PassAway();
            }

            STRICT_STFUNC(StateFunc,
                hFunc(TEvNodeWardenWriteMetadataResult, Handle);
            )
        };
        Register(new TWriterActor(std::move(request), cookie));
    }

    void SetStorageConfigParent(NKikimrBlobStorage::TStorageConfig& config, const NKikimrBlobStorage::TStorageConfig& parent) {
        NKikimrBlobStorage::TStorageConfig prev;
        prev.SetGeneration(parent.GetGeneration());
        prev.SetFingerprint(parent.GetFingerprint());
        if (parent.HasDataCenterStates()) {
            prev.MutableDataCenterStates()->CopyFrom(parent.GetDataCenterStates());
        }
        if (parent.GetSelfManagementConfig().GetEnableDistconfCommitBarrier()) {
            prev.MutableSelfManagementConfig()->SetEnableDistconfCommitBarrier(true);
        }

        // Older roots use this list for new-node admission. Once all supported roots use their proposal base,
        // move this copy into the bootstrap block below.
        prev.MutableAllNodes()->CopyFrom(parent.GetAllNodes());

        // Bootstrap recovery checks that every drive in the original generation-zero base was read.
        const auto& bs = parent.GetBlobStorageConfig();
        if (config.GetGeneration() == 1 && !parent.GetGeneration() && bs.HasDefineBox()) {
            auto *drives = prev.MutableBlobStorageConfig();
            drives->MutableDefineBox()->CopyFrom(bs.GetDefineBox());
            drives->MutableDefineHostConfig()->CopyFrom(bs.GetDefineHostConfig());
        }

        // A repeated disable or conversion-finished request must recognize the transition it is confirming.
        if (!config.GetSelfManagementConfig().GetEnabled() && parent.GetSelfManagementConfig().GetEnabled()) {
            prev.MutableSelfManagementConfig()->SetEnabled(true);
        }
        const auto& details = parent.GetClusterStateDetails();
        if (!config.GetClusterStateDetails().GetBscConversionPending() && details.GetBscConversionPending()) {
            // Roots that validate the embedded parent on replay require exactly one pile while conversion is pending.
            prev.MutableClusterState()->CopyFrom(parent.GetClusterState());
            auto *previous = prev.MutableClusterStateDetails();
            previous->SetBscConversionPending(true);
            previous->SetBscConversionId(details.GetBscConversionId());
        }
        config.MutablePrevConfig()->Swap(&prev);
    }

    TString TDistributedConfigKeeper::CalculateFingerprint(const NKikimrBlobStorage::TStorageConfig& config) {
        NKikimrBlobStorage::TStorageConfig temp;
        temp.CopyFrom(config);
        UpdateFingerprint(&temp);
        return temp.GetFingerprint();
    }

    void TDistributedConfigKeeper::UpdateFingerprint(NKikimrBlobStorage::TStorageConfig *config) {
        config->ClearFingerprint();

        TString s;
        const bool success = config->SerializeToString(&s);
        Y_ABORT_UNLESS(success);

        auto digest = NOpenSsl::NSha1::Calc(s.data(), s.size());
        config->SetFingerprint(digest.data(), digest.size());
    }

    bool TDistributedConfigKeeper::CheckFingerprint(const NKikimrBlobStorage::TStorageConfig& config) {
        return CalculateFingerprint(config) == config.GetFingerprint();
    }

    bool ApplyVotingConfig(NKikimrBlobStorage::TPDiskMetadataRecord& current,
            const NKikimrBlobStorage::TPDiskMetadataRecord& update, bool checkpoint) {
        const auto& base = current.GetCommittedStorageConfig();
        if (HasConfigBallot(update) || !base.GetGeneration() || !TDistributedConfigKeeper::CheckFingerprint(base)) {
            return false;
        }
        const auto& published = update.GetCommittedStorageConfig();
        if (TStorageConfigMeta(base) == TStorageConfigMeta(published)) {
            if (checkpoint && current.HasRepairConfig()) {
                return true; // An initial read failure may have hidden the request from the keeper.
            }
            if (!checkpoint && !MatchesConfigOrParent(update.GetProposedStorageConfig(), base)) {
                return false;
            }
        } else if (!checkpoint || !IsVotingConfig(published) || base.GetGeneration() >= published.GetGeneration()
                || current.GetProposedStorageConfig().GetGeneration() > published.GetGeneration()
                || base.GetSelfAssemblyUUID() != published.GetSelfAssemblyUUID() || base.GetClusterUUID() != published.GetClusterUUID()) {
            return false;
        }
        current = update;
        return true;
    }

    bool IsValidConfigBallot(const NKikimrBlobStorage::TConfigBallot& ballot) {
        const auto& id = ballot.GetRootId();
        const auto root = ActorIdFromProto(id);
        return ballot.GetRound() && id.IsInitialized() && root && !root.IsService();
    }

    namespace {
        bool CanAdvanceCheckpoint(const NKikimrBlobStorage::TStorageConfig& next, const NKikimrBlobStorage::TStorageConfig& base) {
            const auto& parent = next.GetPrevConfig();
            return !parent.GetFingerprint().empty() && parent.GetGeneration() < next.GetGeneration()
                && (parent.GetGeneration() > base.GetGeneration() || TStorageConfigMeta(parent) == TStorageConfigMeta(base));
        }
    }

    bool IsValidConfigBallotRecord(const NKikimrBlobStorage::TPDiskMetadataRecord& record) {
        const auto& base = record.GetCommittedStorageConfig();
        const auto& proposed = record.GetProposedStorageConfig();
        const bool pending = !record.GetCommitPendingFingerprint().empty();
        if (!base.GetGeneration() || !TDistributedConfigKeeper::CheckFingerprint(base)
                || (pending && (!record.HasAcceptedBallot() || record.GetCommitPendingFingerprint() != proposed.GetFingerprint()))
                || (record.HasPromisedBallot() && !IsValidConfigBallot(record.GetPromisedBallot()))) {
            return false;
        }
        if (record.HasAcceptedBallot()) {
            return IsValidConfigBallot(record.GetAcceptedBallot())
                && ConfigBallotOrder(record.GetAcceptedBallot()) <= ConfigBallotOrder(record.GetPromisedBallot())
                && TDistributedConfigKeeper::CheckFingerprint(proposed)
                && CanAdvanceCheckpoint(proposed, base)
                && (pending || TStorageConfigMeta(proposed.GetPrevConfig()) == TStorageConfigMeta(base));
        }
        return !record.HasProposedStorageConfig() || (proposed.GetGeneration() <= base.GetGeneration()
            && TDistributedConfigKeeper::CheckFingerprint(proposed)
            && (proposed.GetGeneration() < base.GetGeneration() || proposed.GetFingerprint() == base.GetFingerprint()));
    }

    ui64 GetHigherPromisedRound(const NKikimrBlobStorage::TPDiskMetadataRecord& record,
            const NKikimrBlobStorage::TConfigBallot& ballot) {
        const auto& promised = record.GetPromisedBallot();
        return IsValidConfigBallot(promised) && ConfigBallotOrder(promised) > ConfigBallotOrder(ballot) ? promised.GetRound() : 0;
    }

    bool ApplyConfigBallot(NKikimrBlobStorage::TPDiskMetadataRecord& record,
            const NKikimrBlobStorage::TConfigBallot& ballot, const NKikimrBlobStorage::TStorageConfig* config, bool commit,
            const std::optional<TString>& votingCluster) {
        const auto& base = record.GetCommittedStorageConfig();
        if (votingCluster && (!IsVotingConfig(base) || base.GetSelfAssemblyUUID() != *votingCluster || (config
                && (config->GetSelfAssemblyUUID() != *votingCluster || config->GetClusterUUID() != base.GetClusterUUID())))) {
            return false;
        }
        const auto promised = ConfigBallotOrder(record.GetPromisedBallot());
        const auto requested = ConfigBallotOrder(ballot);
        if (!IsValidConfigBallot(ballot) || requested < promised || !IsValidConfigBallotRecord(record)) {
            return false;
        }
        if (!config) {
            if (commit) {
                return false;
            }
            record.MutablePromisedBallot()->CopyFrom(ballot);
            return true;
        }
        if (!votingCluster && requested != promised) {
            return false;
        }
        if (!TDistributedConfigKeeper::CheckFingerprint(*config)) {
            return false;
        }
        const auto& accepted = record.GetProposedStorageConfig();
        const bool sameAccepted = record.HasAcceptedBallot() && TStorageConfigMeta(accepted) == TStorageConfigMeta(*config);
        const bool pending = !record.GetCommitPendingFingerprint().empty();
        const bool sameRound = record.HasAcceptedBallot() && requested == ConfigBallotOrder(record.GetAcceptedBallot());
        if ((commit || votingCluster) && TStorageConfigMeta(base) == TStorageConfigMeta(*config)) {
            record.MutablePromisedBallot()->CopyFrom(ballot);
            return true;
        }
        if (commit) {
            if (!sameAccepted) {
                if (!CanAdvanceCheckpoint(*config, pending ? accepted : base)
                        || (sameRound && TStorageConfigMeta(config->GetPrevConfig()) == TStorageConfigMeta(accepted.GetPrevConfig()))) {
                    return false;
                }
                record.MutableProposedStorageConfig()->CopyFrom(*config);
                record.MutableAcceptedBallot()->CopyFrom(ballot);
            }
            record.MutablePromisedBallot()->CopyFrom(ballot);
            record.SetCommitPendingFingerprint(config->GetFingerprint());
            record.ClearRepairConfig();
            return true;
        }
        if (!sameAccepted) {
            const TStorageConfigMeta parent(config->GetPrevConfig());
            const bool advance = pending || (votingCluster && record.HasAcceptedBallot() && parent == TStorageConfigMeta(accepted));
            const auto& previous = advance ? accepted : base;
            if (config->GetGeneration() <= previous.GetGeneration() || parent != TStorageConfigMeta(previous)
                    || (!advance && sameRound)) {
                return false;
            }
            if (advance) {
                record.MutableCommittedStorageConfig()->Swap(record.MutableProposedStorageConfig());
                record.ClearCommitPendingFingerprint();
            }
            record.MutableProposedStorageConfig()->CopyFrom(*config);
        }
        // The Accept quorum may include a voter that missed Prepare.
        record.MutablePromisedBallot()->CopyFrom(ballot);
        record.MutableAcceptedBallot()->CopyFrom(ballot);
        record.ClearRepairConfig();
        return true;
    }

    bool ApplyConfigCheckpoint(NKikimrBlobStorage::TPDiskMetadataRecord& record,
            const NKikimrBlobStorage::TStorageConfig& config) {
        const auto& base = record.GetCommittedStorageConfig();
        if (!record.HasPromisedBallot() || !IsValidConfigBallotRecord(record) || !config.GetGeneration()
                || base.GetSelfAssemblyUUID() != config.GetSelfAssemblyUUID() || base.GetClusterUUID() != config.GetClusterUUID()
                || !TDistributedConfigKeeper::CheckFingerprint(config)) {
            return false;
        }
        if (config.GetGeneration() <= base.GetGeneration()) {
            return config.GetGeneration() < base.GetGeneration() || config.GetFingerprint() == base.GetFingerprint();
        }
        if (!CanAdvanceCheckpoint(config, base)) {
            return false;
        }
        if (record.HasAcceptedBallot() && !MatchesConfigOrParent(config, record.GetProposedStorageConfig())) {
            return false;
        }
        record.MutableCommittedStorageConfig()->CopyFrom(config);
        record.ClearRepairConfig();
        record.ClearAcceptedBallot();
        record.ClearProposedStorageConfig();
        record.ClearCommitPendingFingerprint();
        return true;
    }

    bool StageLegacyCheckpoint(NKikimrBlobStorage::TPDiskMetadataRecord& record,
            const NKikimrBlobStorage::TStorageConfig& config) {
        if (!config.GetGeneration() || !config.GetSelfManagementConfig().GetEnabled() || config.HasClusterState()
                || IsVotingConfig(config) || !TDistributedConfigKeeper::CheckFingerprint(config)) {
            return false;
        }
        const auto& base = record.GetCommittedStorageConfig();
        const auto& proposed = record.GetProposedStorageConfig();
        if (record.HasCommittedStorageConfig()) {
            const bool valid = HasConfigBallot(record) ? IsValidConfigBallotRecord(record)
                : TDistributedConfigKeeper::CheckFingerprint(base);
            if (!valid || base.GetSelfAssemblyUUID() != config.GetSelfAssemblyUUID() || base.GetClusterUUID() != config.GetClusterUUID()
                    || (!CanAdvanceCheckpoint(config, base) && TStorageConfigMeta(base) != TStorageConfigMeta(config))) {
                return false;
            }
            if (!record.GetCommitPendingFingerprint().empty() && TStorageConfigMeta(proposed) != TStorageConfigMeta(config)
                    && !CanAdvanceCheckpoint(config, proposed)) {
                return false;
            }
            if (proposed.GetGeneration() > config.GetGeneration()) {
                return false;
            }
            if (proposed.GetGeneration() == config.GetGeneration() && proposed.GetFingerprint() != config.GetFingerprint()
                    && (!record.HasAcceptedBallot() || TStorageConfigMeta(proposed.GetPrevConfig()) != TStorageConfigMeta(config.GetPrevConfig()))) {
                return false;
            }
        } else if (HasConfigBallot(record) || record.HasProposedStorageConfig() || !record.GetCommitPendingFingerprint().empty()) {
            return false;
        }
        record.MutableCommittedStorageConfig()->CopyFrom(config);
        record.ClearRepairConfig();
        record.ClearPromisedBallot();
        record.ClearAcceptedBallot();
        record.ClearProposedStorageConfig();
        record.ClearCommitPendingFingerprint();
        return true;
    }

    bool StageReplicaCheckpoint(NKikimrBlobStorage::TPDiskMetadataRecord& record,
            const NKikimrBlobStorage::TStorageConfig& config, ui32 nodeId, const TString& path) {
        if (!IsVotingConfig(config) || !TDistributedConfigKeeper::CheckFingerprint(config)) {
            return false;
        }
        const auto voters = GetConfigVoters(config);
        if (!voters.DisksSize() || std::ranges::any_of(voters.GetDisks(), [&](const auto& disk) {
                return disk.GetNodeId().GetNodeId() == nodeId && disk.GetPath() == path;
            })) {
            return false;
        }
        if (record.HasCommittedStorageConfig()) {
            const auto& base = record.GetCommittedStorageConfig();
            // A fresh decision can supersede a minority vote, but not a pending commit.
            const auto& decided = record.GetCommitPendingFingerprint().empty() ? base : record.GetProposedStorageConfig();
            if (!IsVotingConfig(base) || !record.HasPromisedBallot() || !record.HasAcceptedBallot()
                    || !IsValidConfigBallotRecord(record) || !CanAdvanceCheckpoint(config, decided)
                    || base.GetSelfAssemblyUUID() != config.GetSelfAssemblyUUID() || base.GetClusterUUID() != config.GetClusterUUID()) {
                return false;
            }
        } else if (HasConfigBallot(record) || record.HasProposedStorageConfig()) {
            return false;
        }
        record.MutableCommittedStorageConfig()->CopyFrom(config);
        record.ClearRepairConfig();
        record.ClearAcceptedBallot();
        record.ClearProposedStorageConfig();
        record.ClearCommitPendingFingerprint();
        return true;
    }

    bool TDistributedConfigKeeper::TPersistQueueItem::CanBeReplacedBy(const TPersistQueueItem& next) const {
        if (Cookie || next.Cookie || MayConfirmAccept) {
            return false;
        }
        const auto& current = Metadata->GetCommittedStorageConfig();
        const auto& latest = next.Metadata->GetCommittedStorageConfig();
        if (latest.GetGeneration() <= current.GetGeneration() && TStorageConfigMeta(current) != TStorageConfigMeta(latest)) {
            return false;
        }
        if (Metadata->HasAcceptedBallot()) {
            const auto& accepted = Metadata->GetProposedStorageConfig();
            if (MatchesConfigOrParent(current, accepted) && !MatchesConfigOrParent(latest, accepted)) {
                return false;
            }
        }
        return true;
    }

    void TDistributedConfigKeeper::StartPersistWrite(const TString& path) {
        const auto& item = PersistQ.at(path).front();
        PathsToRetry.erase(path);
        auto request = std::make_unique<TEvNodeWardenWriteMetadata>(path, item.Metadata, !item.Cookie);
        WriteConfig(std::move(request), item.Cookie);
    }

    ui64 TDistributedConfigKeeper::PersistConfig(TPersistCallback callback, const std::vector<TString>& drives) {
        YDB_LOG_DEBUG("PersistConfig",
            {"marker", "NWDC35"},
            {"metadataByPath", MetadataByPath});

        ui64 cookie = 0;
        TPersistOperation *operation = nullptr;
        if (callback) {
            cookie = NextPersistCookie++;
            Y_ABORT_UNLESS(cookie);
            operation = &PersistOperations[cookie];
            operation->Callback = std::move(callback);
        }

        const THashSet<TString> paths(drives.begin(), drives.end());
        for (const TString& path : paths) {
            // Quorum recovery can repair unread drives, but must leave another cluster's metadata intact.
            if (ForeignConfigPaths.contains(path)) {
                continue;
            }
            if (const auto it = MetadataByPath.find(path); it != MetadataByPath.end()) {
                auto& metadata = it->second;
                if (cookie && HasConfigBallot(metadata)) {
                    continue;
                }
                const auto& proposed = metadata.GetProposedStorageConfig();
                if (!metadata.GetCommitPendingFingerprint().empty()
                    && (metadata.GetCommitPendingFingerprint() != proposed.GetFingerprint()
                        || metadata.GetCommittedStorageConfig().GetGeneration() >= proposed.GetGeneration())) {
                    metadata.ClearCommitPendingFingerprint();
                }
                auto& queue = PersistQ[path];
                if (cookie && !queue.empty() && queue.front().Retrying) {
                    continue;
                }
                auto snapshot = std::make_shared<NKikimrBlobStorage::TPDiskMetadataRecord>(metadata);
                if (RecoveredLegacyBase && !HasConfigBallot(metadata) && metadata.HasProposedStorageConfig()
                        && metadata.GetCommittedStorageConfig().GetGeneration() < RecoveredLegacyBase->GetGeneration()
                        && TStorageConfigMeta(proposed.GetPrevConfig()) == TStorageConfigMeta(*RecoveredLegacyBase)) {
                    snapshot->MutableCommittedStorageConfig()->CopyFrom(*RecoveredLegacyBase);
                }
                TPersistQueueItem item{.Metadata = std::move(snapshot), .Cookie = cookie};
                const auto pending = PendingAcceptParents.find(path);
                item.MayConfirmAccept = !cookie && pending != PendingAcceptParents.end()
                    && metadata.GetCommittedStorageConfig().GetGeneration() > pending->second;
                while (queue.size() > 1 && queue.back().CanBeReplacedBy(item)) {
                    queue.pop_back();
                }
                queue.push_back(std::move(item));
                if (operation) {
                    ++operation->RepliesPending;
                }
                if (queue.size() == 1) {
                    StartPersistWrite(path);
                }
            } else {
                Y_DEBUG_ABORT();
            }
        }

        if (operation && !operation->RepliesPending) {
            // Preserve asynchronous completion even when this proposal has no local drives.
            Send(SelfId(), new TEvPrivate::TEvStorageConfigStored, 0, cookie);
        }
        return cookie;
    }

    void TDistributedConfigKeeper::CancelPersistConfig(ui64 cookie) {
        const auto it = PersistOperations.find(cookie);
        if (it == PersistOperations.end()) {
            return;
        }
        TPersistCallback callback = std::move(it->second.Callback);
        PersistOperations.erase(it);

        for (auto& [path, queue] : PersistQ) {
            const auto firstPending = std::next(queue.begin());
            queue.erase(std::remove_if(firstPending, queue.end(), [cookie](const auto& item) {
                return item.Cookie == cookie;
            }), queue.end());

            for (size_t index = 1; index + 1 < queue.size(); ) {
                if (queue[index].CanBeReplacedBy(queue[index + 1])) {
                    queue.erase(queue.begin() + index);
                    if (index > 1) {
                        --index;
                    }
                } else {
                    ++index;
                }
            }
        }

        TEvPrivate::TEvStorageConfigStored result;
        result.Complete = true;
        callback(result);
    }

    class TDistributedConfigKeeper::TConfigRepairActor : public TActorBootstrapped<TConfigRepairActor> {
        TDistributedConfigKeeper *const Keeper;
        const std::weak_ptr<TLifetimeToken> Lifetime;
        const TString Path;

        void Submit() {
            if (Lifetime.expired() || Keeper->Halted) {
                return PassAway();
            }
            const auto it = Keeper->MetadataByPath.find(Path);
            if (it == Keeper->MetadataByPath.end() || !it->second.HasRepairConfig()) {
                return PassAway();
            }
            const auto& repair = it->second.GetRepairConfig();
            if (!Keeper->UsesConfigBallot(*Keeper->StorageConfig)
                    || TStorageConfigMeta(repair.GetPrevConfig()) != TStorageConfigMeta(*Keeper->StorageConfig)) {
                return PassAway();
            }
            if (!Keeper->PartOfNodeQuorum()) {
                return Retry();
            }
            auto request = std::make_unique<TEvNodeConfigInvokeOnRoot>();
            *request->Record.MutableRepairConfig()->MutableConfig() = repair;
            Send(Keeper->SelfId(), request.release());
        }

        void Retry() {
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup);
        }

        void Handle(TEvNodeConfigInvokeOnRootResult::TPtr ev) {
            using TResult = NKikimrBlobStorage::TEvNodeConfigInvokeOnRootResult;
            const auto& result = ev->Get()->Record;
            if (result.GetStatus() == TResult::RACE || result.GetStatus() == TResult::NO_QUORUM) {
                return Retry();
            }
            if (result.GetStatus() != TResult::OK) {
                YDB_LOG_ERROR("Storage config repair rejected", {"path", Path}, {"reason", result.GetErrorReason()});
            }
            PassAway();
        }

        STRICT_STFUNC(StateFunc,
            hFunc(TEvNodeConfigInvokeOnRootResult, Handle);
            cFunc(TEvents::TSystem::Wakeup, Submit);
        )

    public:
        TConfigRepairActor(TDistributedConfigKeeper *keeper, const TString& path)
            : Keeper(keeper)
            , Lifetime(keeper->LifetimeToken)
            , Path(path)
        {}

        void Bootstrap() {
            Become(&TThis::StateFunc);
            Submit();
        }
    };

    void TDistributedConfigKeeper::Handle(TEvPrivate::TEvStorageConfigStored::TPtr ev) {
        ui32 numOk = 0;
        ui32 numError = 0;
        TDuration passed;
        for (auto& result : ev->Get()->StatusPerPath) {
            const auto& path = result.Path;
            ++(result.Ok ? numOk : numError);
            const auto it = PersistQ.find(path);
            Y_ABORT_UNLESS(it != PersistQ.end());
            auto& queue = it->second;
            Y_ABORT_UNLESS(!queue.empty() && queue.front().Cookie == ev->Cookie);
            passed = Max(passed, TDuration::Seconds(queue.front().Timer.Passed()));
            const auto& metadata = *queue.front().Metadata;
            const bool confirmsVote = queue.front().Retrying || queue.front().MayConfirmAccept || (metadata.HasAcceptedBallot() &&
                MatchesConfigOrParent(metadata.GetCommittedStorageConfig(), metadata.GetProposedStorageConfig()));
            if (!ev->Cookie && !result.Ok && !result.Rejected && (result.CheckpointRetry == ECheckpointRetry::RetryAccepted ||
                    (result.CheckpointRetry == ECheckpointRetry::Uncertain && confirmsVote))) {
                queue.front().Retrying = true;
                std::erase_if(queue, [&](const TPersistQueueItem& item) {
                    if (!item.Cookie) {
                        return false;
                    }
                    auto& operation = PersistOperations.at(item.Cookie);
                    Y_ABORT_UNLESS(operation.RepliesPending);
                    if (!--operation.RepliesPending) {
                        Send(SelfId(), new TEvPrivate::TEvStorageConfigStored, 0, item.Cookie);
                    }
                    return true;
                });
                PathsToRetry.insert(path);
                continue;
            }
            queue.pop_front();
            if (!queue.empty()) {
                StartPersistWrite(path);
            } else {
                PersistQ.erase(it);
                if (result.Ok || (!ev->Cookie && (result.Rejected || result.CheckpointRetry == ECheckpointRetry::Superseded))) {
                    PathsToRetry.erase(path);
                } else {
                    PathsToRetry.insert(path);
                }
                if (result.Ok && result.Checkpoint) {
                    auto disk = MetadataByPath.find(path);
                    if (disk != MetadataByPath.end() && TStorageConfigMeta(disk->second.GetCommittedStorageConfig())
                            == TStorageConfigMeta(result.Checkpoint->GetCommittedStorageConfig())) {
                        const bool foundRepair = result.Checkpoint->HasRepairConfig() && !disk->second.HasRepairConfig();
                        disk->second = std::move(*result.Checkpoint);
                        if (foundRepair) {
                            RegisterWithSameMailbox(new TConfigRepairActor(this, path));
                        }
                    }
                }
            }
        }

        YDB_LOG_DEBUG("TEvStorageConfigStored",
            {"marker", "NWDC36"},
            {"numOk", numOk},
            {"numError", numError},
            {"passed", passed});

        TPersistCallback callback;
        if (const auto it = PersistOperations.find(ev->Cookie); it != PersistOperations.end()) {
            auto& operation = it->second;
            Y_ABORT_UNLESS(operation.RepliesPending >= ev->Get()->StatusPerPath.size());
            operation.RepliesPending -= ev->Get()->StatusPerPath.size();
            ev->Get()->Complete = !operation.RepliesPending;
            if (ev->Get()->Complete) {
                callback = std::move(operation.Callback);
                PersistOperations.erase(it);
            } else {
                callback = operation.Callback;
            }
        }

        if (!PathsToRetry.empty() && !PersistRetryScheduled) {
            PersistRetryScheduled = true;
            TActivationContext::Schedule(TDuration::Seconds(1), new IEventHandle(TEvPrivate::EvRetryPersistConfig,
                0, SelfId(), {}, nullptr, 0));
        }

        if (callback) {
            callback(*ev->Get());
        }
    }

    void TDistributedConfigKeeper::HandleRetryPersistConfig() {
        PersistRetryScheduled = false;
        std::vector<TString> drives;
        for (const TString& path : std::exchange(PathsToRetry, {})) {
            if (PersistQ.contains(path)) {
                StartPersistWrite(path);
            } else {
                drives.push_back(path);
            }
        }
        if (!drives.empty()) {
            PersistConfig({}, drives);
        }
    }

    void TDistributedConfigKeeper::Handle(TEvPrivate::TEvStorageConfigLoaded::TPtr ev) {
        auto& msg = *ev->Get();

        for (const auto& [path, guid] : msg.NoMetadata) {
            ForeignConfigPaths.erase(path);
        }
        const auto& clusterUUID = BaseConfig->GetClusterUUID();
        std::erase_if(msg.MetadataPerPath, [&](const auto& item) {
            const auto& [path, record, guid] = item;
            const auto& committed = record.GetCommittedStorageConfig();
            const auto& proposed = record.GetProposedStorageConfig();
            if ((record.HasCommittedStorageConfig() && committed.GetClusterUUID() != clusterUUID)
                    || (HasLegacyProposal(record) && proposed.GetClusterUUID() != clusterUUID)) {
                if (ForeignConfigPaths.insert(path).second) {
                    YDB_LOG_ERROR("Cluster UUID mismatch in storage config metadata",
                        {"marker", "NWDC96"},
                        {"path", path},
                        {"expectedClusterUUID", clusterUUID},
                        {"committedClusterUUID", committed.GetClusterUUID()},
                        {"proposedClusterUUID", proposed.GetClusterUUID()});
                }
                msg.Errors.push_back(path);
                return true;
            }
            ForeignConfigPaths.erase(path);
            return false;
        });

        YDB_LOG_DEBUG("TEvStorageConfigLoaded",
            {"marker", "NWDC32"},
            {"cookie", ev->Cookie},
            {"numItemsRead", msg.MetadataPerPath.size()});

        // the node refuses the beats of the roots of the configs older than the ones found before it reports them, and
        // even when the records of the drives get dropped at start (see distconf_lease.cpp)
        for (const auto& item : msg.MetadataPerPath) {
            const auto& m = std::get<1>(item);
            LoadedConfigGeneration = Max(LoadedConfigGeneration, m.GetCommittedStorageConfig().GetGeneration(),
                m.GetProposedStorageConfig().GetGeneration());
        }

        if (ev->Cookie) {
            if (const auto it = ScatterTasks.find(ev->Cookie); it != ScatterTasks.end()
                    && !it->second.LocalContributionExpired) {
                TScatterTask& task = it->second;
                if (msg.Complete) {
                    task.ConfigReaderActor = {};
                }

                THashMap<TStorageConfigMeta, TEvGather::TCollectConfigs::TPersistentConfig*> committed;
                THashMap<TStorageConfigMeta, TEvGather::TCollectConfigs::TPersistentConfig*> proposed;

                auto *res = task.Response.MutableCollectConfigs();
                for (auto& item : *res->MutableCommittedConfigs()) {
                    committed.emplace(item.GetConfig(), &item);
                }
                for (auto& item : *res->MutableProposedConfigs()) {
                    proposed.emplace(item.GetConfig(), &item);
                }

                for (const auto& [path, m, guid] : msg.MetadataPerPath) {
                    if (IsVotingExit(m.GetCommittedStorageConfig()) && (HasConfigBallot(m) || !m.GetCommitPendingFingerprint().empty())) {
                        auto *disk = res->AddErrors();
                        SelfNode.Serialize(disk->MutableNodeId());
                        disk->SetPath(path);
                        continue;
                    }
                    if (task.Request.HasVotingLayout() && (!SelfManagementEnabled || !LocalCommittedStorageConfig
                            || !UsesConfigBallot(*LocalCommittedStorageConfig) || !IsValidConfigBallotRecord(m)
                            || m.HasAcceptedBallot())) {
                        continue; // the spare cannot accept a transfer yet
                    }
                    auto addConfig = [&, path = path, guid = guid](const auto& config, auto func, auto& set) {
                        auto& ptr = set[config];
                        if (!ptr) {
                            ptr = (res->*func)();
                            ptr->MutableConfig()->CopyFrom(config);
                        }
                        auto *disk = ptr->AddDisks();
                        SelfNode.Serialize(disk->MutableNodeId());
                        disk->SetPath(path);
                        if (guid) {
                            disk->SetGuid(*guid);
                        }
                        return ptr;
                    };

                    if (m.HasCommittedStorageConfig()) {
                        addConfig(m.GetCommittedStorageConfig(), &TEvGather::TCollectConfigs::AddCommittedConfigs, committed);
                    }
                    if (HasLegacyProposal(m)) {
                        const auto& config = m.GetProposedStorageConfig();
                        auto *item = addConfig(config, &TEvGather::TCollectConfigs::AddProposedConfigs, proposed);
                        if (!m.GetCommitPendingFingerprint().empty() && m.GetCommitPendingFingerprint() == config.GetFingerprint()) {
                            item->SetCommitPending(true);
                        }
                    }
                }

                for (const auto& [path, guid] : msg.NoMetadata) {
                    auto *disk = res->AddNoMetadata();
                    SelfNode.Serialize(disk->MutableNodeId());
                    disk->SetPath(path);
                    if (guid) {
                        disk->SetGuid(*guid);
                    }
                }

                for (const auto& path : msg.Errors) {
                    auto *disk = res->AddErrors();
                    SelfNode.Serialize(disk->MutableNodeId());
                    disk->SetPath(path);
                }

                if (msg.Complete) {
                    FinishAsyncOperation(it->first);
                }
            }
        } else {
            std::vector<TString> drivesToRead = PrevDrivesToRead;
            auto processDrive = [&](const auto& /*node*/, const auto& drive) {
                drivesToRead.push_back(drive.GetPath());
            };

            // An empty record means a successful read of an empty disk. Keep it
            // distinct from a failed read, whose existing metadata is still unknown.
            for (const auto& [path, guid] : msg.NoMetadata) {
                MetadataByPath.try_emplace(path);
            }

            for (const auto& [path, m, guid] : msg.MetadataPerPath) {
                MetadataByPath[path] = m;

                if (m.HasCommittedStorageConfig()) {
                    const auto& config = m.GetCommittedStorageConfig();
                    if (!LocalCommittedStorageConfig || LocalCommittedStorageConfig->GetGeneration() < config.GetGeneration()) {
                        LocalCommittedStorageConfig = std::make_shared<NKikimrBlobStorage::TStorageConfig>(config);
                    }
                    EnumerateConfigDrives(config, SelfId().NodeId(), processDrive);
                }

                if (HasLegacyProposal(m)) {
                    const auto& proposed = m.GetProposedStorageConfig();
                    EnumerateConfigDrives(proposed, SelfId().NodeId(), processDrive);
                }
            }

            std::ranges::sort(drivesToRead);
            const auto [begin, end] = std::ranges::unique(drivesToRead);
            drivesToRead.erase(begin, end);

            std::vector<TString> newDrivesToRead;
            std::ranges::set_difference(drivesToRead, PrevDrivesToRead, std::back_inserter(newDrivesToRead));

            // read if got something new
            if (!newDrivesToRead.empty()) {
                ReadConfig(newDrivesToRead);
                PrevDrivesToRead = std::move(drivesToRead);
            } else {
                // apply locally committed storage configuration if any, or else apply startup YAML config
                if (!ApplyStorageConfig(*(LocalCommittedStorageConfig ?: BaseConfig))) {
                    return PassAway();
                }
                for (const auto& [path, record] : MetadataByPath) {
                    ObservePendingCommit(record);
                    if (record.HasRepairConfig() && UsesConfigBallot(*StorageConfig)) {
                        RegisterWithSameMailbox(new TConfigRepairActor(this, path));
                    }
                }

                if (LocalCommittedStorageConfig) { // write back committed configuration to all drives that do not have it
                    std::vector<TString> drivesToWrite = GetDrives(*LocalCommittedStorageConfig);

                    // filter out excessive metadata records
                    for (auto it = MetadataByPath.begin(); it != MetadataByPath.end(); ) {
                        if (std::ranges::binary_search(drivesToWrite, it->first)) {
                            ++it;
                        } else {
                            MetadataByPath.erase(it++);
                        }
                    }

                    // remove drives that have the relevant configuration record
                    const auto [begin, end] = std::ranges::remove_if(drivesToWrite, [&](const TString& path) {
                        const auto it = MetadataByPath.find(path);
                        if (it == MetadataByPath.end()) {
                            // Do not overwrite unread metadata using a local commit:
                            // this drive may contain a newer generation. Let bootstrap
                            // finish so cluster quorum recovery can resolve the config.
                            return true;
                        }
                        const NKikimrBlobStorage::TPDiskMetadataRecord& m = it->second;
                        if (!m.HasCommittedStorageConfig()) {
                            return false; // we have to update this drive
                        } else if (const auto& config = m.GetCommittedStorageConfig();
                                config.GetGeneration() < LocalCommittedStorageConfig->GetGeneration()) {
                            return false; // this too
                        } else if (config.GetGeneration() == LocalCommittedStorageConfig->GetGeneration()) {
                            Y_ABORT_UNLESS(config.GetFingerprint() == LocalCommittedStorageConfig->GetFingerprint());
                            return true; // this drive contains relevant record
                        }
                        Y_ABORT(); // impossible case
                    });
                    drivesToWrite.erase(begin, end);

                    for (const TString& path : drivesToWrite) {
                        auto& metadata = MetadataByPath[path];
                        metadata.MutableCommittedStorageConfig()->CopyFrom(*LocalCommittedStorageConfig);
                        metadata.ClearRepairConfig();
                    }

                    if (!drivesToWrite.empty()) {
                        PersistConfig({}, drivesToWrite);
                    }
                } else {
                    // no local commit -- drop all metadata records
                    MetadataByPath.clear();
                }

                Y_ABORT_UNLESS(DirectBoundNodes.empty()); // ensure we don't have to spread this config
                StorageConfigLoaded = true;
            }
        }
    }

    std::vector<TString> TDistributedConfigKeeper::GetDrives(const NKikimrBlobStorage::TStorageConfig& config) const {
        std::vector<TString> drives;
        if (BaseConfig->GetSelfManagementConfig().GetEnabled()) {
            auto callback = [&](const auto& /*node*/, const auto& drive) { drives.push_back(drive.GetPath()); };
            EnumerateConfigDrives(config, SelfId().NodeId(), callback);
            std::ranges::sort(drives);
            const auto [begin, end] = std::ranges::unique(drives);
            drives.erase(begin, end);
        }
        return drives;
    }

} // NKikimr::NStorage
