#pragma once

#include "distconf.h"

namespace NKikimr::NStorage {

    bool HasSameConfiguredDrives(const NKikimrBlobStorage::TStorageConfig& lhs, const NKikimrBlobStorage::TStorageConfig& rhs);
    using TConfigVoter = NKikimrBlobStorage::TEvNodeConfigGather::TCollectConfigs::TDiskIdentifier;
    bool SameConfigVoter(const TConfigVoter& lhs, const TConfigVoter& rhs);
    bool SameConfigVoters(const NKikimrBlobStorage::TConfigVoters& lhs, const NKikimrBlobStorage::TConfigVoters& rhs);
    // An explicit pile includes its voters even when disconnected.
    NKikimrBlobStorage::TConfigVoters GetConfigVoters(const NKikimrBlobStorage::TStorageConfig& config,
        TBridgePileId singleBridgePileId = {});
    NKikimrBlobStorage::TConfigVoters GetConfigVoters(const NKikimrBlobStorage::TStorageConfig& config,
        const THashSet<TBridgePileId>& excluded);
    NKikimrBlobStorage::TConfigVoters GetVotersInRetainedPiles(const NKikimrBlobStorage::TStorageConfig& config,
        const NKikimrBlobStorage::TStorageConfig& other);
    bool HasVoterMajority(const NKikimrBlobStorage::TConfigVoters& voters, std::span<const TSuccessfulDisk> disks,
        IOutputStream *out = nullptr);
    bool HasVoterMajority(const NKikimrBlobStorage::TConfigVoters& voters, const THashSet<ui32>& successfulNodes);
    bool HasCommitQuorum(const NKikimrBlobStorage::TStorageConfig& config, const NKikimrBlobStorage::TConfigVoters& voters,
        std::span<TSuccessfulDisk> disks, const TNodeWardenConfig& nwConfig, IOutputStream *out = nullptr,
        TBridgePileId singleBridgePileId = {});

    bool HasNodeQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TNodeIdentifier> successful,
        TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, TStringStream *out,
        bool allowConfigQuorum = false);

    // Each pile needs a majority of active DCs, each with a majority of its drives.
    class TDiskQuorumLayout {
    public:
        using TCounts = std::vector<ui32>; // drives confirmed, by cell

        TDiskQuorumLayout(const NKikimrBlobStorage::TStorageConfig& config, TBridgePileId singleBridgePileId,
            const TNodeWardenConfig& nwConfig);

        // each successfully persisted drive counts once
        TCounts MakeCounts(std::span<const TSuccessfulDisk> successful = {}) const;
        // counts every drive of the node, which is to be counted once
        void AddNode(ui32 nodeId, TCounts& counts) const;
        // the quorum in every pile of the layout, or in the one given
        bool HasQuorum(const TCounts& counts, std::optional<TBridgePileId> pile = std::nullopt,
            IOutputStream *out = nullptr, const char *name = "") const;
        const std::vector<TBridgePileId>& GetPiles() const { return Piles; }

    private:
        struct TCell {
            size_t PileIndex; // in Piles
            ui32 Drives = 0;
        };
        struct TNode {
            TNodeIdentifier Identifier;
            size_t CellIndex;
            THashSet<TString> Paths;
        };
        std::vector<TBridgePileId> Piles;
        std::vector<TCell> Cells;
        THashMap<ui32, TNode> Nodes;
        bool Error = false; // the config is inconsistent
    };

    bool HasDiskQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
        TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, IOutputStream *out, const char *name);

    // The previous layout requires storage quorum and, during DC failover, disk quorum too.
    bool HasConfigQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
        TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, const NKikimrBlobStorage::TStorageConfig *prev = nullptr,
        TStringStream *out = nullptr);

    // Whether the drives make the disk quorum of the config in some pile requiring config quorum.
    bool HasDiskQuorumInAnyPile(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
        const TNodeWardenConfig& nwConfig);

} // NKikimr::NStorage
