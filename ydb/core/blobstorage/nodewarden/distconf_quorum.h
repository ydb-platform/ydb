#pragma once

#include "distconf.h"

namespace NKikimr::NStorage {

    bool HasNodeQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TNodeIdentifier> successful,
        TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, TStringStream *out,
        bool allowConfigQuorum = false);

    using TSuccessfulDisk = std::tuple<TNodeIdentifier, TString, std::optional<ui64>>;

    // Drives the disk quorum of the config counts: those of the nodes in the piles requiring config quorum (or in the
    // single pile given), by pile and datacenter. The quorum of the pile is a strict majority of its datacenters, each
    // having a strict majority of its drives confirmed.
    class TDiskQuorumLayout {
    public:
        using TCounts = std::vector<ui32>; // drives confirmed, by cell

        TDiskQuorumLayout(const NKikimrBlobStorage::TStorageConfig& config, TBridgePileId singleBridgePileId,
            const TNodeWardenConfig& nwConfig);

        TCounts MakeCounts() const;
        // counts every drive of the node, which is to be counted once
        void AddNode(ui32 nodeId, TCounts& counts) const;
        // counts the drive, unless it is in counted already
        void AddDrive(const TNodeIdentifier& node, const TString& path, THashSet<std::tuple<ui32, TString>>& counted,
            TCounts& counts) const;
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

    // Require disk and storage quorum for the proposal and storage quorum for the supplied previous layout.
    bool HasConfigQuorum(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
        TBridgePileId singleBridgePileId, const TNodeWardenConfig& nwConfig, const NKikimrBlobStorage::TStorageConfig *prev = nullptr,
        TStringStream *out = nullptr);

    // Whether the drives make the disk quorum of the config in some pile requiring config quorum.
    bool HasDiskQuorumInAnyPile(const NKikimrBlobStorage::TStorageConfig& config, std::span<TSuccessfulDisk> successful,
        const TNodeWardenConfig& nwConfig);

} // NKikimr::NStorage
