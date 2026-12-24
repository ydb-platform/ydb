#pragma once

#include "defs.h"
#include "blob_depot_tablet.h"

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TBlocksManager {
        // wait duration before issuing blocks via storage
        static constexpr TDuration AgentsWaitTime = TDuration::Seconds(1);

        // TTL for block lease
        static constexpr TDuration BlockLeaseTime = TDuration::Seconds(60);

        struct TBlock {
            struct TPerAgentInfo {
                TMonotonic ExpirationTimestamp = TMonotonic::Zero();
            };

            ui32 BlockedGeneration = 0;
            ui64 IssuerGuid = 0;
            ui32 Version = 0;
            THashMap<ui32, TPerAgentInfo> PerAgentInfo;

            bool CanSetNewBlock(ui32 blockedGeneration, ui64 issuerGuid) const {
                return BlockedGeneration < blockedGeneration || (BlockedGeneration == blockedGeneration &&
                    (IssuerGuid == issuerGuid && IssuerGuid && issuerGuid));
            }
        };

        TBlobDepot* const Self;
        THashMap<ui64, TBlock> Blocks;
        // Physical assimilate exposes storage-info versions as blocks keyed by the complemented tablet ID.
        std::map<ui64, ui32> BridgeBlocks;
        friend class TBlobDepot;
        friend class TRecommissioner;
        void IndexBridgeBlock(ui64 tabletId, const TBlock& block);

        // tablets whose data still has to be dropped after a complete deletion has been seen; the
        // set is drained by TTxDeleteTabletData once the data is loaded
        THashSet<ui64> TabletsToDelete;
        bool DeleteTabletDataInFlight = false;

    private:
        struct TBlockRequest {
            ui64 TabletId;
            ui32 BlockedGeneration;
            ui32 NodeId;
            ui64 IssuerGuid;
            std::optional<ui32> Version;
            bool SkipBridgeAccountingForSubrequests;
        };

        class TTxUpdateBlock;
        class TTxQueryBlocks;
        class TTxDeleteTabletData;
        class TBlockProcessorActor;

        void OnTabletDeleted(ui64 tabletId);
        void ProcessTabletsToDelete();
        void OnBlockCommitted(const TBlockRequest& request, std::unique_ptr<IEventHandle> response);

    public:
        TBlocksManager(TBlobDepot *self)
            : Self(self)
        {}

        void AddBlockOnLoad(ui64 tabletId, ui32 blockedGeneration, ui64 issuerGuid, ui32 version);
        void AddBlockOnDecommit(const TEvBlobStorage::TEvAssimilateResult::TBlock& block, NTabletFlatExecutor::TTransactionContext& txc);
        void Handle(TEvBlobDepot::TEvBlock::TPtr ev);
        void Handle(TEvBlobDepot::TEvQueryBlocks::TPtr ev);
        void OnDataLoaded();

        bool CheckBlock(ui64 tabletId, ui32 generation) const;

        // Decommission can deliver the permanent block after the source VDisks have dropped the barriers.
        bool IsTabletDeleted(ui64 tabletId) const {
            const auto it = Blocks.find(tabletId);
            return it != Blocks.end() && IsCompleteTabletDeletionBlock(it->second.BlockedGeneration);
        }

        template<typename TCallback>
        void Enumerate(TCallback&& callback) const {
            for (const auto& [tabletId, block] : Blocks) {
                callback(tabletId, block.BlockedGeneration);
            }
        }
    };

} // NKikimr::NBlobDepot
