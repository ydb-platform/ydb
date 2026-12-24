#pragma once

#include "defs.h"
#include "agent_impl.h"

namespace NKikimr::NBlobDepot {

    class TBlobDepotAgent::TBlocksManager
        : public TRequestSender
    {
        struct TBlock {
            ui32 BlockedGeneration = 0;
            ui64 IssuerGuid = 0;
            TDuration TimeToLive;
            TMonotonic ExpirationTimestamp; // not valid after
            ui64 RefreshId = 0;
            TIntrusiveList<TQuery, TPendingBlockChecks> PendingBlockChecks;
            // Queries that need the value from the tablet. Only a refresh issued after a query has arrived can answer it.
            TIntrusiveList<TQuery, TPendingBlockChecks> PendingConfirmations;
            TIntrusiveList<TQuery, TPendingBlockChecks> ConfirmationsInFlight;
        };

        THashMap<ui64, TBlock> Blocks;

        void RefreshBlock(ui64 tabletId, TBlock& block);
        void DropRefresh(TBlock& block);
        void IssuePendingConfirmations(ui64 tabletId, TBlock& block);

    public:
        TBlocksManager(TBlobDepotAgent& agent)
            : TRequestSender(agent)
        {}

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////

        struct TQueryBlockContext : TRequestContext {
            TMonotonic Timestamp;
            ui64 TabletId;

            TQueryBlockContext(TMonotonic timestamp, ui64 tabletId)
                : Timestamp(timestamp)
                , TabletId(tabletId)
            {}
        };

        // The cached lease does not hold back a new block, so this check may only reject requests early: the tablet has
        // to check the block again when it executes them.
        NKikimrProto::EReplyStatus CheckBlockForTablet(ui64 tabletId, ui32 generation, TQuery *query);

        // Obtain the blocked generation from the tablet and pass it to TQuery::OnBlockConfirmed.
        void ConfirmBlock(ui64 tabletId, TQuery *query);

        void ProcessResponse(ui64 /*id*/, TRequestContext::TPtr context, TResponse response) override;
        void Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvQueryBlocksResult& msg);
        void IssueOnUpdateBlock(TBlock& block);
        std::tuple<ui32, ui64> GetBlockForTablet(ui64 tabletId);
        void SetBlockForTablet(ui64 tabletId, ui32 blockedGeneration, TMonotonic timestamp, TDuration timeToLive);
        void RevokeLeases();
        void OnConnect();
        void OnBlockedTablets(const NProtoBuf::RepeatedPtrField<NKikimrBlobDepot::TEvPushNotify::TBlockedTablet>& tablets);
    };

} // NKikimr::NBlobDepot
