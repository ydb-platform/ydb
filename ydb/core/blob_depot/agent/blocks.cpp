#include "blocks.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    void TBlobDepotAgent::TBlocksManager::RefreshBlock(ui64 tabletId, TBlock& block) {
        NKikimrBlobDepot::TEvQueryBlocks queryBlocks;
        queryBlocks.AddTabletIds(tabletId);
        Y_DEBUG_ABORT_UNLESS(!block.RefreshId && block.ConfirmationsInFlight.Empty());
        block.ConfirmationsInFlight.Append(block.PendingConfirmations);
        block.RefreshId = Agent.Issue(std::move(queryBlocks), this, std::make_shared<TQueryBlockContext>(
            TActivationContext::Monotonic(), tabletId));
    }

    void TBlobDepotAgent::TBlocksManager::DropRefresh(TBlock& block) {
        Agent.DropTabletRequest(std::exchange(block.RefreshId, 0));
        block.PendingConfirmations.Append(block.ConfirmationsInFlight);
    }

    void TBlobDepotAgent::TBlocksManager::IssuePendingConfirmations(ui64 tabletId, TBlock& block) {
        if (!block.RefreshId && !block.PendingConfirmations.Empty()) {
            RefreshBlock(tabletId, block);
        }
    }

    void TBlobDepotAgent::TBlocksManager::ConfirmBlock(ui64 tabletId, TQuery *query) {
        auto& block = Blocks[tabletId];
        block.PendingConfirmations.PushBack(query);
        IssuePendingConfirmations(tabletId, block);
    }

    void TBlobDepotAgent::TBlocksManager::OnConnect() {
        for (auto& [tabletId, block] : Blocks) {
            IssuePendingConfirmations(tabletId, block);
        }
    }

    void TBlobDepotAgent::TBlocksManager::RevokeLeases() {
        for (auto& [tabletId, block] : Blocks) {
            block.ExpirationTimestamp = TMonotonic::Zero();
            if (block.RefreshId) {
                // A late reply must not renew a revoked lease. Keep waiters on the replacement query.
                DropRefresh(block);
                if (!block.PendingBlockChecks.Empty() || !block.PendingConfirmations.Empty()) {
                    RefreshBlock(tabletId, block);
                }
            }
        }
    }

    NKikimrProto::EReplyStatus TBlobDepotAgent::TBlocksManager::CheckBlockForTablet(ui64 tabletId, ui32 generation,
            TQuery *query) {
        NKikimrProto::EReplyStatus status = NKikimrProto::UNKNOWN;
        auto& block = Blocks[tabletId];
        const TMonotonic now = TActivationContext::Monotonic();
        if (generation <= block.BlockedGeneration) {
            status = NKikimrProto::BLOCKED;
        } else if (now < block.ExpirationTimestamp) {
            status = NKikimrProto::OK;
        }
        bool refreshQueried = false;
        if (status != NKikimrProto::BLOCKED && now + block.TimeToLive / 2 >= block.ExpirationTimestamp && !block.RefreshId) {
            RefreshBlock(tabletId, block);
            refreshQueried = true;
        }
        if (status == NKikimrProto::UNKNOWN) {
            block.PendingBlockChecks.PushBack(query);
        }
        YDB_LOG_DEBUG("CheckBlockForTablet",
            {"marker", "BDA01"},
            {"agentId", Agent.LogId},
            {"queryId", query->GetQueryId()},
            {"tabletId", tabletId},
            {"generation", generation},
            {"status", status},
            {"now", now},
            {"expirationTimestamp", block.ExpirationTimestamp},
            {"refreshQueried", refreshQueried},
            {"refreshId", block.RefreshId});
        return status;
    }

    void TBlobDepotAgent::TBlocksManager::ProcessResponse(ui64 /*id*/, TRequestContext::TPtr context, TResponse response) {
        if (auto *p = std::get_if<TEvBlobDepot::TEvQueryBlocksResult*>(&response)) {
            Handle(std::move(context), (*p)->Record);
        } else if (std::holds_alternative<TTabletDisconnected>(response)) {
            auto& queryBlockContext = context->Obtain<TQueryBlockContext>();
            auto& block = Blocks[queryBlockContext.TabletId];
            YDB_LOG_DEBUG("TBlocksManager::TTabletDisconnected",
                {"marker", "BDA36"},
                {"agentId", Agent.LogId},
                {"tabletId", queryBlockContext.TabletId},
                {"refreshId", block.RefreshId});
            block.RefreshId = 0;
            block.PendingConfirmations.Append(block.ConfirmationsInFlight);
            // Failing a leadership confirmation here would restart the user tablet along with BlobDepot. Wait for the
            // reconnect as long as the requests that arrive while BlobDepot is unavailable.
            const TMonotonic deadline = TActivationContext::Monotonic() + EventExpirationTime;
            block.PendingConfirmations.ForEach([&](TQuery *query) { query->LimitDeadline(deadline); });
            IssueOnUpdateBlock(block);
        } else {
            Y_ABORT("unexpected response type");
        }
    }

    void TBlobDepotAgent::TBlocksManager::Handle(TRequestContext::TPtr context, NKikimrBlobDepot::TEvQueryBlocksResult& msg) {
        auto& queryBlockContext = context->Obtain<TQueryBlockContext>();
        YDB_LOG_DEBUG("TEvQueryBlocksResult",
            {"marker", "BDA02"},
            {"agentId", Agent.LogId},
            {"msg", msg},
            {"tabletId", queryBlockContext.TabletId});
        auto& block = Blocks[queryBlockContext.TabletId];
        Y_ABORT_UNLESS(block.RefreshId);
        Y_ABORT_UNLESS(msg.BlockedGenerationsSize() == 1);
        const ui32 newBlockedGeneration = msg.GetBlockedGenerations(0);
        Y_ABORT_UNLESS(block.BlockedGeneration <= newBlockedGeneration);
        block.BlockedGeneration = newBlockedGeneration;
        block.TimeToLive = TDuration::MilliSeconds(msg.GetTimeToLiveMs());
        block.ExpirationTimestamp = queryBlockContext.Timestamp + block.TimeToLive;
        block.RefreshId = 0;

        TIntrusiveList<TQuery, TPendingBlockChecks> confirmed;
        confirmed.Append(block.ConfirmationsInFlight);
        IssuePendingConfirmations(queryBlockContext.TabletId, block);
        IssueOnUpdateBlock(block);
        while (!confirmed.Empty()) {
            confirmed.PopFront()->OnBlockConfirmed(newBlockedGeneration);
        }
    }

    void TBlobDepotAgent::TBlocksManager::IssueOnUpdateBlock(TBlock& block) {
        TIntrusiveList<TQuery, TPendingBlockChecks> pendingBlockChecks;
        pendingBlockChecks.Append(block.PendingBlockChecks);
        pendingBlockChecks.ForEach([](TQuery *query) { query->OnUpdateBlock(); });
    }

    std::tuple<ui32, ui64> TBlobDepotAgent::TBlocksManager::GetBlockForTablet(ui64 tabletId) {
        if (const auto it = Blocks.find(tabletId); it != Blocks.end()) {
            const auto& record = it->second;
            return {record.BlockedGeneration, record.IssuerGuid};
        } else {
            return {0, 0};
        }
    }

    void TBlobDepotAgent::TBlocksManager::SetBlockForTablet(ui64 tabletId, ui32 blockedGeneration, TMonotonic timestamp, TDuration timeToLive) {
        auto& block = Blocks[tabletId];
        if (blockedGeneration < block.BlockedGeneration) {
            return; // a newer block notification overtook this response
        }
        block.BlockedGeneration = blockedGeneration;
        block.TimeToLive = timeToLive;
        block.ExpirationTimestamp = timestamp + timeToLive;
        if (block.RefreshId) {
            DropRefresh(block);
            IssuePendingConfirmations(tabletId, block);
        }
        IssueOnUpdateBlock(block);
    }

    void TBlobDepotAgent::TBlocksManager::OnBlockedTablets(const NProtoBuf::RepeatedPtrField<NKikimrBlobDepot::TEvPushNotify::TBlockedTablet>& tablets) {
        for (const auto& tablet : tablets) {
            if (const auto it = Blocks.find(tablet.GetTabletId()); it != Blocks.end()) {
                auto& block = it->second;
                YDB_LOG_DEBUG("OnBlockedTablets",
                    {"marker", "BDA37"},
                    {"agentId", Agent.LogId},
                    {"tabletId", it->first},
                    {"refreshId", block.RefreshId},
                    {"blockedGeneration", tablet.GetBlockedGeneration()},
                    {"issuerGuid", tablet.GetIssuerGuid()});
                block.BlockedGeneration = tablet.GetBlockedGeneration();
                block.IssuerGuid = tablet.GetIssuerGuid();
                block.ExpirationTimestamp = TMonotonic::Zero();
                if (block.RefreshId) {
                    DropRefresh(block);
                    IssuePendingConfirmations(it->first, block);
                }
                IssueOnUpdateBlock(block);
            }
        }
    }

} // NKikimr::NBlobDepot
