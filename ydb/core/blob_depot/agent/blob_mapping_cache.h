#pragma once

#include "defs.h"
#include "agent_impl.h"

namespace NKikimr::NBlobDepot {

    class TBlobDepotAgent::TBlobMappingCache
        : public TRequestSender
        , public std::enable_shared_from_this<TBlobMappingCache>
    {
        struct TCachedKeyItem : TIntrusiveListItem<TCachedKeyItem> {
            TStringBuf Key; // key buffer (view of key part of the Cache set)
            TResolvedValue Value; // recently resolved value, if any
            ui64 RouteRevision = 0;
            bool OrdinaryResolvePending = false;
            bool MustRestoreFirstResolvePending = false;
            THashMap<ui64, bool> PendingQueries; // a set of queries waiting for this blob

            bool& ResolvePending(bool mustRestoreFirst) {
                return mustRestoreFirst ? MustRestoreFirstResolvePending : OrdinaryResolvePending;
            }

            void FinishResolve(bool mustRestoreFirst) {
                bool& pending = ResolvePending(mustRestoreFirst);
                Y_ABORT_UNLESS(pending);
                pending = false;
            }
        };

        THashMap<TString, TCachedKeyItem> Cache;
        TIntrusiveList<TCachedKeyItem> Queue; // only idle entries can be evicted
        ui64 RouteRevision = 0;

        TCachedKeyItem& GetOrCreate(const TString& key);
        void CheckRouteRevision(TCachedKeyItem& entry);
        void UpdateQueue(TCachedKeyItem& entry);

    public:
        TBlobMappingCache(TBlobDepotAgent& agent)
            : TRequestSender(agent)
        {}

        void HandleResolveResult(ui64 tag, const NKikimrBlobDepot::TEvResolveResult& msg, TRequestContext::TPtr context);
        const TResolvedValue *ResolveKey(TString key, TQuery *query, TRequestContext::TPtr context, bool mustRestoreFirst,
            NKikimrBlobStorage::TDataKind::E dataKind);
        void RefreshAfterMissing(const TString& key, const TResolvedValue& stale, const TResolvedValue& current);
        void InvalidateS3Mappings() { ++RouteRevision; }
        void TrimTo(size_t maxKeys);

    private:
        void ProcessResponse(ui64 tag, TRequestContext::TPtr /*context*/, TResponse response) override;
    };

} // NKikimr::NBlobDepot
