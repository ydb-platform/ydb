#include "blob_mapping_cache.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    struct TResolveContext : TRequestContext {
        TString Key;
        bool MustRestoreFirst;

        TResolveContext(TString key, bool mustRestoreFirst)
            : Key(std::move(key))
            , MustRestoreFirst(mustRestoreFirst)
        {}
    };

    auto TBlobDepotAgent::TBlobMappingCache::GetOrCreate(const TString& key) -> TCachedKeyItem& {
        const auto [it, inserted] = Cache.try_emplace(key);
        if (inserted) {
            it->second.Key = it->first;
        }
        return it->second;
    }

    void TBlobDepotAgent::TBlobMappingCache::CheckRouteRevision(TCachedKeyItem& entry) {
        if (entry.RouteRevision != RouteRevision) {
            // Invalidate lazily so removing S3 does not scan the whole cache on the agent mailbox.
            if (AnyOf(entry.Value.Chain, [](const auto& link) { return link.S3Locator.has_value(); })) {
                entry.Value = {};
            }
            entry.RouteRevision = RouteRevision;
        }
    }

    void TBlobDepotAgent::TBlobMappingCache::HandleResolveResult(ui64 tag, const NKikimrBlobDepot::TEvResolveResult& msg,
            TRequestContext::TPtr context) {
        YDB_LOG_DEBUG("HandleResolveResult",
            {"marker", "BDA28"},
            {"agentId", Agent.LogId},
            {"cookie", tag},
            {"msg", msg});

        auto process = [&](const auto& item, bool nodata) {
            auto& entry = context ? Cache.at(item.GetKey()) : GetOrCreate(item.GetKey());
            if (context) {
                entry.FinishResolve(context->Obtain<TResolveContext>().MustRestoreFirst);
            }

            TKeyResolved result(&entry.Value);
            const bool failed = item.HasErrorReason() || item.GetValueChain().empty() || nodata;
            if (failed) {
                YDB_LOG_DEBUG("HandleResolveResult error",
                    {"marker", "BDA43"},
                    {"agentId", Agent.LogId},
                    {"item", item},
                    {"noData", nodata},
                    {"key", Agent.PrettyKey(item.GetKey())});

                entry.Value = {};
                result = nodata ? TKeyResolved(nullptr) : TKeyResolved(TKeyResolved::ResolutionError,
                    item.HasErrorReason() ? item.GetErrorReason() : "no data attached to the key");
            } else {
                CheckRouteRevision(entry);

                YDB_LOG_DEBUG("HandleResolveResult success",
                    {"marker", "BDA44"},
                    {"agentId", Agent.LogId},
                    {"item", item},
                    {"noData", nodata},
                    {"key", Agent.PrettyKey(item.GetKey())},
                    {"currentValue", entry.Value});

                // update value if it supersedes current one
                if (TResolvedValue value(item); value.Supersedes(entry.Value)) {
                    entry.Value = std::move(value);
                }
            }

            for (auto it = entry.PendingQueries.begin(); it != entry.PendingQueries.end(); ) {
                const auto& [id, mustRestoreFirst] = *it;
                // A failed lookup cannot answer a query with its own resolve still in flight.
                const bool ready = failed
                    ? context && !entry.ResolvePending(mustRestoreFirst)
                    : mustRestoreFirst <= entry.Value.ReliablyWritten;
                if (ready) {
                    Agent.OnRequestComplete(id, result, Agent.OtherRequestInFlight);
                    entry.PendingQueries.erase(it++);
                } else {
                    ++it;
                }
            }
            UpdateQueue(entry);
        };

        if (msg.GetStatus() != NKikimrProto::OK && msg.GetStatus() != NKikimrProto::OVERRUN) {
            if (context) {
                NKikimrBlobDepot::TEvResolveResult::TResolvedKey item;
                item.SetKey(context->Obtain<TResolveContext>().Key);
                item.SetErrorReason(msg.GetErrorReason() ? msg.GetErrorReason()
                    : NKikimrProto::EReplyStatus_Name(msg.GetStatus()));
                process(item, false);
            }
            return; // a failed lookup does not prove absence and must not populate the cache
        }

        if (!context) {
            // aside requests -- just add received data to cache
            for (const auto& item : msg.GetResolvedKeys()) {
                process(item, false);
            }
        } else {
            auto& resolveContext = context->Obtain<TResolveContext>();
            if (msg.ResolvedKeysSize() == 1) {
                const auto& item = msg.GetResolvedKeys(0);
                Y_ABORT_UNLESS(item.GetKey() == resolveContext.Key);
                process(item, false);
            } else if (msg.ResolvedKeysSize() == 0) {
                NKikimrBlobDepot::TEvResolveResult::TResolvedKey item;
                item.SetKey(resolveContext.Key);
                process(item, true);
            } else {
                Y_ABORT("unexpected resolve response");
            }
        }
    }

    void TBlobDepotAgent::TBlobMappingCache::UpdateQueue(TCachedKeyItem& entry) {
        if (entry.OrdinaryResolvePending || entry.MustRestoreFirstResolvePending || !entry.PendingQueries.empty()) {
            return;
        }
        if (entry.Value.IsEmpty()) {
            Cache.erase(entry.Key);
        } else {
            Queue.PushBack(&entry);
            TrimTo(1'000'000);
        }
    }

    void TBlobDepotAgent::TBlobMappingCache::TrimTo(size_t maxKeys) {
        while (Cache.size() > maxKeys && !Queue.Empty()) {
            Cache.erase(Queue.Front()->Key);
        }
    }

    void TBlobDepotAgent::TBlobMappingCache::RefreshAfterMissing(const TString& key, const TResolvedValue& stale,
            const TResolvedValue& current) {
        if (const auto it = Cache.find(key); it != Cache.end()) {
            CheckRouteRevision(it->second);
            auto& cached = it->second.Value;
            if (cached.Defined && cached == stale) {
                cached = current;
            }
        }
    }

    const TResolvedValue *TBlobDepotAgent::TBlobMappingCache::ResolveKey(TString key, TQuery *query,
            TRequestContext::TPtr context, bool mustRestoreFirst, NKikimrBlobStorage::TDataKind::E dataKind) {
        auto& entry = GetOrCreate(key);
        CheckRouteRevision(entry);

        YDB_LOG_DEBUG("ResolveKey",
            {"marker", "BDA45"},
            {"agentId", Agent.LogId},
            {"key", Agent.PrettyKey(key)},
            {"mustRestoreFirst", mustRestoreFirst},
            {"value", entry.Value},
            {"ordinaryResolvePending", entry.OrdinaryResolvePending},
            {"mustRestoreFirstResolvePending", entry.MustRestoreFirstResolvePending});

        // return cached value if we have all conditions met for this query
        if (!entry.Value.IsEmpty() && mustRestoreFirst <= entry.Value.ReliablyWritten) {
            return &entry.Value;
        }

        // Keep the entry alive for the cancel callback and all outstanding resolves.
        entry.Unlink();
        const ui64 id = Agent.NextOtherRequestId++;
        const bool inserted1 = entry.PendingQueries.emplace(id, mustRestoreFirst).second;
        Y_ABORT_UNLESS(inserted1);
        auto cancelCallback = [&entry, id, self = weak_from_this()] {
            if (!self.expired()) {
                const size_t numErased = entry.PendingQueries.erase(id);
                Y_ABORT_UNLESS(numErased);
            }
        };
        Agent.RegisterRequest(id, query, std::move(context), std::move(cancelCallback), false);

        // see if we have to issue the query
        if (!entry.MustRestoreFirstResolvePending && (mustRestoreFirst || !entry.OrdinaryResolvePending)) {
            NKikimrBlobDepot::TEvResolve msg;
            auto *item = msg.AddItems();
            item->SetExactKey(key);
            if (mustRestoreFirst != item->GetMustRestoreFirst()) {
                item->SetMustRestoreFirst(mustRestoreFirst);
            }
            // All waiters for this blob share its tablet's data kind. The query that issues the resolve
            // supplies its deadline and bridge accounting, including when other queries join later.
            query->SetResolveParameters(msg, dataKind);

            Agent.Issue(std::move(msg), this, std::make_unique<TResolveContext>(std::move(key), mustRestoreFirst));
            entry.ResolvePending(mustRestoreFirst) = true;
        }

        return nullptr;
    }

    void TBlobDepotAgent::TBlobMappingCache::ProcessResponse(ui64 tag, TRequestContext::TPtr context, TResponse response) {
        if (auto *p = std::get_if<TEvBlobDepot::TEvResolveResult*>(&response)) {
            HandleResolveResult(tag, (*p)->Record, std::move(context));
        } else if (std::holds_alternative<TTabletDisconnected>(response)) {
            YDB_LOG_DEBUG("TBlobMappingCache::TTabletDisconnected",
                {"marker", "BDA38"},
                {"agentId", Agent.LogId},
                {"cookie", tag});
            auto& resolveContext = context->Obtain<TResolveContext>();
            auto& entry = Cache.at(resolveContext.Key);
            entry.FinishResolve(resolveContext.MustRestoreFirst);
            for (const auto& [id, mustRestoreFirst] : std::exchange(entry.PendingQueries, {})) {
                Agent.OnRequestComplete(id, TKeyResolved(TKeyResolved::ResolutionError, "BlobDepot tablet disconnected"),
                    Agent.OtherRequestInFlight);
            }
            UpdateQueue(entry);
        } else {
            Y_ABORT();
        }
    }

} // NKikimr::NBlobDepot
