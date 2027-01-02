#include "bridge_proxy.h"
#include "bridge_proxy_counters.h"

#include <ydb/core/base/counters.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/blobstorage/bridge/keep_check.h>
#include <ydb/core/blobstorage/dsproxy/dsproxy.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_events.h>

#include <ydb/library/actors/async/wait_for_event.h>

#include <map>
#include <span>

#define YDB_LOG_THIS_FILE_COMPONENT BS_PROXY_BRIDGE

namespace NKikimr {

    template<typename T>
    concept HasStatusFlags = requires(T value) {
        value.StatusFlags;
    };

    template<typename T>
    concept HasApproximateFreeSpaceShare = requires(T value) {
        value.ApproximateFreeSpaceShare;
    };

    namespace {
        class TForwardedReplyActor : public TActor<TForwardedReplyActor> {
            const TActorId Client;
            const bool TrackDelivery;
            const TMonotonic StartTime;
            const ui64 RequestBytes;
            TBridgeProxyCounters::TRequestCounters::TPtr Counters;
            std::shared_ptr<TEvBlobStorage::TExecutionRelay> ClientRelay;

        public:
            TForwardedReplyActor(TActorId client, bool trackDelivery, TMonotonic startTime, ui64 requestBytes,
                    TBridgeProxyCounters::TRequestCounters::TPtr counters, std::shared_ptr<TEvBlobStorage::TExecutionRelay> relay)
                : TActor(&TThis::StateFunc)
                , Client(client)
                , TrackDelivery(trackDelivery)
                , StartTime(startTime)
                , RequestBytes(requestBytes)
                , Counters(std::move(counters))
                , ClientRelay(std::move(relay))
            {}

            STATEFN(StateFunc) {
                if (ev->GetTypeRewrite() == TEvents::TSystem::Undelivered) {
                    if (TrackDelivery) {
                        TActivationContext::Send(ev->Forward(Client));
                    }
                } else {
                    Counters->CountReply(RequestBytes, *ev->GetBase(), TActivationContext::Monotonic() - StartTime);
                    SetExecutionRelay(*ev->GetBase(), std::move(ClientRelay));
                    TActivationContext::Send(ev->Forward(Client));
                }
                PassAway();
            }
        };
    }

    class TBridgedBlobStorageProxyActor : public TActorBootstrapped<TBridgedBlobStorageProxyActor> {
        TIntrusivePtr<TBlobStorageGroupInfo> Info;
        TGroupId GroupId;
        TActorId InnerProxyId; // DS proxy of the inline pile, if this group is an inline pile one
        // the group is an ordinary one now (the bridged cluster has been rolled back), its inline pile serves it as such
        // until node warden builds a plain DS proxy at the next start: requests go to the inner proxy as they are
        bool Passthrough = false;
        std::shared_ptr<const TBridgeProxyPoolCounters> PoolCounters;
        TBridgeProxyCounters RequestCounters;
        std::vector<TBridgePileReadLayout> ReadLayouts;
        bool SubscribedToReadLayouts = false;

        using TClusterState = NKikimrBridge::TClusterState;

        // is the part of the group in the pile sure to hold everything written to the group
        static bool PartHoldsEverything(const NKikimrBridge::TGroupState& state, const TBridgeInfo::TPile& pile,
                std::optional<TBridgePileId> knownAuthorityPileId = std::nullopt) {
            const auto *part = NBridge::GetGroupPile(state, pile.BridgePileId);
            if (!part || part->GetStage() != NKikimrBridge::TGroupState::SYNCED) {
                return false;
            }
            const auto authorityPileId = knownAuthorityPileId ? *knownAuthorityPileId
                : NBridge::GetAuthorityPileId(state);
            if (authorityPileId) {
                // nothing is written to the group without this part, so it holds everything even when its pile has
                // been out, while the other parts may lack something
                return pile.BridgePileId == authorityPileId;
            }
            // the part of the pile that has been out (NOT_SYNCHRONIZED_2 one included) may show the SYNCED stage of its
            // previous sync until BSC resets it, so only the synchronized pile's part is sure to hold everything
            return pile.State == TClusterState::SYNCHRONIZED;
        }

        static bool GroupPartTakesGets(NKikimrBridge::TGroupState::EStage stage) {
            return stage == NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA
                || stage == NKikimrBridge::TGroupState::SYNCED;
        }

        // the results of the requests that succeed only when every pile in data quorum getting them does
        template<typename TEvent>
        static constexpr bool IsFullQuorumResult =
            std::is_same_v<TEvent, TEvBlobStorage::TEvPutResult> ||
            std::is_same_v<TEvent, TEvBlobStorage::TEvPatchResult> ||
            std::is_same_v<TEvent, TEvBlobStorage::TEvBlockResult> ||
            std::is_same_v<TEvent, TEvBlobStorage::TEvGetBlockResult> ||
            std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbageResult> ||
            std::is_same_v<TEvent, TEvBlobStorage::TEvStatusResult>;

        struct TReadCost {
            ui32 WorstDistance = 0;
            ui64 ReadsAtWorstDistance = 0;

            void Add(ui32 distance) {
                if (distance > WorstDistance) {
                    WorstDistance = distance;
                    ReadsAtWorstDistance = 0;
                }
                ReadsAtWorstDistance += distance == WorstDistance;
            }

            auto operator<=>(const TReadCost&) const = default;
        };

        std::optional<TReadCost> EstimateReadCost(const TEvBlobStorage::TEvGet& get, TBridgePileId pile,
                const NKikimrBridge::TGroupState::TPile& part) const {
            if (pile.GetPileIndex() >= ReadLayouts.size()) {
                return std::nullopt;
            }
            const auto& layout = ReadLayouts[pile.GetPileIndex()];
            if (!layout.Group || layout.Group->GroupID != GetPartGroupId(part) ||
                    layout.Group->GroupGeneration != part.GetGroupGeneration() || !layout.Nodes->HasAllDataCenters) {
                return std::nullopt;
            }
            const auto& group = *layout.Group;
            const auto& distances = layout.Nodes->DistancePerOrderNumber;
            TReadCost cost;
            for (const auto& query : std::span(get.Queries.Get(), get.QuerySize)) {
                TBlobStorageGroupInfo::TOrderNums disks;
                group.GetTopology().PickSubgroup(query.Id.Hash(), disks);
                if (group.Type.ErasureFamily() == TErasureType::ErasureParityBlock) {
                    // A healthy block read goes straight to the data parts intersecting the requested range.
                    const ui32 size = query.Id.BlobSize();
                    if (query.Shift >= size) {
                        return std::nullopt;
                    }
                    const ui32 end = query.Size ? query.Shift + Min(query.Size, size - query.Shift) : size;
                    TBlockSplitRange range;
                    group.Type.BlockSplitRange(static_cast<TErasureType::ECrcMode>(query.Id.CrcMode()),
                        size, query.Shift, end, &range);
                    for (ui32 part = range.BeginPartIdx; part < range.EndPartIdx; ++part) {
                        if (range.PartRanges[part].Begin != range.PartRanges[part].End) {
                            cost.Add(distances[disks[part]]);
                        }
                    }
                } else if (group.Type.GetErasure() == TErasureType::ErasureMirror3dc) {
                    std::optional<ui32> nearest;
                    for (ui32 main = 0; main < 3; ++main) {
                        const ui32 order = disks[main];
                        if (group.IsFailRealmReadable(group.GetTopology().GetVDiskId(order).FailRealm)) {
                            nearest = Min(nearest.value_or(Max<ui32>()), distances[order]);
                        }
                    }
                    if (!nearest) {
                        return std::nullopt;
                    }
                    cost.Add(*nearest);
                } else if (group.Type.GetErasure() == TErasureType::ErasureMirror3of4) {
                    // DS proxy shuffles the four possible primary reads. Use the furthest possible primary.
                    cost.Add(std::max({distances[disks[0]], distances[disks[1]],
                        distances[disks[2]], distances[disks[3]]}));
                } else {
                    Y_DEBUG_ABORT_UNLESS(group.Type.GetErasure() == TErasureType::ErasureNone);
                    cost.Add(distances[disks[0]]);
                }
            }
            return cost;
        }

        TBridgePileId PickInitialGetPile(const TEvBlobStorage::TEvGet& get, const NKikimrBridge::TGroupState& state,
                TBridgePileId authorityPileId) const {
            const bool canProbeStandby = !get.ReaderTabletData && !get.ForceBlockTabletData && !get.AcquireBlockedGeneration &&
                !get.Decommission && !get.IsInternal && !get.PhantomCheck && !get.CollectDebugInfo &&
                !get.ReportDetailedPartMap && !get.IsVerboseNoDataEnabled;
            TBridgePileId local, best;
            std::optional<std::tuple<TReadCost, bool, bool>> bestRank;
            bool comparable = true;
            NBridge::ForEachGroupPile(state, [&](TBridgePileId id, const auto& part) {
                const auto* pile = BridgeInfo->FindPile(id);
                if (!pile) {
                    return;
                }
                const bool standby = pile->State == TClusterState::HOT_STANDBY && id != authorityPileId && canProbeStandby;
                if (!standby && !(pile->State == TClusterState::SYNCHRONIZED && IsPileInDataQuorum(id) &&
                        PartHoldsEverything(state, *pile, authorityPileId))) {
                    return;
                }
                const bool self = pile == BridgeInfo->SelfNodePile;
                if (self) {
                    local = id;
                }
                if (!comparable) {
                    return;
                }
                if (const auto cost = EstimateReadCost(get, id, part)) {
                    const auto rank = std::tuple(*cost, !self, standby);
                    if (!bestRank || rank < *bestRank) {
                        bestRank = rank;
                        best = id;
                    }
                } else {
                    comparable = false;
                }
            });
            // A cold or changing layout is only a routing hint. Use the eligible local pile or fan out immediately.
            return comparable ? best : local;
        }

        static std::unique_ptr<TEvBlobStorage::TEvGet> MakeGetSubrequest(const TEvBlobStorage::TEvGet& original,
                std::span<const ui32> queryIndices = {}) {
            using TGet = TEvBlobStorage::TEvGet;
            std::unique_ptr<TGet> result;
            if (queryIndices.empty()) {
                result = std::make_unique<TGet>(TEvBlobStorage::CloneEventPolicy, original);
            } else {
                TArrayHolder<TGet::TQuery> queries(new TGet::TQuery[queryIndices.size()]);
                for (size_t i = 0; i < queryIndices.size(); ++i) {
                    queries[i] = original.Queries[queryIndices[i]];
                }
                result = std::make_unique<TGet>(queries, queryIndices.size(), original.Deadline, original.GetHandleClass,
                    original.MustRestoreFirst, original.IsIndexOnly, original.ForceBlockTabletData, original.IsInternal,
                    original.IsVerboseNoDataEnabled, original.CollectDebugInfo, original.ReportDetailedPartMap);
                result->DataKind = original.DataKind;
                result->TabletId = original.TabletId;
                result->AcquireBlockedGeneration = original.AcquireBlockedGeneration;
                result->PhantomCheck = original.PhantomCheck;
                result->PhantomCheckUnfencedDisks = original.PhantomCheckUnfencedDisks;
                result->Decommission = original.Decommission;
                result->ReaderTabletData = original.ReaderTabletData;
            }
            result->DoNotReportIndexRestoreGetMissingBlobs = original.DoNotReportIndexRestoreGetMissingBlobs;
            return result;
        }

        enum class ELeaseQuery : ui8 { None, Tablet, GroupFence };

        struct TRequestPayload {
            size_t Index;
            bool IsGetFallback;
            bool IsStandbyGet;
            ELeaseQuery LeaseQuery;
        };

        struct TRequest
            : std::enable_shared_from_this<TRequest>
        {
            TString RequestId = Sprintf("%016" PRIx64, RandomNumber<ui64>());
            TActorId Sender;
            ui64 Cookie;
            TIntrusivePtr<TBlobStorageGroupInfo> Info;
            TBridgeInfo::TPtr BridgeInfo; // the one the request was admitted with along with Info
            std::unique_ptr<IEventBase> OriginalRequest;
            ui32 ResponsesPending = 0;
            TStorageStatusFlags StatusFlags;
            float ApproximateFreeSpaceShare = 0;
            std::unique_ptr<IEventBase> CombinedResponse;
            bool Finished = false;
            THashSet<ui64> CookiesInFlight;
            THPTimer Timer;
            std::deque<std::tuple<TString, TDuration>> SubrequestTimings;

            NWilson::TSpan Span;

            struct TDiscoverState {
                TLogoBlobID Id;
                TString Buffer;
                ui32 MinGeneration = 0;
                ui32 BlockedGeneration = 0;
                TBridgePileId Winner;
            };

            struct TGetState {
                size_t NumResponses;
                TArrayHolder<TEvBlobStorage::TEvGetResult::TResponse> Responses;
                std::vector<TBridgePileId> DeferredPiles;
                std::vector<ui32> FallbackQueryIndices; // populated only for a partial fallback
                bool HasStandbyPayload = false;
                TDynBitMap PayloadConflicts;
                ui32 BlockedGeneration = 0;

                void SelectUnresolvedQueries(std::span<const TEvBlobStorage::TEvGetResult::TResponse> responses) {
                    for (ui32 i = 0; i < responses.size(); ++i) {
                        if (responses[i].Status != NKikimrProto::OK) {
                            FallbackQueryIndices.push_back(i);
                        }
                    }
                }
            };

            struct TRangeState {
                std::unique_ptr<TEvBlobStorage::TEvRangeResult> Response;
            };

            struct TPutState {
            };

            struct TCheckIntegrityState {
                std::map<TBridgePileId, std::unique_ptr<TEvBlobStorage::TEvCheckIntegrityResult>> Responses;
            };

            struct TAssimilateState {
                using TResult = TEvBlobStorage::TEvAssimilateResult;
                std::vector<std::unique_ptr<TResult>> Pages;

                static size_t LastCategory(const TResult& page) {
                    return !page.Blobs.empty() ? 2 : !page.Barriers.empty() ? 1 : !page.Blocks.empty() ? 0 : 3;
                }

                std::unique_ptr<TResult> Merge(bool reverse) {
                    // A nonempty page certifies the inventory only through its last item; an empty page certifies EOF.
                    // Categories always run blocks, barriers, blobs, including in reverse scans. Do not advance past
                    // the earliest page endpoint: a later item from another pile could skip unseen items on continuation.
                    size_t lastCategory = 3;
                    for (const auto& page : Pages) {
                        lastCategory = Min(lastCategory, LastCategory(*page));
                    }
                    auto result = std::make_unique<TResult>(NKikimrProto::OK, TString());
                    auto merge = [&](size_t category, auto member, auto keyOf, auto mergeValues) {
                        if (category > lastCategory) {
                            return;
                        }
                        using TItem = typename std::decay_t<decltype(result.get()->*member)>::value_type;
                        using TKey = decltype(keyOf(std::declval<TItem>()));
                        const auto before = [reverse](const TKey& a, const TKey& b) { return reverse ? b < a : a < b; };
                        std::optional<TKey> end;
                        for (const auto& page : Pages) {
                            if (LastCategory(*page) == category) {
                                const auto key = keyOf((page.get()->*member).back());
                                if (!end || before(key, *end)) {
                                    end = key;
                                }
                            }
                        }
                        std::map<TKey, TItem, decltype(before)> items(before);
                        for (const auto& page : Pages) {
                            for (const auto& item : page.get()->*member) {
                                const auto key = keyOf(item);
                                if (end && before(*end, key)) {
                                    break;
                                }
                                auto [it, inserted] = items.try_emplace(key, item);
                                if (!inserted) {
                                    mergeValues(it->second, item);
                                }
                            }
                        }
                        for (auto& [key, item] : items) {
                            (result.get()->*member).push_back(std::move(item));
                        }
                    };
                    merge(0, &TResult::Blocks, [](const auto& item) { return item.TabletId; },
                        [](auto& to, const auto& from) { to.BlockedGeneration = Max(to.BlockedGeneration, from.BlockedGeneration); });
                    merge(1, &TResult::Barriers, [](const auto& item) { return std::tuple(item.TabletId, item.Channel); },
                        [](auto& to, const auto& from) {
                            const auto mergeBarrier = [](auto& to, const auto& from) {
                                if (std::tie(to.RecordGeneration, to.PerGenerationCounter) <
                                        std::tie(from.RecordGeneration, from.PerGenerationCounter)) {
                                    to = from;
                                }
                            };
                            mergeBarrier(to.Soft, from.Soft);
                            mergeBarrier(to.Hard, from.Hard);
                        });
                    merge(2, &TResult::Blobs, [](const auto& item) { return item.Id; },
                        [](auto& to, const auto& from) {
                            to.Keep |= from.Keep;
                            to.DoNotKeep |= from.DoNotKeep;
                        });
                    return result;
                }
            };

            using TState = std::variant<std::monostate,
                TDiscoverState,
                TGetState,
                TRangeState,
                TPutState,
                TCheckIntegrityState,
                TAssimilateState>;

            TState State;

            struct TRestoreItem {
                TLogoBlobID Id;
                TRcBuf Buffer;
                TBridgePileId ReadFrom;
                TDynBitMap WriteTo;
                TDynBitMap KeepSources;
                bool DoNotKeep = false;

                TRestoreItem() = default;

                TRestoreItem(TLogoBlobID id, const TString& buffer)
                    : Id(id)
                    , Buffer(buffer)
                {}

                void MergeKeepFlags(const auto& response, TBridgePileId pile) {
                    if (response.Keep) {
                        KeepSources.Set(pile.GetPileIndex());
                    }
                    DoNotKeep |= response.DoNotKeep;
                }
            };
            std::vector<TRestoreItem> RestoreQueue;
            THashMap<TLogoBlobID, size_t> RestoreQueueIndex;
            size_t RestoreIndex = Max<size_t>();
            bool IsRestoring = false;
            bool MustRestoreFirst = false;
            bool TrustedPileResponded = false; // for reads without MustRestoreFirst, which have to get its answer
            // the first failure of the whole subrequest in a trusted pile (for reads without MustRestoreFirst); it is
            // the answer unless other piles have every blob asked for
            NKikimrProto::EReplyStatus TrustedPileFailure = NKikimrProto::OK;
            TString TrustedPileFailureReason;
            // Restoring a blob into a pile which lacks it is a write made on behalf of the original
            // request, so it is admitted the same way that request would be.
            NKikimrBlobStorage::TDataKind::E DataKind = NKikimrBlobStorage::TDataKind::USER;
            NKikimrBlobStorage::EGetHandleClass GetHandleClass = NKikimrBlobStorage::FastRead;
            // the deadline of the original read, which restoration is done on behalf of
            TInstant Deadline = TInstant::Max();
            // the routing wait left for this request, if it has already been queued; time spent in piles doesn't count
            std::optional<TDuration> RoutingBudget;

            TDynBitMap Processed; // a set of piles we already got main reply from
            bool RestartNeeded = false; // set while processing a response: the request has to start over by current routing

            // the parts of HOT_STANDBY piles that have missed the background copy of this write, by whether a blob write
            // was lost; BSC learns of them when the request is finished, as the part is reconciled from a pile having
            // the write then (the proxy holds its seals meanwhile)
            THashMap<TGroupId, bool> StandbyLosses;

            ui64 FailoverWaitBytes = 0; // the share of this request in FailoverWaitBytesHeld, if it has an error held

            template<typename TEvRequest>
            TRequest(TActorId sender, ui64 cookie, std::unique_ptr<TEvRequest>&& request, TIntrusivePtr<TBlobStorageGroupInfo> info,
                    TThis& self, ui32 requestType, NWilson::TTraceId&& traceId)
                : Sender(sender)
                , Cookie(cookie)
                , Info(std::move(info))
                , Span(TWilson::BlobStorage, std::forward<NWilson::TTraceId>(traceId), "BridgedRequest", NWilson::EFlags::AUTO_END)
            {
                Y_ABORT_UNLESS(Info);
                Y_ABORT_UNLESS(Info->Group);
                Y_ABORT_UNLESS(Info->Group->HasBridgeGroupState());

                DataKind = request->DataKind;

                if constexpr (std::is_same_v<TEvRequest, TEvBlobStorage::TEvGet>) {
                    State = TGetState{
                        .NumResponses = request->QuerySize,
                    };

                    MustRestoreFirst = request->MustRestoreFirst,
                    GetHandleClass = request->GetHandleClass;
                    Deadline = request->Deadline;
                    RestoreQueue.resize(request->QuerySize);
                } else if constexpr (std::is_same_v<TEvRequest, TEvBlobStorage::TEvRange>) {
                    State = TRangeState{
                        .Response = NActors::MakeEventUnique<TEvBlobStorage::TEvRangeResult>(NKikimrProto::OK, request->From,
                            request->To, self.GroupId),
                    };

                    MustRestoreFirst = request->MustRestoreFirst;
                    Deadline = request->Deadline;
                } else if constexpr (std::is_same_v<TEvRequest, TEvBlobStorage::TEvDiscover>) {
                    State = TDiscoverState{
                        .MinGeneration = request->MinGeneration,
                    };
                    Deadline = request->Deadline;

                    RestoreQueue.resize(1);
                } else if constexpr (std::is_same_v<TEvRequest, TEvBlobStorage::TEvPut>) {
                    State = TPutState{
                    };
                } else if constexpr (std::is_same_v<TEvRequest, TEvBlobStorage::TEvAssimilate>) {
                    State = TAssimilateState{};
                } else if constexpr (std::is_same_v<TEvRequest, TEvBlobStorage::TEvCheckIntegrity>) {
                    State = TCheckIntegrityState{};
                }

                OriginalRequest = std::move(request);

                if (Span) {
                    Span.Attribute("GroupId", Info->GroupID.GetRawId());
                    Span.Attribute("database", AppData()->TenantName);
                    Span.Attribute("storagePool", Info->GetStoragePoolName());
                    Span.Attribute("RequestType", TEvBlobStorage::TEvRequestCommon::GetRequestName(requestType));
                }
            }

            template<typename TEvent, typename... TArgs>
            std::unique_ptr<IEventBase> CreateWithErrorReason(TEvent *origin, TArgs&&... args) {
                auto event = NActors::MakeEventUnique<TEvent>(std::forward<TArgs>(args)...);
                event->ErrorReason = std::move(origin->ErrorReason);
                return event;
            }

            std::unique_ptr<IEventBase> MakeErrorFrom(TThis& self, TEvBlobStorage::TEvGetResult *origin) {
                return CreateWithErrorReason(origin, origin->Status, origin->ResponseSz, std::move(origin->Responses),
                    self.GroupId);
            }

            std::unique_ptr<IEventBase> MakeErrorFrom(TThis& /*self*/, TEvBlobStorage::TEvGetBlockResult *origin) {
                return CreateWithErrorReason(origin, origin->Status, 0, 0);
            }

            std::unique_ptr<IEventBase> MakeErrorFrom(TThis& /*self*/, TEvBlobStorage::TEvDiscoverResult *origin) {
                return CreateWithErrorReason(origin, origin->Status, 0, 0);
            }

            std::unique_ptr<IEventBase> MakeErrorFrom(TThis& self, TEvBlobStorage::TEvRangeResult *origin) {
                return CreateWithErrorReason(origin, origin->Status, origin->From, origin->To, self.GroupId);
            }

            std::unique_ptr<IEventBase> Combine(TThis& self, TEvBlobStorage::TEvPutResult *ev, auto *current) {
                Y_DEBUG_ABORT_UNLESS(!current || current->Id == ev->Id);
                auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvPutResult>(ev->Status, ev->Id, StatusFlags, self.GroupId,
                    ApproximateFreeSpaceShare);
                result->ErrorReason = std::move(ev->ErrorReason);
                // the blob written beyond the barrier in any pile is the one written beyond the barrier of the group
                result->WrittenBeyondBarrier = ev->WrittenBeyondBarrier || (current && current->WrittenBeyondBarrier);
                return result;
            }

            std::unique_ptr<IEventBase> Combine(TThis& /*self*/, TEvBlobStorage::TEvBlockResult *ev, auto *current) {
                auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvBlockResult>(ev->Status);
                result->ErrorReason = std::move(ev->ErrorReason);
                result->IsTabletStorageInfoVersionObsolete = ev->IsTabletStorageInfoVersionObsolete
                    || (current && current->IsTabletStorageInfoVersionObsolete);
                result->ActualGeneration = Max(ev->ActualGeneration, current ? current->ActualGeneration : 0);
                return result;
            }

            std::unique_ptr<IEventBase> Combine(TThis& /*self*/, TEvBlobStorage::TEvCollectGarbageResult *ev, auto *current) {
                Y_VERIFY_DEBUG_S(!current || (current->TabletId == ev->TabletId
                    && current->RecordGeneration == ev->RecordGeneration
                    && current->PerGenerationCounter == ev->PerGenerationCounter
                    && current->Channel == ev->Channel), "ev# " << ev->ToString() << " current# " << current->ToString());
                return CreateWithErrorReason(ev, ev->Status, ev->TabletId, ev->RecordGeneration,
                    ev->PerGenerationCounter, ev->Channel);
            }

            std::unique_ptr<IEventBase> Combine(TThis& /*self*/, TEvBlobStorage::TEvStatusResult *ev, auto* /*current*/) {
                return CreateWithErrorReason(ev, ev->Status, StatusFlags, ApproximateFreeSpaceShare);
            }

            std::unique_ptr<IEventBase> Combine(TThis& self, TEvBlobStorage::TEvPatchResult *ev, auto *current) {
                Y_DEBUG_ABORT_UNLESS(!current || current->Id == ev->Id);
                return CreateWithErrorReason(ev, ev->Status, ev->Id, StatusFlags, self.GroupId, ApproximateFreeSpaceShare);
            }

            std::unique_ptr<IEventBase> Combine(TThis& /*self*/, TEvBlobStorage::TEvGetBlockResult *ev, auto *current) {
                Y_ABORT_UNLESS(!current || current->TabletId == ev->TabletId);
                return CreateWithErrorReason(ev, ev->Status, ev->TabletId,
                    Max(current ? current->BlockedGeneration : 0, ev->BlockedGeneration));
            }

            template<typename TEvent>
            std::unique_ptr<IEventBase> ProcessFullQuorumResponse(TThis& self, std::unique_ptr<TEvent> ev) {
                static_assert(IsFullQuorumResult<TEvent>);
                // combine responses
                Y_DEBUG_ABORT_UNLESS(!CombinedResponse || dynamic_cast<TEvent*>(CombinedResponse.get()));
                if (ev->Status == NKikimrProto::NODATA) {
                    // no request of this kind is answered so, the pile must be misbehaving
                    Y_DEBUG_ABORT("unexpected NODATA from pile");
                    ev->Status = NKikimrProto::ERROR;
                    ev->ErrorReason = "unexpected NODATA from pile";
                }
                const bool readyToReply = !ResponsesPending || ev->Status != NKikimrProto::OK;
                CombinedResponse = Combine(self, ev.get(), static_cast<TEvent*>(CombinedResponse.get()));
                return readyToReply ? std::move(CombinedResponse) : nullptr;
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvPutResult> ev,
                    const TBridgeInfo::TPile& /*pile*/, TRequestPayload& payload) {
                if (IsRestoring) {
                    Y_ABORT_UNLESS(!std::holds_alternative<TPutState>(State));

                    if (ev->Status != NKikimrProto::OK) { // can't restore this blob
                        return std::visit(TOverloaded{
                            [&](TGetState& state) -> std::unique_ptr<IEventBase> {
                                auto& r = state.Responses[payload.Index];
                                r.Buffer = {};
                                r.Status = NKikimrProto::ERROR;
                                return IssueNextRestoreGet(self);
                            },
                            [&](TRangeState&) -> std::unique_ptr<IEventBase> {
                                return static_cast<TEvBlobStorage::TEvRange&>(*OriginalRequest).MakeErrorResponse(
                                    ev->Status, ev->ErrorReason, self.GroupId);
                            },
                            [&](TDiscoverState&) -> std::unique_ptr<IEventBase> {
                                return static_cast<TEvBlobStorage::TEvDiscover&>(*OriginalRequest).MakeErrorResponse(
                                    ev->Status, ev->ErrorReason, self.GroupId);
                            },
                            [&](auto&) -> std::unique_ptr<IEventBase> {
                                Y_ABORT();
                            }
                        }, State);
                    } else {
                        return IssueNextRestoreGet(self);
                    }
                }

                Y_ABORT_UNLESS(std::holds_alternative<TPutState>(State));
                return ProcessFullQuorumResponse(self, std::move(ev));
            }

            bool DataIsTrustedInPile(const TBridgeInfo::TPile& pile) const {
                return PartHoldsEverything(Info->Group->GetBridgeGroupState(), pile);
            }

            void SendDeferredGets(TThis& self, TGetState& state, bool mergeWithInitial) {
                const auto& get = static_cast<const TEvBlobStorage::TEvGet&>(*OriginalRequest);
                for (TBridgePileId pile : std::exchange(state.DeferredPiles, {})) {
                    self.SendQuery(shared_from_this(), pile, MakeGetSubrequest(get, state.FallbackQueryIndices),
                        {.IsGetFallback = mergeWithInitial});
                }
            }

            std::unique_ptr<IEventBase> ProcessStandbyGet(TThis& self, std::unique_ptr<TEvBlobStorage::TEvGetResult> ev) {
                auto& state = std::get<TGetState>(State);
                if (ev->Status == NKikimrProto::OK) {
                    Y_ABORT_UNLESS(ev->ResponseSz == state.NumResponses);
                    const auto& get = static_cast<const TEvBlobStorage::TEvGet&>(*OriginalRequest);
                    ui32 hits = 0;
                    for (ui32 i = 0; i < ev->ResponseSz; ++i) {
                        auto& item = ev->Responses[i];
                        Y_ABORT_UNLESS(item.Id == get.Queries[i].Id);
                        // A standby can supply immutable bytes, but it may have missed GC or a tablet block.
                        item.Keep = item.DoNotKeep = false;
                        if (item.Status == NKikimrProto::OK) {
                            ++hits;
                        } else {
                            // The first data-quorum reply supplies the entire result for this entry.
                            item.Status = NKikimrProto::UNKNOWN;
                        }
                    }
                    if (hits == ev->ResponseSz) {
                        ev->BlockedGeneration = 0;
                        return ev;
                    }
                    if (hits) {
                        state.SelectUnresolvedQueries({ev->Responses.Get(), ev->ResponseSz});
                        state.HasStandbyPayload = true;
                        state.Responses = std::move(ev->Responses);
                    }
                }
                SendDeferredGets(self, state, bool(state.Responses));
                return nullptr;
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvGetResult> ev,
                    const TBridgeInfo::TPile& pile, TRequestPayload& payload) {
                if (payload.IsStandbyGet) {
                    return ProcessStandbyGet(self, std::move(ev));
                }
                auto* getState = std::get_if<TGetState>(&State);
                const bool trusted = DataIsTrustedInPile(pile);
                const bool canMakeUpForFailure = getState && !MustRestoreFirst && !IsRestoring &&
                    (!trusted || ev->Status != NKikimrProto::BLOCKED);
                Y_ABORT_UNLESS(!payload.IsGetFallback || getState);
                const auto queryIndices = payload.IsGetFallback ? std::span<const ui32>(getState->FallbackQueryIndices)
                    : std::span<const ui32>();
                const bool partialFallback = !queryIndices.empty();
                const bool canCompleteFromResponse = trusted && !MustRestoreFirst && !IsRestoring &&
                    (!partialFallback || getState->HasStandbyPayload) && ev->Status == NKikimrProto::OK;
                const std::span responses(ev->Responses.Get(), ev->ResponseSz);
                const auto isOk = [](const auto& response) { return response.Status == NKikimrProto::OK; };
                const auto firstUnresolved = canCompleteFromResponse ? std::ranges::find_if_not(responses, isOk)
                    : responses.begin();
                const bool completeTrustedResponse = canCompleteFromResponse && firstUnresolved == responses.end();
                if (getState && !getState->DeferredPiles.empty() && canMakeUpForFailure && !completeTrustedResponse) {
                    const auto& get = static_cast<const TEvBlobStorage::TEvGet&>(*OriginalRequest);
                    Y_ABORT_UNLESS(!get.MustRestoreFirst && !get.IsIndexOnly);
                    if (ev->Status == NKikimrProto::OK) {
                        Y_ABORT_UNLESS(responses.size() == get.QuerySize);
                        // A whole-batch miss uses the original query order directly.
                        if (firstUnresolved != responses.begin() || std::ranges::any_of(responses, isOk)) {
                            getState->SelectUnresolvedQueries(responses);
                        }
                    }
                    SendDeferredGets(self, *getState, true);
                }
                if (ev->Status != NKikimrProto::OK && canMakeUpForFailure) {
                    // the failed pile doesn't fail the read other piles can answer: the blob found in any pile is there;
                    // its blobs are taken for failed ones, so their absence remains unproven, unless some pile has them.
                    // The failure of the trusted pile is remembered to be the answer when other piles lack something.
                    if (trusted && TrustedPileFailure == NKikimrProto::OK) {
                        TrustedPileFailure = ev->Status;
                        TrustedPileFailureReason = ev->ErrorReason;
                    }
                    auto& get = static_cast<TEvBlobStorage::TEvGet&>(*OriginalRequest);
                    const size_t numResponses = partialFallback ? queryIndices.size() : get.QuerySize;
                    auto res = NActors::MakeEventUnique<TEvBlobStorage::TEvGetResult>(NKikimrProto::OK, numResponses, self.GroupId);
                    for (ui32 i = 0; i < numResponses; ++i) {
                        const ui32 queryIndex = partialFallback ? queryIndices[i] : i;
                        res->Responses[i].Id = get.Queries[queryIndex].Id;
                        res->Responses[i].Status = NKikimrProto::ERROR;
                    }
                    res->BlockedGeneration = ev->BlockedGeneration;
                    ev = std::move(res);
                } else if (ev->Status != NKikimrProto::OK) {
                    return std::visit(TOverloaded{
                        [&](TGetState&) -> std::unique_ptr<IEventBase> {
                            return static_cast<TEvBlobStorage::TEvGet&>(*OriginalRequest).MakeErrorResponse(
                                ev->Status, ev->ErrorReason, self.GroupId);
                        },
                        [&](TRangeState&) -> std::unique_ptr<IEventBase> {
                            return static_cast<TEvBlobStorage::TEvRange&>(*OriginalRequest).MakeErrorResponse(
                                ev->Status, ev->ErrorReason, self.GroupId);
                        },
                        [&](TDiscoverState&) -> std::unique_ptr<IEventBase> {
                            return static_cast<TEvBlobStorage::TEvDiscover&>(*OriginalRequest).MakeErrorResponse(
                                ev->Status, ev->ErrorReason, self.GroupId);
                        },
                        [&](auto&) -> std::unique_ptr<IEventBase> {
                            Y_ABORT();
                        }
                    }, State);
                }

                if (IsRestoring) {
                    Y_ABORT_UNLESS(ev->ResponseSz == 1);
                    auto& response = ev->Responses[0];
                    auto& item = RestoreQueue[payload.Index];
                    Y_ABORT_UNLESS(response.Id == item.Id);
                    if (getState) {
                        getState->Responses[payload.Index].MergeKeepFlags(response.Keep, response.DoNotKeep);
                    }
                    if (response.Status == NKikimrProto::OK) {
                        Y_ABORT_UNLESS(response.Buffer.size() == response.Id.BlobSize());
                        item.Buffer = static_cast<TRcBuf>(response.Buffer);
                        // Either read may see a DoNotKeep that the other misses.
                        item.MergeKeepFlags(response, pile.BridgePileId);
                        DropRestoreTargetsOutOfDataQuorum(self, item);
                        if (item.WriteTo.Empty()) {
                            return IssueNextRestoreGet(self); // the piles to restore have left while the blob was read
                        }
                        IssueRestorePut(self, payload.Index);
                        return nullptr;
                    } else {
                        return std::visit(TOverloaded{
                            [&](TGetState& state) -> std::unique_ptr<IEventBase> {
                                auto& r = state.Responses[payload.Index];
                                r.Buffer = {};
                                r.Status = NKikimrProto::ERROR;
                                return IssueNextRestoreGet(self);
                            },
                            [&](TRangeState&) -> std::unique_ptr<IEventBase> {
                                return static_cast<TEvBlobStorage::TEvRange&>(*OriginalRequest).MakeErrorResponse(
                                    NKikimrProto::ERROR, TStringBuilder() << "couldn't restore blob content across bridge"
                                    << " BlobId# " << response.Id
                                    << " Status# " << NKikimrProto::EReplyStatus_Name(response.Status), self.GroupId);
                            },
                            [&](TDiscoverState&) -> std::unique_ptr<IEventBase> {
                                return static_cast<TEvBlobStorage::TEvDiscover&>(*OriginalRequest).MakeErrorResponse(
                                    NKikimrProto::ERROR, TStringBuilder() << "couldn't restore blob content across bridge"
                                    << " BlobId# " << response.Id
                                    << " Status# " << NKikimrProto::EReplyStatus_Name(response.Status), self.GroupId);
                            },
                            [&](auto&) -> std::unique_ptr<IEventBase> {
                                Y_ABORT();
                            }
                        }, State);
                    }
                }

                Y_ABORT_UNLESS(getState);
                auto& state = *getState;

                // ensure we got right number of responses
                const size_t expectedResponses = partialFallback ? queryIndices.size() : state.NumResponses;
                Y_ABORT_UNLESS(ev->ResponseSz == expectedResponses);

                if (MustRestoreFirst) {
                    // Save the body for repairs before transferring the response to the client result.
                    for (size_t i = 0; i < state.NumResponses; ++i) {
                        auto& current = ev->Responses[i];
                        auto& item = RestoreQueue[i];
                        if (current.Status == NKikimrProto::OK) {
                            item.Id = current.Id;
                            item.Buffer = TRcBuf(current.Buffer);
                            item.ReadFrom = pile.BridgePileId;
                        } else if (current.Status == NKikimrProto::NODATA) {
                            item.WriteTo.Set(pile.BridgePileId.GetPileIndex());
                            RestoreIndex = Min(RestoreIndex, i);
                        }
                        item.MergeKeepFlags(current, pile.BridgePileId);
                    }
                } else if (!payload.IsGetFallback && completeTrustedResponse) {
                    // Use the trusted pile's payload and retain the GC flags already observed.
                    for (size_t i = 0; i < responses.size(); ++i) {
                        responses[i].MergeKeepFlags(state.Responses && state.Responses[i].Keep,
                            state.Responses && state.Responses[i].DoNotKeep);
                    }
                    return ev;
                } else {
                    // the blob missing in the synced pile may be in other ones: the node knowing newer cluster state,
                    // where this pile is disconnected, writes to other piles only, while this node doesn't know it yet;
                    // so the absence is reported only when all piles agree on it; the same way, the blob this pile
                    // failed to read may be read from another one
                    TrustedPileResponded |= trusted;
                }

                if (!state.Responses) {
                    // this is the first response, we just repeat what we got in response
                    Y_ABORT_UNLESS(!payload.IsGetFallback);
                    for (auto& response : std::span(ev->Responses.Get(), ev->ResponseSz)) {
                        response.MergeKeepFlags(false, false);
                    }
                    state.Responses = std::move(ev->Responses);
                } else {
                    // this is additional response, merge data with already received responses
                    for (size_t i = 0; i < ev->ResponseSz; ++i) {
                        const size_t queryIndex = partialFallback ? queryIndices[i] : i;
                        auto& existing = state.Responses[queryIndex];
                        auto& current = ev->Responses[i];
                        Y_ABORT_UNLESS(existing.Id == current.Id);
                        if (existing.Status == NKikimrProto::UNKNOWN) {
                            existing = std::move(current);
                            existing.MergeKeepFlags(false, false);
                            continue;
                        }
                        const bool keep = existing.Keep || current.Keep;
                        const bool doNotKeep = existing.DoNotKeep || current.DoNotKeep;
                        // the blob is a phantom only if it looks like one in every pile
                        const bool looksLikePhantom = existing.LooksLikePhantom.value_or(false) &&
                            current.LooksLikePhantom.value_or(false);

                        if (state.PayloadConflicts.Get(queryIndex)) {
                            // conflicting successful payloads must not be replaced by another copy
                        } else if (existing.Status == current.Status) {
                            // status did not change, so there is nothing to do, unless the piles have different data
                            if (!(existing.Buffer == current.Buffer)) {
                                YDB_LOG_CRIT("Piles have different data of the blob",
                                    {"marker", "BPB08"},
                                    {"groupId", self.GroupId},
                                    {"blobId", existing.Id},
                                    {"bridgePileId", pile.BridgePileId});
                                if (current.Status == NKikimrProto::OK) {
                                    state.PayloadConflicts.Set(queryIndex);
                                }
                                existing = {};
                                existing.Id = current.Id;
                                existing.Status = NKikimrProto::ERROR;
                            }
                        } else if (!MustRestoreFirst && current.Status == NKikimrProto::OK) {
                            // the blob found in any pile is there, whatever the other piles answer
                            existing = current;
                        } else if (!MustRestoreFirst && existing.Status == NKikimrProto::OK) {
                            // the same
                        } else if (current.Status == NKikimrProto::ERROR) {
                            existing = current;
                        } else if (existing.Status == NKikimrProto::ERROR) {
                            // we do not process blobs with ERROR, report them as failed ones
                        } else if (existing.Status == NKikimrProto::NODATA && current.Status == NKikimrProto::OK) {
                            // we have to restore blob to existing groups
                            existing = current;
                        }

                        existing.MergeKeepFlags(keep, doNotKeep);
                        if (static_cast<const TEvBlobStorage::TEvGet&>(*OriginalRequest).PhantomCheck) {
                            existing.LooksLikePhantom = looksLikePhantom;
                        }
                    }
                }

                state.BlockedGeneration = Max(state.BlockedGeneration, ev->BlockedGeneration);

                if (!MustRestoreFirst) {
                    if (payload.IsGetFallback && completeTrustedResponse) {
                        // The trusted pile supplied all the bytes still needed.
                        return MakeGetResult(self, state);
                    } else if (ResponsesPending) {
                        return nullptr;
                    } else if (!TrustedPileResponded) {
                        // strange situation: we haven't got response from trusted pile?
                        Y_DEBUG_ABORT("missing response from trusted pile");
                        return static_cast<TEvBlobStorage::TEvGet&>(*OriginalRequest).MakeErrorResponse(
                            NKikimrProto::ERROR, "failed to obtain response from trusted pile", self.GroupId);
                    } else if (TrustedPileFailure != NKikimrProto::OK && std::any_of(&state.Responses[0],
                            &state.Responses[state.NumResponses], [](const auto& r) { return r.Status != NKikimrProto::OK; })) {
                        // other piles couldn't make up for the failed trusted one, so the request fails the way it did
                        return static_cast<TEvBlobStorage::TEvGet&>(*OriginalRequest).MakeErrorResponse(
                            TrustedPileFailure, TrustedPileFailureReason, self.GroupId);
                    }
                    return MakeGetResult(self, state);
                }

                return IssueNextRestoreGet(self);
            }

            std::unique_ptr<IEventBase> MakeGetResult(TThis& self, TGetState& state) {
                auto res = NActors::MakeEventUnique<TEvBlobStorage::TEvGetResult>(NKikimrProto::OK, state.NumResponses,
                    std::move(state.Responses), self.GroupId);
                res->BlockedGeneration = state.BlockedGeneration;
                return res;
            }

            std::unique_ptr<IEventBase> IssueNextRestoreGet(TThis& self) {
                if (ResponsesPending) {
                    return nullptr; // wait for all puts to complete
                }

                while (RestoreIndex < RestoreQueue.size()) {
                    auto& item = RestoreQueue[RestoreIndex];
                    DropRestoreTargetsOutOfDataQuorum(self, item);

                    if (!item.ReadFrom || item.WriteTo.Empty()) {
                        ++RestoreIndex;
                        continue;
                    }

                    Y_ABORT_UNLESS(item.Id);

                    if (item.Buffer && item.Buffer.size() == item.Id.BlobSize()) {
                        IssueRestorePut(self, RestoreIndex);
                    } else if (!self.IsPileInDataQuorum(item.ReadFrom)) {
                        // the pile to read the blob from has left data quorum since it answered, so it may never answer
                        // again; the request is restarted to find the blob in the piles still there
                        RestartNeeded = true;
                        return nullptr;
                    } else {
                        auto get = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(item.Id, 0, 0, Deadline,
                            GetHandleClass);
                        get->DataKind = DataKind;
                        self.SendQuery(shared_from_this(), item.ReadFrom, std::move(get), {.Index = RestoreIndex});
                        IsRestoring = true;
                    }

                    ++RestoreIndex;
                    return nullptr;
                }

                Y_ABORT_UNLESS(RestoreQueue.size() <= RestoreIndex);

                return std::visit(TOverloaded{
                    [&](TGetState& state) -> std::unique_ptr<IEventBase> {
                        return MakeGetResult(self, state);
                    },
                    [&](TDiscoverState& state) -> std::unique_ptr<IEventBase> {
                        Y_ABORT_UNLESS(state.Id);
                        return NActors::MakeEventUnique<TEvBlobStorage::TEvDiscoverResult>(state.Id, state.MinGeneration,
                            state.Buffer, state.BlockedGeneration);
                    },
                    [&](TRangeState& state) -> std::unique_ptr<IEventBase> {
                        return std::move(state.Response);
                    },
                    [&](auto&) -> std::unique_ptr<IEventBase> {
                        Y_ABORT();
                    }
                }, State);
            }

            // The pile which has left data quorum since it reported the blob missing is not restored: the request admitted
            // now wouldn't touch it, it gets synced when it is back, and it may be gone for good (so that the write would
            // just fail the read of the blob other piles have).
            static void DropRestoreTargetsOutOfDataQuorum(TThis& self, TRestoreItem& item) {
                Y_FOR_EACH_BIT(i, item.WriteTo) {
                    if (!self.IsPileInDataQuorum(TBridgePileId::FromPileIndex(i))) {
                        item.WriteTo.Reset(i);
                    }
                }
            }

            void IssueRestorePut(TThis& self, size_t index) {
                auto& item = RestoreQueue[index];

                const auto& state = Info->Group->GetBridgeGroupState();
                TVector<NBridge::TKeepCheckPile> sources;
                if (!item.DoNotKeep) {
                    Y_FOR_EACH_BIT(i, item.KeepSources) {
                        sources.emplace_back(*NBridge::GetGroupPile(state, TBridgePileId::FromPileIndex(i)));
                    }
                }
                Y_FOR_EACH_BIT(i, item.WriteTo) {
                    const auto bridgePileId = TBridgePileId::FromPileIndex(i);
                    NKikimrBlobStorage::EPutHandleClass handleClass = NKikimrBlobStorage::TabletLog;
                    if (GetHandleClass == NKikimrBlobStorage::AsyncRead || GetHandleClass == NKikimrBlobStorage::LowRead) {
                        handleClass = NKikimrBlobStorage::AsyncBlob;
                    }

                    Y_ABORT_UNLESS(item.Id);
                    Y_ABORT_UNLESS(item.Buffer.size() == item.Id.BlobSize());
                    const auto replyTo = sources.empty() ? self.SelfId() : self.Register(NBridge::CreateKeepCheckActor(
                        self.SelfId(), sources, *NBridge::GetGroupPile(state, bridgePileId), {item.Id}, /*waitForCheck=*/false));
                    self.SendQuery(shared_from_this(), bridgePileId, NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(
                        TEvBlobStorage::TEvPut::TParameters{
                            .BlobId = item.Id,
                            .Buffer = TRope(TRcBuf(item.Buffer)),
                            .Deadline = Deadline,
                            .HandleClass = handleClass,
                            .Tactic = TEvBlobStorage::TEvPut::TacticDefault,
                            .WriteSource = TWriteSource::BridgeProxyRestorePut,
                            .DataKind = DataKind,
                            .IssueKeepFlag = !sources.empty(),
                            .IgnoreBlock = true,
                        }), {.Index = index}, replyTo);
                }

                IsRestoring = true;
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvBlockResult> ev,
                    const TBridgeInfo::TPile& /*pile*/, TRequestPayload& /*payload*/) {
                return ProcessFullQuorumResponse(self, std::move(ev));
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvGetBlockResult> ev,
                    const TBridgeInfo::TPile& /*pile*/, TRequestPayload& payload) {
                if (payload.LeaseQuery != ELeaseQuery::None) {
                    const bool fence = payload.LeaseQuery == ELeaseQuery::GroupFence;
                    if (ev->Status != NKikimrProto::OK || (fence && Info->GroupGeneration <= ev->BlockedGeneration)) {
                        RestartNeeded = true;
                        return nullptr;
                    }
                    if (fence) {
                        return ResponsesPending ? nullptr : std::move(CombinedResponse);
                    }
                }
                return ProcessFullQuorumResponse(self, std::move(ev));
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvDiscoverResult> ev,
                    const TBridgeInfo::TPile& pile, TRequestPayload& /*payload*/) {
                Y_ABORT_UNLESS(std::holds_alternative<TDiscoverState>(State));
                auto& state = std::get<TDiscoverState>(State);

                state.BlockedGeneration = Max(state.BlockedGeneration, ev->BlockedGeneration);

                if (ev->Status != NKikimrProto::OK && ev->Status != NKikimrProto::NODATA) {
                    auto res = NActors::MakeEventUnique<TEvBlobStorage::TEvDiscoverResult>(ev->Status, state.MinGeneration,
                        state.BlockedGeneration);
                    res->ErrorReason = TStringBuilder() << "failed to discover PileId# " << pile.BridgePileId
                        << ": " << ev->ErrorReason;
                    return res;
                }

                auto& item = RestoreQueue.front();
                if (ev->Status == NKikimrProto::OK && state.Id < ev->Id) { // this record gives newer blob
                    state.Id = ev->Id;
                    state.Buffer = std::move(ev->Buffer);
                    state.Winner = pile.BridgePileId;

                    // the body is not taken for restoration, as discovery doesn't tell the Keep flag; the read of the
                    // blob before restoring it does
                    item.Id = state.Id;
                    item.ReadFrom = state.Winner;
                    item.WriteTo |= Processed;
                } else if (ev->Status == NKikimrProto::NODATA || ev->Id < state.Id) { // this pile has older version than already discovered
                    item.WriteTo.Set(pile.BridgePileId.GetPileIndex());
                } else if (state.Buffer != ev->Buffer) { // same blob with different data
                    YDB_LOG_CRIT("Piles have different data of the blob",
                        {"marker", "BPB09"},
                        {"groupId", self.GroupId},
                        {"blobId", state.Id},
                        {"bridgePileId", pile.BridgePileId});
                    auto res = NActors::MakeEventUnique<TEvBlobStorage::TEvDiscoverResult>(NKikimrProto::ERROR,
                        state.MinGeneration, state.BlockedGeneration);
                    res->ErrorReason = TStringBuilder() << "piles have different data of the blob " << state.Id;
                    return res;
                }

                Processed.Set(pile.BridgePileId.GetPileIndex());

                if (ResponsesPending) {
                    return nullptr;
                }
                if (!state.Winner) { // no winner or piles are in full sync
                    return NActors::MakeEventUnique<TEvBlobStorage::TEvDiscoverResult>(NKikimrProto::NODATA,
                        state.MinGeneration, state.BlockedGeneration);
                }
                if (!item.WriteTo.Empty()) {
                    RestoreIndex = 0;
                }
                return IssueNextRestoreGet(self);
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvRangeResult> ev,
                    const TBridgeInfo::TPile& pile, TRequestPayload& /*payload*/) {
                if (ev->Status != NKikimrProto::OK) {
                    return MakeErrorFrom(self, ev.get());
                }

                Y_ABORT_UNLESS(std::holds_alternative<TRangeState>(State));
                auto& state = std::get<TRangeState>(State);

                // even the synced pile may miss blobs written to other piles only by the node knowing newer cluster
                // state, where this pile is disconnected, so the result is the union of answers of all piles
                TrustedPileResponded |= DataIsTrustedInPile(pile);

                auto getRestoreItem = [&](const auto& item) -> TRestoreItem& {
                    const auto [it, inserted] = RestoreQueueIndex.try_emplace(item.Id, RestoreQueue.size());
                    RestoreIndex = Min(RestoreIndex, it->second);
                    if (inserted) {
                        RestoreQueue.emplace_back(item.Id, item.Buffer);
                    }
                    return RestoreQueue[it->second];
                };

                std::optional<TLogoBlobID> divergedId; // the blob piles have different data of
                auto merge = [&](auto&& comp) {
                    auto& target = state.Response->Responses;
                    auto targetIt = std::ranges::begin(target);
                    const auto targetEnd = std::ranges::end(target);

                    auto sourceIt = std::ranges::begin(ev->Responses);
                    const auto sourceEnd = std::ranges::end(ev->Responses);

                    TVector<TEvBlobStorage::TEvRangeResult::TResponse> itemsToAdd;

                    while (sourceIt != sourceEnd || targetIt != targetEnd) {
                        if (sourceIt == sourceEnd || (targetIt != targetEnd && comp(targetIt->Id, sourceIt->Id))) {
                            // restore it unless this is the first response
                            if (MustRestoreFirst) {
                                auto& item = getRestoreItem(*targetIt);
                                item.WriteTo.Set(pile.BridgePileId.GetPileIndex());
                            }
                            ++targetIt;
                        } else if (targetIt == targetEnd || comp(sourceIt->Id, targetIt->Id)) {
                            // item is in new range, no matching item in target range
                            if (MustRestoreFirst) {
                                auto& item = getRestoreItem(*sourceIt);
                                item.ReadFrom = pile.BridgePileId;
                                item.WriteTo |= Processed;
                                item.MergeKeepFlags(*sourceIt, pile.BridgePileId);
                            }
                            itemsToAdd.push_back(std::move(*sourceIt));
                            ++sourceIt;
                        } else { // items in both ranges, so both present
                            targetIt->Keep |= sourceIt->Keep;
                            targetIt->DoNotKeep |= sourceIt->DoNotKeep;
                            // the flag seen by any pile goes with the restored copy, as the pile we read from may not
                            // know it
                            if (MustRestoreFirst) {
                                RestoreQueue[RestoreQueueIndex.at(targetIt->Id)].MergeKeepFlags(*sourceIt, pile.BridgePileId);
                            }
                            if (targetIt->Buffer != sourceIt->Buffer && !divergedId) {
                                divergedId.emplace(targetIt->Id);
                            }
                            ++sourceIt;
                            ++targetIt;
                        }
                    }
                    if (itemsToAdd.empty()) {
                        return;
                    }
                    if (target.empty()) {
                        target = std::move(itemsToAdd);
                    } else {
                        auto temp = std::exchange(target, {});
                        target.reserve(itemsToAdd.size() + temp.size());
                        std::ranges::set_union(std::move(itemsToAdd), std::move(temp), std::back_inserter(target), comp,
                            &TEvBlobStorage::TEvRangeResult::TResponse::Id,
                            &TEvBlobStorage::TEvRangeResult::TResponse::Id);
                    }
                };

                if (ev->From <= ev->To) {
                    merge(std::less<TLogoBlobID>());
                } else {
                    merge(std::greater<TLogoBlobID>());
                }
                if (divergedId) {
                    YDB_LOG_CRIT("Piles have different data of the blob",
                        {"marker", "BPB10"},
                        {"groupId", self.GroupId},
                        {"blobId", *divergedId},
                        {"bridgePileId", pile.BridgePileId});
                    return static_cast<TEvBlobStorage::TEvRange&>(*OriginalRequest).MakeErrorResponse(NKikimrProto::ERROR,
                        TStringBuilder() << "piles have different data of the blob " << *divergedId, self.GroupId);
                }

                // mark pile as reponded
                Processed.Set(pile.BridgePileId.GetPileIndex());

                if (ResponsesPending) {
                    return nullptr;
                } else if (!MustRestoreFirst && !TrustedPileResponded) {
                    // strange situation: we haven't got response from trusted pile?
                    Y_DEBUG_ABORT("missing response from trusted pile");
                    return static_cast<TEvBlobStorage::TEvRange&>(*OriginalRequest).MakeErrorResponse(
                        NKikimrProto::ERROR, "failed to obtain response from trusted pile", self.GroupId);
                }
                return IssueNextRestoreGet(self); // it makes the result when there is nothing to restore
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self,
                    std::unique_ptr<TEvBlobStorage::TEvCollectGarbageResult> ev, const TBridgeInfo::TPile& /*pile*/,
                    TRequestPayload& /*payload*/) {
                return ProcessFullQuorumResponse(self, std::move(ev));
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvStatusResult> ev,
                    const TBridgeInfo::TPile& /*pile*/, TRequestPayload& /*payload*/) {
                return ProcessFullQuorumResponse(self, std::move(ev));
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& self, std::unique_ptr<TEvBlobStorage::TEvPatchResult> ev,
                    const TBridgeInfo::TPile& /*pile*/, TRequestPayload& /*payload*/) {
                return ProcessFullQuorumResponse(self, std::move(ev));
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& /*self*/, std::unique_ptr<TEvBlobStorage::TEvAssimilateResult> ev,
                    const TBridgeInfo::TPile& /*pile*/, TRequestPayload& /*payload*/) {
                if (ev->Status != NKikimrProto::OK) {
                    return ev;
                }
                auto& state = std::get<TAssimilateState>(State);
                state.Pages.push_back(std::move(ev));
                return ResponsesPending ? nullptr
                    : state.Merge(static_cast<TEvBlobStorage::TEvAssimilate&>(*OriginalRequest).Reverse);
            }

            std::unique_ptr<IEventBase> ProcessResponse(TThis& /*self*/, std::unique_ptr<TEvBlobStorage::TEvCheckIntegrityResult> ev,
                    const TBridgeInfo::TPile& pile, TRequestPayload& /*payload*/) {
                if (ev->Status != NKikimrProto::OK) {
                    ev->ErrorReason = TStringBuilder() << "BridgePileId# " << pile.BridgePileId << " " << ev->ErrorReason;
                    return ev;
                }
                auto& responses = std::get<TCheckIntegrityState>(State).Responses;
                responses.emplace(pile.BridgePileId, std::move(ev));
                if (ResponsesPending) {
                    return nullptr;
                }
                const auto& request = static_cast<TEvBlobStorage::TEvCheckIntegrity&>(*OriginalRequest);
                auto result = NActors::MakeEventUnique<TEvBlobStorage::TEvCheckIntegrityResult>(NKikimrProto::OK);
                result->Id = request.Id;
                // The legacy field describes the first pile; diagnostics identify each pile's actual erasure scheme.
                result->Erasure = responses.begin()->second->Erasure;
                const char separator = request.SingleLine ? ' ' : '\n';
                for (const auto& [pileId, response] : responses) {
                    result->PlacementStatus = Max(result->PlacementStatus, response->PlacementStatus);
                    result->DataStatus = Max(result->DataStatus, response->DataStatus);
                    if (!response->DataInfo.empty()) {
                        result->DataInfo += TStringBuilder() << "BridgePileId# " << pileId
                            << " Erasure# " << TBlobStorageGroupType::ErasureSpeciesName(response->Erasure)
                            << separator << response->DataInfo << separator;
                    }
                }
                return result;
            }
        };
        struct TRequestInFlight {
            std::shared_ptr<TRequest> Request;
            TBridgeInfo::TPtr BridgeInfo;
            const TBridgeInfo::TPile *Pile;
            TGroupId GroupId;
            TRequestPayload Payload;
            THPTimer Timer;
            std::unique_ptr<IEventHandle> HeldError; // see HoldError
        };
        THashMap<ui64, TRequestInFlight> RequestsInFlight;
        ui64 LastRequestCookie = 0;

        // Writes to HOT_STANDBY piles complete no client request, so this proxy owns them: a RACE gets them resent with
        // the newer generation of the part, and the memory they hold counts against the node-wide budget, beyond which
        // they are dropped. A write the standby misses is recovered when the pile rejoins.
        struct TBackgroundWrite {
            TBridgePileId BridgePileId;
            TGroupId TargetGroupId; // the part of the pile
            std::weak_ptr<TRequest> Request; // the client write this one copies, its loss is reported when it finishes
            std::unique_ptr<IEventBase> Event; // the copy to resend, the one in flight is consumed by the pile's proxy
            ui64 Bytes = 0;
            ui32 SentGeneration = 0; // the generation of the part the write was sent with
            ui32 WaitGeneration = 0; // the generation of the part the parked write waits for
            ui32 Restarts = 0;
            bool LossReported = false; // the write is reported lost by a flushed seal, while it may still get there
        };
        static constexpr ui32 MaxBackgroundWriteRestarts = 3;
        THashMap<ui64, TBackgroundWrite> BackgroundWritesInFlight; // by cookie
        std::vector<TBackgroundWrite> BackgroundWritesParked; // raced with the part of newer generation
        ui64 BackgroundBytesHeld = 0; // the share of this proxy in StandbyBytesInFlight
        // the number of unfinished requests holding the loss of a background write by the part it was sent to
        THashMap<TGroupId, ui32> StandbyLossesHeld;

        // the seals of the parts of the pile promoted from HOT_STANDBY, answered when no background write to the part
        // made with older group generation can be held here anymore
        struct TStandbySealRequest {
            TGroupId TargetGroupId;
            ui32 Generation;
            TActorId Sender;
            ui64 Cookie;
            bool Flush;
        };
        std::vector<TStandbySealRequest> StandbySealRequests;
        TControlWrapper StandbyMaxBytesInFlight = 256 << 20; // replaced with the ICB control when there is one
        ::NMonitoring::TDynamicCounters::TCounterPtr StandbyBytesInFlight;
        ::NMonitoring::TDynamicCounters::TCounterPtr StandbyWritesSent;
        ::NMonitoring::TDynamicCounters::TCounterPtr StandbyWritesRestarted;
        ::NMonitoring::TDynamicCounters::TCounterPtr StandbyWritesLost;
        ::NMonitoring::TDynamicCounters::TCounterPtr StandbyWritesDropped;

        // Errors of the piles that may leave data quorum soon, by the time to process them at. An entry stays here when
        // its subrequest is forgotten earlier.
        std::multimap<TMonotonic, ui64> HeldErrors; // cookies
        TControlWrapper FailoverWaitMs = 0;
        TControlWrapper FailoverWaitMaxBytes = 256 << 20;
        ::NMonitoring::TDynamicCounters::TCounterPtr FailoverWaitRequestsHeld;
        ::NMonitoring::TDynamicCounters::TCounterPtr FailoverWaitBytesHeld;
        ::NMonitoring::TDynamicCounters::TCounterPtr FailoverWaitErrorsHeld;
        ::NMonitoring::TDynamicCounters::TCounterPtr FailoverWaitRequestsRestarted;
        ::NMonitoring::TDynamicCounters::TCounterPtr FailoverWaitErrorsExpired;
        ::NMonitoring::TDynamicCounters::TCounterPtr FailoverWaitErrorsOverBudget;

        std::shared_ptr<const NKikimrBlobStorage::TStorageConfig> StorageConfig;
        TBridgeInfo::TPtr BridgeInfo;
        bool NotCapableReported = false;

        std::deque<std::unique_ptr<IEventHandle>> PendingQ;
        // the proxy has been waiting for the first storage config for too long, as the DS proxy waiting for its
        // configuration does, and it answers requests with error until it gets the config
        TMonotonic WaitBridgeInfoSince;
        bool WaitBridgeInfoTimedOut = false;
        using TPendingQueue = std::multimap<TMonotonic, std::unique_ptr<IEventHandle>>;
        TPendingQueue PendingForNextGeneration;
        // requests waiting for the cluster state not older than the one the group state was made for
        TPendingQueue PendingForClusterState;
        // requests this proxy restarts itself after a backoff, by the time to route them at
        struct TDelayedRestart {
            std::unique_ptr<IEventHandle> Event;
            std::optional<TDuration> RoutingBudget;
        };
        std::multimap<TMonotonic, TDelayedRestart> DelayedRestarts;
        TMonotonic PendingCheckAt = TMonotonic::Max();

        struct TEvCheckPendingRequests : TEventLocal<TEvCheckPendingRequests, EventSpaceBegin(TEvents::ES_PRIVATE)> {
            const TMonotonic Deadline;

            explicit TEvCheckPendingRequests(TMonotonic deadline)
                : Deadline(deadline)
            {}
        };

    public:
        TBridgedBlobStorageProxyActor(TIntrusivePtr<TBlobStorageGroupInfo> info, TActorId innerProxyId)
            : Info(std::move(info))
            , GroupId(Info->GroupID)
            , InnerProxyId(innerProxyId)
        {
            Y_ABORT_UNLESS(Info->IsInlinePile() == static_cast<bool>(InnerProxyId));
        }

        void Bootstrap() {
            PoolCounters = std::make_shared<TBridgeProxyPoolCounters>(Info->GetStoragePoolName());
            // counters and the budget are shared by every bridge proxy of the node
            auto counters = GetServiceCounters(AppData()->Counters, "dsproxynode")->GetSubgroup("subsystem", "bridge_standby");
            StandbyBytesInFlight = counters->GetCounter("BytesInFlight");
            StandbyWritesSent = counters->GetCounter("WritesSent", true);
            StandbyWritesRestarted = counters->GetCounter("WritesRestarted", true);
            StandbyWritesLost = counters->GetCounter("WritesLost", true);
            StandbyWritesDropped = counters->GetCounter("WritesDropped", true);
            counters = GetServiceCounters(AppData()->Counters, "dsproxynode")->GetSubgroup("subsystem", "bridge_failover_wait");
            FailoverWaitRequestsHeld = counters->GetCounter("RequestsHeld");
            FailoverWaitBytesHeld = counters->GetCounter("BytesHeld");
            FailoverWaitErrorsHeld = counters->GetCounter("ErrorsHeld", true);
            FailoverWaitRequestsRestarted = counters->GetCounter("RequestsRestarted", true);
            FailoverWaitErrorsExpired = counters->GetCounter("ErrorsExpired", true);
            FailoverWaitErrorsOverBudget = counters->GetCounter("ErrorsOverBudget", true);
            if (const auto& icb = AppData()->Icb) {
                TControlBoard::RegisterSharedControl(StandbyMaxBytesInFlight, icb->DSProxyControls.BridgeStandbyMaxBytesInFlight);
                TControlBoard::RegisterSharedControl(FailoverWaitMs, icb->DSProxyControls.BridgeFailoverWaitMs);
                TControlBoard::RegisterSharedControl(FailoverWaitMaxBytes, icb->DSProxyControls.BridgeFailoverWaitMaxBytes);
            }

            // the proxy is in the registry of Node Warden before it gets the storage config it needs to serve requests,
            // so that every seal Node Warden handles from now on reaches it
            RegisterWithNodeWarden(AppData()->FeatureFlags.GetEnableBridgeProxyLocalPileFirstGet());
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<TEvNodeWardenQueryStorageConfig>(/*subscribe=*/ true));
            Become(&TThis::StateWaitBridgeInfo);
            WaitBridgeInfoSince = TActivationContext::Monotonic();
            HandleWakeup();
        }

        void RegisterWithNodeWarden(bool subscribeToReadLayouts) {
            SubscribedToReadLayouts = subscribeToReadLayouts;
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<NStorage::TEvNodeWardenRegisterBridgeProxy>(GroupId,
                true, subscribeToReadLayouts));
        }

        void Handle(TEvBridgeProxyReadLayouts::TPtr ev) {
            ReadLayouts = std::move(ev->Get()->Piles);
        }

        void HandleWakeup() {
            TActivationContext::Schedule(TDuration::Seconds(1), IEventHandle::New(TEvents::TSystem::Wakeup, 0, SelfId(),
                {}, nullptr, 0));
        }

        void SchedulePendingCheck() {
            TMonotonic deadline = TMonotonic::Max();
            for (auto *queue : {&PendingForNextGeneration, &PendingForClusterState}) {
                if (!queue->empty()) {
                    deadline = Min(deadline, queue->begin()->first);
                }
            }
            if (!DelayedRestarts.empty()) {
                deadline = Min(deadline, DelayedRestarts.begin()->first);
            }
            if (!HeldErrors.empty()) {
                deadline = Min(deadline, HeldErrors.begin()->first);
            }
            if (deadline < PendingCheckAt) {
                PendingCheckAt = deadline;
                Schedule(deadline - TActivationContext::Monotonic(), NActors::NewEvent<TEvCheckPendingRequests>(deadline));
            }
        }

        void Handle(TEvCheckPendingRequests::TPtr ev) {
            if (ev->Get()->Deadline != PendingCheckAt) {
                return;
            }
            PendingCheckAt = TMonotonic::Max();
            const auto now = TActivationContext::Monotonic();
            for (auto *queue : {&PendingForNextGeneration, &PendingForClusterState}) {
                while (!queue->empty()) {
                    if (auto& [deadline, ev] = *queue->begin(); deadline <= now) {
                        ReplyWithError(*ev, "bridge request timed out", /*routingTimeout=*/ true);
                        queue->erase(queue->begin());
                    } else {
                        break;
                    }
                }
            }
            while (!DelayedRestarts.empty() && DelayedRestarts.begin()->first <= now) {
                auto restart = std::move(DelayedRestarts.extract(DelayedRestarts.begin()).mapped());
                Redispatch(std::move(restart.Event), restart.RoutingBudget);
            }
            while (!HeldErrors.empty() && HeldErrors.begin()->first <= now) {
                const ui64 cookie = HeldErrors.extract(HeldErrors.begin()).mapped();
                if (const auto it = RequestsInFlight.find(cookie); it != RequestsInFlight.end()) {
                    ++*FailoverWaitErrorsExpired;
                    TAutoPtr<IEventHandle> error(it->second.HeldError.release());
                    StateFunc(error);
                }
            }
            SchedulePendingCheck();
        }

        static TInstant GetRequestDeadline(IEventBase& request) {
            const auto get = [](const auto& request) {
                if constexpr (requires { request.Deadline; }) {
                    return request.Deadline;
                } else {
                    return TInstant::Max();
                }
            };
            switch (request.Type()) {
#define REQUEST_DEADLINE(TYPE) case TYPE::EventType: return get(static_cast<TYPE&>(request));
                DSPROXY_ENUM_EVENTS(REQUEST_DEADLINE)
#undef REQUEST_DEADLINE
                default: Y_ABORT();
            }
        }

        // the time to stop waiting at: when the wait is over or at the deadline of the caller, whichever comes first
        static TMonotonic GetWaitDeadline(IEventBase& request, TMonotonic now, TDuration wait) {
            const auto callerDeadline = GetRequestDeadline(request);
            if (callerDeadline != TInstant::Max()) {
                const auto wallNow = TActivationContext::Now();
                wait = Min(wait, callerDeadline > wallNow ? callerDeadline - wallNow : TDuration::Zero());
            }
            return now + wait;
        }

        void QueuePending(TPendingQueue& queue, std::unique_ptr<IEventHandle> ev,
                std::optional<TDuration> routingBudget = {}) {
            const auto now = TActivationContext::Monotonic();
            const auto deadline = GetWaitDeadline(*ev->GetBase(), now, routingBudget.value_or(TDuration::Seconds(2)));
            if (deadline <= now) {
                ReplyWithError(*ev, "bridge request timed out", /*routingTimeout=*/ true);
                return;
            }
            queue.emplace(deadline, std::move(ev));
            SchedulePendingCheck();
        }

        void RetryPending(TPendingQueue& queue) {
            for (auto& [deadline, ev] : std::exchange(queue, {})) {
                Redispatch(std::move(ev), deadline - TActivationContext::Monotonic());
            }
        }

        // route the request held by this proxy (waiting or restarted one) anew, with the routing wait it has left
        void Redispatch(std::unique_ptr<IEventHandle> ev, std::optional<TDuration> routingBudget) {
            switch (ev->GetTypeRewrite()) {
#define REDISPATCH_REQUEST(TYPE) \
                case TYPE::EventType: { \
                    TYPE::TPtr request(static_cast<TEventHandle<TYPE>*>(ev.release())); \
                    HandleProxyRequest(request, routingBudget); \
                    break; \
                }
                DSPROXY_ENUM_EVENTS(REDISPATCH_REQUEST)
#undef REDISPATCH_REQUEST
                default: Y_ABORT();
            }
        }

        void PassAway() override {
            ReplyToAllWithError("bridge proxy is stopped");
            *StandbyBytesInFlight -= std::exchange(BackgroundBytesHeld, 0);

            // the background writes held are lost, and the proxy holds none anymore; the losses of the requests have
            // been reported as they were finished above
            Y_DEBUG_ABORT_UNLESS(StandbyLossesHeld.empty());
            THashMap<TGroupId, bool> lost;
            for (const auto& [cookie, write] : BackgroundWritesInFlight) {
                lost[write.TargetGroupId] |= IsDataWrite(*write.Event);
            }
            for (const auto& write : BackgroundWritesParked) {
                lost[write.TargetGroupId] |= IsDataWrite(*write.Event);
            }
            for (const auto& [targetGroupId, data] : lost) {
                MarkStandbyDirty(targetGroupId, data);
            }
            BackgroundWritesInFlight.clear();
            BackgroundWritesParked.clear();
            for (const auto& request : std::exchange(StandbySealRequests, {})) {
                Send(request.Sender, NActors::NewEvent<NStorage::TEvNodeWardenStandbySealed>(), 0, request.Cookie);
            }
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<NStorage::TEvNodeWardenRegisterBridgeProxy>(GroupId,
                false));

            TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Unsubscribe, 0,
                MakeBlobStorageNodeWardenID(SelfId().NodeId()), SelfId(), nullptr, 0));
            if (InnerProxyId) {
                TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Poison, 0, InnerProxyId, SelfId(), nullptr, 0));
            }
            TActorBootstrapped::PassAway();
        }

        void Handle(TEvNodeWardenStorageConfig::TPtr ev) {
            StorageConfig = std::move(ev->Get()->Config);
            const TBridgeInfo::TPtr prevBridgeInfo = std::exchange(BridgeInfo, std::move(ev->Get()->BridgeInfo));
            RetryPending(PendingForClusterState);
            // Only departures from data quorum can invalidate a required subrequest.
            const bool pileLeftDataQuorum = prevBridgeInfo && std::ranges::any_of(prevBridgeInfo->Piles, [&](const auto& pile) {
                return IsPileInDataQuorum(*prevBridgeInfo, pile.BridgePileId) && !IsPileInDataQuorum(pile.BridgePileId);
            });
            if (pileLeftDataQuorum) {
                RestartRequestsWaitingForPilesOut();
            }
            RetryParkedBackgroundWrites();
        }

        // does the pile take part in data quorum (and hence gets requests) by the cluster state
        static bool IsPileInDataQuorum(const TBridgeInfo& bridgeInfo, TBridgePileId bridgePileId) {
            const TBridgeInfo::TPile *pile = bridgeInfo.FindPile(bridgePileId);
            return pile && NBridge::PileStateTraits(pile->State).RequiresDataQuorum;
        }

        bool IsPileInDataQuorum(TBridgePileId bridgePileId) const {
            return BridgeInfo && IsPileInDataQuorum(*BridgeInfo, bridgePileId);
        }

        // a request racing with configuration changes is restarted this many times at most
        static constexpr ui32 MaxRestarts = 100;

        // the responses of the subrequests still running are of no use anymore
        void ForgetSubrequests(TRequest& request) {
            for (ui64 cookie : std::exchange(request.CookiesInFlight, {})) {
                RequestsInFlight.erase(cookie);
            }
        }

        static const TBridgeProxyPoolCounters* GetRoutingCounters(const TEvBlobStorage::TEvRequestCommon& request) {
            if (request.BridgeProxyPoolCounters) {
                return request.BridgeProxyPoolCounters.get();
            }
            // A forwarded request can return to a bridge while its observer still owns the final sample.
            return request.ExecutionRelay ? request.ExecutionRelay->BridgeProxyPoolCounters.get() : nullptr;
        }

        // A restart either keeps the original sender and cookie or returns a terminal error when its budget is spent.
        std::pair<std::unique_ptr<IEventHandle>, TEvBlobStorage::TEvRequestCommon*> TryMakeRestartHandle(
                TRequest& request, const char *exhaustedReason = "too many restarts of the request racing with cluster state") {
            auto ev = std::move(request.OriginalRequest);
            auto *common = dynamic_cast<TEvBlobStorage::TEvRequestCommon*>(ev.get());
            Y_ABORT_UNLESS(common);
            if (++common->RestartCounter >= MaxRestarts) {
                ReplyWithError(*ev, request.Sender, request.Cookie, exhaustedReason);
                return {};
            }
            if (const auto *counters = GetRoutingCounters(*common)) {
                ++*counters->RoutingRestarts;
            }
            return {IEventHandle::MakeUnique(SelfId(), request.Sender, ev.release(), 0, request.Cookie), common};
        }

        // The request waiting for the pile which takes no part in data quorum by the new cluster state is restarted with
        // it, as the one admitted now: the pile may never answer, or answer with an error (e.g. when its nodes are gone and
        // that is why it is out), which would fail the request, while the piles staying in data quorum are enough. What
        // the pile does with the subrequest doesn't matter then, it gets synced when it is back. The request is routed
        // right here, with the routing wait it has left, so that it is never out of sight of this proxy (and so is
        // answered when the proxy stops).
        void RestartRequestsWaitingForPilesOut() {
            if (!BridgeInfo) {
                return;
            }
            std::vector<std::shared_ptr<TRequest>> requests;
            THashSet<const TRequest*> seen;
            for (const auto& [cookie, item] : RequestsInFlight) {
                const auto* getState = std::get_if<TRequest::TGetState>(&item.Request->State);
                const bool waitsForPileOut = (!item.Payload.IsStandbyGet && !IsPileInDataQuorum(item.Pile->BridgePileId)) ||
                    (getState && std::ranges::any_of(getState->DeferredPiles, [&](TBridgePileId bridgePileId) {
                        return !IsPileInDataQuorum(bridgePileId);
                    }));
                if (!item.Request->Finished && waitsForPileOut && seen.insert(item.Request.get()).second) {
                    requests.push_back(item.Request);
                }
            }
            for (const auto& request : requests) {
                YDB_LOG_INFO("Request restarted as it waits for pile out of data quorum",
                    {"marker", "BPB12"},
                    {"requestId", request->RequestId},
                    {"groupId", GroupId});
                if (request->FailoverWaitBytes) {
                    ++*FailoverWaitRequestsRestarted;
                }
                ForgetSubrequests(*request);
                FinishRequest(*request);
                if (auto handle = TryMakeRestartHandle(*request).first) {
                    Redispatch(std::move(handle), request->RoutingBudget);
                }
            }
        }

        void SendReply(IEventBase& request, TActorId sender, ui64 cookie, std::unique_ptr<IEventBase> response,
                bool routingTimeout = false) {
            auto& common = dynamic_cast<TEvBlobStorage::TEvRequestCommon&>(request);
            if (common.BridgeProxyPoolCounters) {
                const TDuration latency = TActivationContext::Monotonic() - common.BridgeProxyStartTime;
                auto [counters, bytes] = RequestCounters.ForRequest(*common.BridgeProxyPoolCounters, request);
                counters->CountReply(bytes, *response, latency);
            }
            if (routingTimeout) {
                if (const auto *counters = GetRoutingCounters(common)) {
                    ++*counters->RoutingTimeouts;
                }
            }
            SetExecutionRelay(*response, std::exchange(common.ExecutionRelay, {}));
            Send(sender, response.release(), 0, cookie);
        }

        template<typename TEvent>
        void ReplyWithError(TEvent& msg, TActorId sender, ui64 cookie, const TString& errorReason, bool routingTimeout = false) {
            SendReply(msg, sender, cookie, msg.MakeErrorResponse(NKikimrProto::ERROR, errorReason, GroupId), routingTimeout);
        }

        void ReplyWithError(IEventBase& msg, TActorId sender, ui64 cookie, const TString& errorReason, bool routingTimeout = false) {
            switch (msg.Type()) {
#define MAKE_ERROR(TYPE) \
                case TYPE::EventType: \
                    ReplyWithError(static_cast<TYPE&>(msg), sender, cookie, errorReason, routingTimeout); \
                    break;

                DSPROXY_ENUM_EVENTS(MAKE_ERROR)
#undef MAKE_ERROR
                case TEvBlobStorage::EvBunchOfEvents:
                    for (auto& ev : static_cast<TEvBlobStorage::TEvBunchOfEvents&>(msg).Bunch) {
                        ReplyWithError(*ev, errorReason, routingTimeout);
                    }
                    break;
            }
        }

        void ReplyWithError(IEventHandle& ev, const TString& errorReason, bool routingTimeout = false) {
            ReplyWithError(*ev.GetBase(), ev.Sender, ev.Cookie, errorReason, routingTimeout);
        }

        // reply with error to every request this proxy holds, as DS proxy does when stopped; this happens, for instance,
        // when the group gets decommitted and loses its piles, and the requests are retried through the BlobDepot agent
        void ReplyToAllWithError(const TString& errorReason) {
            for (auto& [cookie, item] : RequestsInFlight) {
                TRequest& request = *item.Request;
                if (!request.Finished) {
                    if (request.Span) {
                        request.Span.EndError(errorReason);
                    }
                    ReplyWithError(*request.OriginalRequest, request.Sender, request.Cookie, errorReason);
                    FinishRequest(request);
                }
            }
            RequestsInFlight.clear();
            for (auto *queue : {&PendingForNextGeneration, &PendingForClusterState}) {
                for (auto& [deadline, ev] : std::exchange(*queue, {})) {
                    ReplyWithError(*ev, errorReason);
                }
            }
            for (auto& [at, restart] : std::exchange(DelayedRestarts, {})) {
                ReplyWithError(*restart.Event, errorReason);
            }
            for (auto& ev : std::exchange(PendingQ, {})) {
                ReplyWithError(*ev, errorReason);
            }
        }

        template<typename TEvent>
        static bool IsFencedWrite([[maybe_unused]] const TEvent& ev) {
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPut> ||
                    std::is_same_v<TEvent, TEvBlobStorage::TEvBlock> ||
                    std::is_same_v<TEvent, TEvBlobStorage::TEvPatch>) {
                return true;
            } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
                return !TBlobStorageGroupInfo::IsAssimilationBarrier(ev.Hard, ev.RecordGeneration);
            } else {
                return false;
            }
        }

        // service id of decommitted group points to the BlobDepot agent, and this proxy serves only agent's requests
        bool IsBehindAgent() const {
            return Info->BlobDepotId.value_or(0);
        }

        // preserve the caller while waiting; handles of puts restarted by DS proxy come unaddressed
        std::unique_ptr<IEventHandle> MakePendingHandle(IEventHandle& ev) {
            return IEventHandle::MakeUnique(SelfId(), ev.Sender, ev.ReleaseBase().Release(), 0, ev.Cookie, nullptr,
                std::move(ev.TraceId));
        }

        void MarkReceived(TEvBlobStorage::TEvRequestCommon& request) {
            if (!request.ForceGroupGeneration && !request.IsProxySubrequest && !GetRoutingCounters(request)) {
                request.BridgeProxyStartTime = TActivationContext::Monotonic();
                request.BridgeProxyPoolCounters = PoolCounters;
            }
        }

        std::optional<TActorId> ObserveForwardedReply(IEventHandle& ev, TEvBlobStorage::TEvRequestCommon& request,
                bool trackDelivery) {
            if (!request.BridgeProxyPoolCounters) {
                return std::nullopt;
            }
            auto [counters, bytes] = RequestCounters.ForRequest(*request.BridgeProxyPoolCounters, *ev.GetBase());
            const auto observer = RegisterWithSameMailbox(new TForwardedReplyActor(ev.Sender, trackDelivery,
                request.BridgeProxyStartTime, bytes, counters, std::move(request.ExecutionRelay)));
            request.ExecutionRelay = std::make_shared<TEvBlobStorage::TExecutionRelay>(std::move(request.BridgeProxyPoolCounters));
            return observer;
        }

        void ForwardToOrdinaryProxy(IEventHandle& ev, TEvBlobStorage::TEvRequestCommon& request) {
            const auto observer = ObserveForwardedReply(ev, request, ev.Flags & IEventHandle::FlagTrackDelivery);
            if (!observer) {
                TActivationContext::Send(ev.Forward(InnerProxyId));
                return;
            }
            // The original nondelivery recipient handles a group service ID. The inner proxy is a concrete actor.
            // Track this hop so a missing inner proxy releases the observer even for an untracked client request.
            const ui32 flags = (ev.Flags & ~IEventHandle::FlagForwardOnNondelivery) | IEventHandle::FlagTrackDelivery;
            TActivationContext::Send(IEventHandle::New(InnerProxyId, *observer, ev.ReleaseBase().Release(), flags,
                ev.Cookie, nullptr, std::move(ev.TraceId)));
        }

        // the lease of the tablet leader is confirmed within the local pile when its node holds the lease of the pile and
        // its part of the group gets every block
        bool CanConfirmLeaseLocally(const TEvBlobStorage::TEvGetBlock& msg, const NKikimrBridge::TGroupState& state,
                TBridgePileId authorityPileId) const {
            const auto *pile = BridgeInfo->SelfNodePile;
            if (!msg.LeaderLeaseDuration || NBridge::MaxLocalLease < msg.LeaderLeaseDuration || authorityPileId ||
                    !pile || pile->Type != NKikimrBridge::REGULAR || !BridgeInfo->PileLease ||
                    Info->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::NONE) {
                return false;
            }
            const auto *grant = NBridge::GetLocalLeaseGrant(*StorageConfig, pile->BridgePileId);
            return grant && BridgeInfo->PileLease->Holds(grant->GetEpoch(), TActivationContext::Monotonic()) &&
                PartHoldsEverything(state, *pile, authorityPileId) &&
                // an older group state may still trust a part that missed blocks before BSC reset it
                (!IsDynamicGroup(GroupId) || state.GetClusterStateGeneration() >= grant->GetMinGroupClusterStateGeneration());
        }

        template<typename TEvent>
        void HandleProxyRequest(TAutoPtr<TEventHandle<TEvent>>& ev, std::optional<TDuration> routingBudget = {}) {
            if (Passthrough) {
                ForwardToOrdinaryProxy(*ev, *ev->Get());
                return;
            }
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
                if (ev->Get()->ReplicationTarget && !ev->Get()->ForceGroupGeneration) {
                    ReplyWithError(*ev, "replication part request requires a physical group generation");
                    return;
                }
            }
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
                // Piles do not know which depot owns the cleanup. Check before assigning their generations.
                if (const auto& msg = *ev->Get(); msg.Decommission &&
                        (Info->DecommitStatus != NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS ||
                            msg.DecommissionTabletId != Info->BlobDepotId)) {
                    ReplyWithError(*ev, "obsolete decommission cleanup");
                    return;
                }
            }
            MarkReceived(*ev->Get());
            if (routingBudget == TDuration::Zero()) {
                ReplyWithError(*ev, "bridge request timed out", /*routingTimeout=*/ true);
                return;
            }
            if (ev->Get()->ForceGroupGeneration) {
                // request to the physical group of the inline pile (e.g. phantom check from replication), it has to reach
                // DS proxy as is, with its own generation fence, sender and cookie
                if (InnerProxyId) {
                    TActivationContext::Send(ev->Forward(InnerProxyId));
                } else {
                    ReplyWithError(*ev, "physical pile of this group no longer exists");
                }
                return;
            }
            if (!BridgeInfo) {
                // this process runs without BridgeConfig, but the group is bridged one; this happens when the node was
                // not prepared before the cluster got converted to bridged one, and it can't serve bridged groups until
                // restarted with BridgeConfig
                YDB_LOG(NotCapableReported ? PRI_DEBUG : PRI_CRIT, "Bridged group request on node running without BridgeConfig",
                    {"marker", "BPB04"},
                    {"groupId", GroupId});
                NotCapableReported = true;
                ReplyWithError(*ev->Get(), ev->Sender, ev->Cookie,
                    "node runs without BridgeConfig and can't serve bridged group");
                return;
            }

            if (Info->DecommitBlocksWrites() && IsFencedWrite(*ev->Get())) {
                // piles of bridged group don't know about its decommission, so this proxy is the only one to block
                // writes not coming from the BlobDepot (e.g. requests restarted after the group switched to it)
                ReplyWithError(*ev->Get(), ev->Sender, ev->Cookie, "group is being decommitted");
                return;
            }

            // group state and cluster state come by different paths; stages of piles in the group state are valid with the
            // pile states of the cluster state it was made for, or newer one, as the pile which takes no part in data quorum
            // by older cluster state may have got synced already
            Y_ABORT_UNLESS(Info->Group);
            const auto& state = Info->Group->GetBridgeGroupState();
            if (const ui64 generation = StorageConfig->GetClusterState().GetGeneration();
                    generation < state.GetClusterStateGeneration()) {
                YDB_LOG_DEBUG("Request waits for newer cluster state",
                    {"marker", "BPB05"},
                    {"groupId", GroupId},
                    {"groupGeneration", Info->GroupGeneration},
                    {"clusterStateGeneration", generation},
                    {"bridgeGroupState", state});
                QueuePending(PendingForClusterState, MakePendingHandle(*ev), routingBudget);
                return;
            }

            auto makeRequest = [&] {
                auto request = std::make_shared<TRequest>(ev->Sender, ev->Cookie, std::unique_ptr<TEvent>(ev->Release().Release()),
                    Info, *this, ev->GetTypeRewrite(), std::move(ev->TraceId));
                request->BridgeInfo = BridgeInfo;
                request->RoutingBudget = routingBudget;
                return request;
            };

            // decide which piles get the request with the group state and the cluster state we have now
            const TBridgePileId authorityPileId = NBridge::GetAuthorityPileId(state);
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGetBlock>) {
                auto& msg = *ev->Get();
                if (CanConfirmLeaseLocally(msg, state, authorityPileId)) {
                    msg.LeaderLeaseDuration = {}; // any retry must use the ordinary route
                    auto request = makeRequest();
                    auto query = [&](ELeaseQuery kind, ui64 tabletId) {
                        auto block = NActors::MakeEventUnique<TEvBlobStorage::TEvGetBlock>(tabletId, msg.Deadline);
                        block->IsProxySubrequest = true;
                        SendQuery(request, BridgeInfo->SelfNodePile->BridgePileId, std::move(block), {.LeaseQuery = kind});
                    };
                    query(ELeaseQuery::Tablet, msg.TabletId);
                    query(ELeaseQuery::GroupFence, BridgeGroupFenceTabletId);
                    return;
                }
            }
            std::vector<std::tuple<TBridgePileId, std::unique_ptr<IEventBase>>> subrequests;
            std::vector<TBridgePileId> deferredGetPiles;
            std::vector<std::tuple<TBridgePileId, std::unique_ptr<IEventBase>>> backgroundWrites;
            std::vector<TGroupId> garbageHeldBack; // the parts of HOT_STANDBY piles not getting garbage collection
            // the parts being synced may lack blobs, so these requests need the answer of the part holding everything; reads
            // without MustRestoreFirst check that they have got it when they complete
            bool needsTrustedPile = std::is_same_v<TEvent, TEvBlobStorage::TEvAssimilate> ||
                std::is_same_v<TEvent, TEvBlobStorage::TEvDiscover>;
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet> || std::is_same_v<TEvent, TEvBlobStorage::TEvRange>) {
                needsTrustedPile = ev->Get()->MustRestoreFirst;
            }
            bool hasTrustedPile = false;
            bool reachesAuthority = !authorityPileId;

            TBridgePileId initialGetPileId;
            bool probeStandby = false;
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
                const auto& get = *ev->Get();
                if (AppData()->FeatureFlags.GetEnableBridgeProxyLocalPileFirstGet() && !get.MustRestoreFirst &&
                        !get.IsIndexOnly && get.Deadline == TInstant::Max()) {
                    if (!SubscribedToReadLayouts) {
                        RegisterWithNodeWarden(true); // the feature was enabled at runtime
                    }
                    initialGetPileId = PickInitialGetPile(get, state, authorityPileId);
                    probeStandby = initialGetPileId && BridgeInfo->GetPile(initialGetPileId)->State == TClusterState::HOT_STANDBY;
                }
            }

            NBridge::ForEachGroupPile(state, [&](TBridgePileId bridgePileId,
                    const NKikimrBridge::TGroupState::TPile& groupPileInfo) {
                if (!IsPileInDataQuorum(bridgePileId)) {
                    // no data quorum needed from this pile; when it is not known at all, it has left the cluster, as
                    // bridge info is not older than group info (or the group state comes from the version not telling
                    // its cluster state, and then the pile is just added and holds no data)
                    const TBridgeInfo::TPile *pile = BridgeInfo->FindPile(bridgePileId);
                    if (pile && pile->State == TClusterState::HOT_STANDBY && bridgePileId != authorityPileId &&
                            IsFencedWrite(*ev->Get())) {
                        if (auto event = PrepareEvent(groupPileInfo, *ev->Get(), bridgePileId, true)) {
                            backgroundWrites.emplace_back(bridgePileId, std::move(event));
                        }
                        if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
                            if (const auto& msg = *ev->Get(); msg.Collect || msg.DoNotKeep) {
                                // the reconciliation forwards what is held back
                                garbageHeldBack.push_back(GetPartGroupId(groupPileInfo));
                            }
                        }
                    }
                    return;
                }
                const TBridgeInfo::TPile *pile = BridgeInfo->GetPile(bridgePileId);
                if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCheckIntegrity>) {
                    // Check every synchronized copy; incomplete parts being synced do not imply degradation.
                    if (!PartHoldsEverything(state, *pile, authorityPileId)) {
                        return;
                    }
                }

                // check the sync state for this group
                if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
                    if (initialGetPileId && pile->BridgePileId != initialGetPileId) {
                        if (GroupPartTakesGets(groupPileInfo.GetStage())) {
                            deferredGetPiles.push_back(pile->BridgePileId);
                            reachesAuthority |= pile->BridgePileId == authorityPileId;
                        }
                        return;
                    }
                }
                if (auto eventToSend = PrepareEvent(groupPileInfo, *ev->Get(), pile->BridgePileId)) {
                    if (needsTrustedPile) {
                        // A DATA part may already be the sole writer in a newer view. Its reply (or generation fence)
                        // is needed even though this view still trusts another part for completeness.
                        hasTrustedPile |= PartHoldsEverything(state, *pile, authorityPileId);
                    }
                    subrequests.emplace_back(pile->BridgePileId, std::move(eventToSend));
                    reachesAuthority |= pile->BridgePileId == authorityPileId;
                }
            });
            if ((probeStandby ? deferredGetPiles.empty() : subrequests.empty()) ||
                    (needsTrustedPile && !hasTrustedPile)) {
                // no pile is able to take this request with the group state we have; it is older than the cluster state
                // (e.g. the node has just got back and the pile which is synced now is not synced in its group state)
                YDB_LOG_DEBUG("Request waits for newer group state",
                    {"marker", "BPB06"},
                    {"groupId", GroupId},
                    {"groupGeneration", Info->GroupGeneration},
                    {"bridgeGroupState", state});
                QueuePending(PendingForNextGeneration, MakePendingHandle(*ev), routingBudget);
                return;
            }
            if (!reachesAuthority) {
                // the group relies on its part in the single pile, and writes reaching other parts only would be lost
                YDB_LOG_DEBUG("Request waits for the pile of the authority part",
                    {"marker", "BPB07"},
                    {"groupId", GroupId},
                    {"groupGeneration", Info->GroupGeneration},
                    {"bridgeGroupState", state});
                QueuePending(PendingForNextGeneration, MakePendingHandle(*ev), routingBudget);
                return;
            }

            const TEvent& originalRequest = *ev->Get();
            auto request = makeRequest();
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
                std::get<TRequest::TGetState>(request->State).DeferredPiles = std::move(deferredGetPiles);
                if (probeStandby) {
                    SendQuery(request, initialGetPileId, MakeGetSubrequest(originalRequest), {.IsStandbyGet = true});
                }
            }

            YDB_LOG_DEBUG("New request",
                {"marker", "BPB00"},
                {"requestId", request->RequestId},
                {"groupId", GroupId},
                {"groupGeneration", request->Info->GroupGeneration},
                {"bridgeGroupState", request->Info->Group->GetBridgeGroupState()},
                {"request", originalRequest});

            for (auto& [bridgePileId, eventToSend] : subrequests) {
                SendQuery(request, bridgePileId, std::move(eventToSend));
            }
            for (auto& [bridgePileId, eventToSend] : backgroundWrites) {
                IssueBackgroundWrite(request, bridgePileId, std::move(eventToSend));
            }
            for (TGroupId targetGroupId : garbageHeldBack) {
                ReportStandbyLoss(request.get(), targetGroupId, false);
            }
        }

        void SendQuery(std::shared_ptr<TRequest> request, TBridgePileId bridgePileId, std::unique_ptr<IEventBase> ev,
                TRequestPayload&& payload = {}, TActorId replyTo = {}) {
            const auto *groupPileInfo = NBridge::GetGroupPile(request->Info->Group->GetBridgeGroupState(),
                bridgePileId);
            Y_ABORT_UNLESS(groupPileInfo);
            const auto groupId = TGroupId::FromProto(groupPileInfo, &NKikimrBridge::TGroupState::TPile::GetGroupId);

            auto *common = dynamic_cast<TEvBlobStorage::TEvRequestCommon*>(ev.get());
            Y_ABORT_UNLESS(common);
            common->ForceGroupGeneration = groupPileInfo->GetGroupGeneration();

            YDB_LOG_DEBUG("New subrequest",
                {"marker", "BPB03"},
                {"requestId", request->RequestId},
                {"bridgePileId", bridgePileId},
                {"request", ev->ToString()},
                {"cookie", LastRequestCookie + 1},
                {"groupPileInfo", *groupPileInfo});

            // allocate cookie for this specific request and bind it to the common one
            const ui64 cookie = ++LastRequestCookie;
            const auto [it, inserted] = RequestsInFlight.try_emplace(cookie, request, request->BridgeInfo,
                request->BridgeInfo->GetPile(bridgePileId), groupId, std::move(payload));
            Y_DEBUG_ABORT_UNLESS(inserted);
            const auto [it1, inserted1] = request->CookiesInFlight.insert(cookie);
            Y_DEBUG_ABORT_UNLESS(inserted1);

            DispatchSubrequest(groupId, std::move(ev), cookie, request->Span.GetTraceId(), replyTo ? replyTo : SelfId());
            ++request->ResponsesPending;
        }

        void DispatchSubrequest(TGroupId groupId, std::unique_ptr<IEventBase> ev, ui64 cookie, NWilson::TTraceId traceId,
                TActorId replyTo) {
            // send event; inline pile is served by inner proxy, as the service id of this group points to us
            if (groupId == GroupId && !InnerProxyId) {
                // the inline pile has been removed (with its DS proxy) while the request was running against the group
                // configuration having it; the subrequests the inner proxy was running got errors when it stopped, and so
                // do the ones issued afterwards (like restore writes)
                ReplyWithError(*ev, replyTo, cookie, "inline pile has been removed from the cluster");
            } else if (groupId == GroupId) {
                TActivationContext::Send(IEventHandle::New(InnerProxyId, replyTo, ev.release(), 0, cookie, nullptr, std::move(traceId)));
            } else {
                SendToBSProxy(replyTo, groupId, ev.release(), cookie, std::move(traceId));
            }
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Background writes to HOT_STANDBY piles

        // the writes HOT_STANDBY piles get in background, along with their results
#define BACKGROUND_WRITES(XX) \
        XX(TEvBlobStorage::TEvPut, TEvBlobStorage::TEvPutResult) \
        XX(TEvBlobStorage::TEvBlock, TEvBlobStorage::TEvBlockResult) \
        XX(TEvBlobStorage::TEvPatch, TEvBlobStorage::TEvPatchResult) \
        XX(TEvBlobStorage::TEvCollectGarbage, TEvBlobStorage::TEvCollectGarbageResult) \
        // END

        template<typename TEvent>
        static constexpr bool IsBackgroundWriteResult = false
#define RESULT_TYPE(REQUEST, RESULT) || std::is_same_v<TEvent, RESULT>
            BACKGROUND_WRITES(RESULT_TYPE)
#undef RESULT_TYPE
            ;

        // call the function with the background write of its actual type
        template<typename TCallback>
        static auto VisitBackgroundWrite(const IEventBase& ev, TCallback&& callback) {
            switch (ev.Type()) {
#define VISIT_WRITE(REQUEST, RESULT) case REQUEST::EventType: return callback(static_cast<const REQUEST&>(ev));
                BACKGROUND_WRITES(VISIT_WRITE)
#undef VISIT_WRITE
                default:
                    Y_ABORT("unexpected background write type");
            }
        }

        static std::unique_ptr<IEventBase> CloneBackgroundWrite(const IEventBase& ev) {
            return VisitBackgroundWrite(ev, [](const auto& write) -> std::unique_ptr<IEventBase> {
                return std::make_unique<std::decay_t<decltype(write)>>(TEvBlobStorage::CloneEventPolicy, write);
            });
        }

        // the memory the write holds while this proxy owns it; the message itself is counted as 1 KiB
        static ui64 GetBackgroundWriteBytes(const IEventBase& ev) {
            return 1024 + VisitBackgroundWrite(ev, [](const auto& write) -> ui64 {
                using T = std::decay_t<decltype(write)>;
                if constexpr (std::is_same_v<T, TEvBlobStorage::TEvPut>) {
                    return write.Buffer.size();
                } else if constexpr (std::is_same_v<T, TEvBlobStorage::TEvPatch>) {
                    ui64 bytes = 0;
                    for (ui64 i = 0; i < write.DiffCount; ++i) {
                        bytes += write.Diffs[i].Buffer.size();
                    }
                    return bytes;
                } else if constexpr (std::is_same_v<T, TEvBlobStorage::TEvCollectGarbage>) {
                    return write.Keep ? write.Keep->size() * sizeof(TLogoBlobID) : 0;
                } else {
                    return 0;
                }
            });
        }

        // the part of the group in the pile with the configuration this proxy has now
        const NKikimrBridge::TGroupState::TPile *FindPart(TBridgePileId bridgePileId) const {
            return NBridge::GetGroupPile(Info->Group->GetBridgeGroupState(), bridgePileId);
        }

        static TGroupId GetPartGroupId(const NKikimrBridge::TGroupState::TPile& part) {
            return TGroupId::FromProto(&part, &NKikimrBridge::TGroupState::TPile::GetGroupId);
        }

        // the part of the pile still takes background writes with the configuration this proxy has now
        bool TakesBackgroundWrites(TBridgePileId bridgePileId) const {
            const auto& state = Info->Group->GetBridgeGroupState();
            const auto *pile = BridgeInfo->FindPile(bridgePileId);
            return pile && pile->State == TClusterState::HOT_STANDBY && FindPart(bridgePileId) &&
                bridgePileId != NBridge::GetAuthorityPileId(state);
        }

        void IssueBackgroundWrite(const std::shared_ptr<TRequest>& request, TBridgePileId bridgePileId,
                std::unique_ptr<IEventBase> ev) {
            const ui64 bytes = GetBackgroundWriteBytes(*ev);
            if (static_cast<ui64>(Max<i64>(StandbyBytesInFlight->Val(), 0)) + bytes >
                    static_cast<ui64>(Max<i64>(StandbyMaxBytesInFlight, 0))) {
                // the standby can't keep up (or is cut off while still in HOT_STANDBY); holding more would only grow
                // memory of every node, while the rejoin recovers the write anyway
                YDB_LOG_INFO("Background write dropped over budget",
                    {"marker", "BPB11"},
                    {"groupId", GroupId},
                    {"bridgePileId", bridgePileId},
                    {"bytes", bytes},
                    {"bytesInFlight", StandbyBytesInFlight->Val()},
                    {"maxBytesInFlight", static_cast<i64>(StandbyMaxBytesInFlight)});
                ++*StandbyWritesDropped;
                if (const auto *part = FindPart(bridgePileId)) {
                    ReportStandbyLoss(request.get(), GetPartGroupId(*part), IsDataWrite(*ev));
                }
                return;
            }
            BackgroundBytesHeld += bytes;
            *StandbyBytesInFlight += bytes;
            ++*StandbyWritesSent;
            SendBackgroundWrite(TBackgroundWrite{
                .BridgePileId = bridgePileId,
                .Request = request,
                .Event = std::move(ev),
                .Bytes = bytes,
            }, request->Span.GetTraceId());
        }

        void SendBackgroundWrite(TBackgroundWrite&& write, NWilson::TTraceId traceId = {}) {
            const auto *part = FindPart(write.BridgePileId);
            Y_ABORT_UNLESS(part);
            const auto groupId = GetPartGroupId(*part);
            write.TargetGroupId = groupId;
            auto ev = CloneBackgroundWrite(*write.Event);
            auto *common = dynamic_cast<TEvBlobStorage::TEvRequestCommon*>(ev.get());
            Y_ABORT_UNLESS(common);
            common->ForceGroupGeneration = write.SentGeneration = part->GetGroupGeneration();
            common->RestartCounter = write.Restarts;

            const ui64 cookie = ++LastRequestCookie;
            YDB_LOG_DEBUG("New background write",
                {"marker", "BPB12"},
                {"groupId", GroupId},
                {"bridgePileId", write.BridgePileId},
                {"request", ev->ToString()},
                {"cookie", cookie},
                {"restarts", write.Restarts},
                {"groupPileInfo", *part});
            const auto [it, inserted] = BackgroundWritesInFlight.emplace(cookie, std::move(write));
            Y_DEBUG_ABORT_UNLESS(inserted);
            DispatchSubrequest(groupId, std::move(ev), cookie, std::move(traceId), SelfId());
        }

        void FinishBackgroundWrite(TBackgroundWrite& write) {
            Y_DEBUG_ABORT_UNLESS(write.Bytes <= BackgroundBytesHeld);
            BackgroundBytesHeld -= write.Bytes;
            *StandbyBytesInFlight -= write.Bytes;
        }

        template<typename TEvent>
        void HandleBackgroundWriteResult(TEventHandle<TEvent>& ev) {
            const auto it = BackgroundWritesInFlight.find(ev.Cookie);
            if (it == BackgroundWritesInFlight.end()) {
                return; // the result of a subrequest of already completed request
            }
            TBackgroundWrite write = std::move(it->second);
            BackgroundWritesInFlight.erase(it);

            const auto& msg = *ev.Get();
            if (msg.Status == NKikimrProto::RACE && write.Restarts < MaxBackgroundWriteRestarts &&
                    TakesBackgroundWrites(write.BridgePileId)) {
                ++write.Restarts;
                ++*StandbyWritesRestarted;
                if (write.SentGeneration < msg.RacingGeneration) {
                    // the part has got newer generation than this proxy knows; the configuration comes after it
                    write.WaitGeneration = msg.RacingGeneration;
                    BackgroundWritesParked.push_back(std::move(write));
                    RetryParkedBackgroundWrites(); // it may have come while the write was in flight
                } else {
                    // the proxy of the part is the one lagging behind, and it gets the configuration this proxy has
                    SendBackgroundWrite(std::move(write));
                }
            } else {
                if (msg.Status != NKikimrProto::OK) {
                    YDB_LOG_INFO("Background write lost",
                        {"marker", "BPB13"},
                        {"groupId", GroupId},
                        {"bridgePileId", write.BridgePileId},
                        {"status", msg.Status},
                        {"restarts", write.Restarts},
                        {"response", msg.ToString()});

                    ++*StandbyWritesLost;
                    ReportStandbyLoss(write);
                }
                FinishBackgroundWrite(write);
            }
            CheckStandbySeals();
        }

        // the write that may leave the standby part without the data of a blob, not just without its flags or block
        static bool IsDataWrite(const IEventBase& ev) {
            return ev.Type() == TEvBlobStorage::EvPut || ev.Type() == TEvBlobStorage::EvPatch;
        }

        // the part of HOT_STANDBY pile has missed a write, and BSC gets it reconciled
        void MarkStandbyDirty(TGroupId targetGroupId, bool data) {
            Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<NStorage::TEvNodeWardenStandbyDirty>(targetGroupId,
                data));
        }

        // The part has missed a write of the client request. A reconciliation pass started before the request has
        // finished may not find the write in the source pile either, so the loss is reported when the request is over:
        // the write is either acknowledged then, and so held by every pile in data quorum, or failed.
        void ReportStandbyLoss(TRequest *request, TGroupId targetGroupId, bool data) {
            if (request && !request->Finished) {
                if (const auto [it, inserted] = request->StandbyLosses.try_emplace(targetGroupId, data); inserted) {
                    ++StandbyLossesHeld[targetGroupId];
                } else {
                    it->second |= data;
                }
            } else {
                MarkStandbyDirty(targetGroupId, data);
            }
        }

        void ReportStandbyLoss(const TBackgroundWrite& write) {
            if (write.LossReported) {
                return;
            }
            const auto request = write.Request.lock();
            ReportStandbyLoss(request.get(), write.TargetGroupId, IsDataWrite(*write.Event));
        }

        // the request has been answered, or it is restarted as a new one
        void FinishRequest(TRequest& request) {
            Y_DEBUG_ABORT_UNLESS(!request.Finished);
            request.Finished = true;
            if (const ui64 bytes = std::exchange(request.FailoverWaitBytes, 0)) {
                *FailoverWaitBytesHeld -= bytes;
                --*FailoverWaitRequestsHeld;
            }
            for (const auto& [targetGroupId, data] : std::exchange(request.StandbyLosses, {})) {
                MarkStandbyDirty(targetGroupId, data);
                const auto it = StandbyLossesHeld.find(targetGroupId);
                Y_ABORT_UNLESS(it != StandbyLossesHeld.end());
                if (!--it->second) {
                    StandbyLossesHeld.erase(it);
                }
            }
            CheckStandbySeals();
        }

        void Handle(NStorage::TEvNodeWardenStandbySeal::TPtr ev) {
            const auto& msg = *ev->Get();
            if (const auto it = std::ranges::find_if(StandbySealRequests, [&](const auto& request) {
                    return request.Sender == ev->Sender && request.Cookie == ev->Cookie;
                }); it != StandbySealRequests.end()) {
                it->Flush |= msg.Flush; // the seal waited for is flushed
            } else {
                StandbySealRequests.push_back({
                    .TargetGroupId = msg.TargetGroupId,
                    .Generation = msg.BridgeProxyGroupGeneration,
                    .Sender = ev->Sender,
                    .Cookie = ev->Cookie,
                    .Flush = msg.Flush,
                });
            }
            CheckStandbySeals();
        }

        // With the group generation of the seal, the proxy writes to the part of the promoted pile as to the one in data
        // quorum, and the client writes it has made with older generation have their background copies here until they
        // get to the part or are reported lost, which happens when the client write is finished. The copies are resent
        // as background ones even with newer generation.
        //
        // A background write may hang with no event to tell, and the flushed seal doesn't wait for the ones whose client
        // writes are over: they are reported lost, and the part is reconciled, finding these writes in the source.
        void CheckStandbySeals() {
            std::erase_if(StandbySealRequests, [&](const TStandbySealRequest& request) {
                if (Info->GroupGeneration < request.Generation || StandbyLossesHeld.contains(request.TargetGroupId)) {
                    return false;
                }
                std::vector<TBackgroundWrite*> unresolved;
                auto collect = [&](TBackgroundWrite& write) {
                    if (write.TargetGroupId == request.TargetGroupId && !write.LossReported) {
                        unresolved.push_back(&write);
                    }
                };
                for (auto& [cookie, write] : BackgroundWritesInFlight) {
                    collect(write);
                }
                for (auto& write : BackgroundWritesParked) {
                    collect(write);
                }
                if (!unresolved.empty() && !request.Flush) {
                    return false;
                }
                bool data = false;
                for (const TBackgroundWrite *write : unresolved) {
                    if (const auto clientRequest = write->Request.lock(); clientRequest && !clientRequest->Finished) {
                        return false; // its loss could not be found in the source yet
                    }
                    data |= IsDataWrite(*write->Event);
                }
                if (!unresolved.empty()) {
                    for (TBackgroundWrite *write : unresolved) {
                        write->LossReported = true;
                    }
                    MarkStandbyDirty(request.TargetGroupId, data);
                }
                Send(request.Sender, NActors::NewEvent<NStorage::TEvNodeWardenStandbySealed>(), 0, request.Cookie);
                return true;
            });
        }

        void RetryParkedBackgroundWrites() {
            for (auto& write : std::exchange(BackgroundWritesParked, {})) {
                if (!TakesBackgroundWrites(write.BridgePileId)) {
                    // the pile has left HOT_STANDBY (or the group, its part); the part promoted is reconciled, and the
                    // sync of the one rejoining otherwise recovers what it lacks
                    ++*StandbyWritesLost;
                    ReportStandbyLoss(write);
                    FinishBackgroundWrite(write);
                } else if (const auto *part = FindPart(write.BridgePileId);
                        write.WaitGeneration <= part->GetGroupGeneration()) {
                    SendBackgroundWrite(std::move(write));
                } else {
                    BackgroundWritesParked.push_back(std::move(write));
                }
            }
            CheckStandbySeals(); // the configuration this is called on may give the generation sealed
        }

        template<typename TEvent>
        std::unique_ptr<IEventBase> PrepareEvent(const NKikimrBridge::TGroupState::TPile& pile, const TEvent& ev,
                TBridgePileId bridgePileId, bool background = false) {
            std::unique_ptr<TEvent> res;

            // Standby accepts data before its synchronization starts. Keep flags may arrive asynchronously too, so
            // forwarding collection barriers could erase data before its keep flags arrive. Defer collection to rejoin.
            const auto stage = background
                ? (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>
                    ? NKikimrBridge::TGroupState::WRITE_KEEP : NKikimrBridge::TGroupState::SYNCED)
                : pile.GetStage();

            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPut>) {
                if (!NBridge::GroupPartTakesPuts(stage)) {
                    return nullptr; // the rule is shared with BS_CONTROLLER counting the space of the group
                }
            }
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvGet>) {
                if (!GroupPartTakesGets(stage)) {
                    return nullptr;
                }
                return MakeGetSubrequest(ev);
            } else switch (stage) {
                case NKikimrBridge::TGroupState::WRITE_KEEP:
                    if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
                        if (!ev.Keep) {
                            return nullptr;
                        }
                        // allow only keep flags to be sent
                        res = NActors::MakeEventUnique<TEvBlobStorage::TEvCollectGarbage>(ev.TabletId, ev.RecordGeneration,
                            ev.PerGenerationCounter, ev.Channel, false, 0, 0, new TVector<TLogoBlobID>(*ev.Keep),
                            nullptr, ev.Deadline, true, ev.WriteSource, false, false);
                    }
                    [[fallthrough]];
                case NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP:
                    if (std::is_same_v<TEvent, TEvBlobStorage::TEvCollectGarbage>) {
                        break; // allow any garbage collection commands at this stage
                    }
                    [[fallthrough]];
                case NKikimrBridge::TGroupState::BLOCKS:
                    if (!std::is_same_v<TEvent, TEvBlobStorage::TEvBlock>) {
                        return nullptr; // allow only TEvBlock messages for this stage
                    }
                    break;

                case NKikimrBridge::TGroupState::WRITE_KEEP_BARRIER_DONOTKEEP_DATA:
                case NKikimrBridge::TGroupState::SYNCED:
                    break;

                case NKikimrBridge::TGroupState_EStage_TGroupState_EStage_INT_MIN_SENTINEL_DO_NOT_USE_:
                case NKikimrBridge::TGroupState_EStage_TGroupState_EStage_INT_MAX_SENTINEL_DO_NOT_USE_:
                    Y_ABORT();
            }

            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPut>) {
                if (bridgePileId == BridgeInfo->SelfNodePile->BridgePileId) {
                    // send this message as is
                } else if (AppData()->FeatureFlags.GetEnableInterpileTrafficOptimization()) {
                    // enable reducing interpile traffic; clone the original message rather than
                    // rebuilding it, so that fields the remote pile needs (WriteSource, DataKind)
                    // survive the trip
                    res = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TEvBlobStorage::CloneEventPolicy, ev,
                        /*reduceInterpileTraffic=*/ true);
                }
            }

            if (!res) {
                res = NActors::MakeEventUnique<TEvent>(TEvBlobStorage::CloneEventPolicy, ev);
            }

            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPut>) {
                if (background) {
                    // Compaction/import writers release their relevance token after foreground completion. Their
                    // standby copies must still reach storage after the caller has finished.
                    res->ExternalRelevanceWatcher.reset();
                }
            }

            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvAssimilate>) {
                if (Info->DecommitBlocksWrites()) {
                    // pile groups don't carry decommit state of their bridge proxy group, while this proxy blocks writes
                    // for them; let the VDisks of piles proceed with assimilation
                    res->IgnoreDecommitState = true;
                }
            }

            return res;
        }

        // The next attempt is either sent to the current group service, queued for configuration or until its backoff
        // expires, or returned for immediate dispatch after the caller finishes processing this result.
        std::unique_ptr<IEventHandle> RestartAfterGroupRace(TRequest& request, const TRequestInFlight& item,
                ui32 racingGeneration) {
            auto [handle, common] = TryMakeRestartHandle(request,
                "too many restarts of the request racing with group configuration");
            if (!handle) {
                return {};
            }
            // when the group has no part in this pile anymore, our configuration is newer than the one the
            // request was executed with
            const auto *groupPile = FindPart(item.Pile->BridgePileId);
            const ui32 myGeneration = groupPile ? groupPile->GetGroupGeneration() : Max<ui32>();

            if (Passthrough) {
                // the group is an ordinary one now (our bridged info is not updated anymore), the inner proxy
                // has its new info and serves the restarted request
                ForwardToOrdinaryProxy(*handle, *common);
            } else if (myGeneration < racingGeneration) {
                QueuePending(PendingForNextGeneration, std::move(handle), request.RoutingBudget);
            } else if (racingGeneration < myGeneration) {
                TDuration backoff;
                const auto type = TGroupID(item.GroupId).ConfigurationType();
                if (type == EGroupConfigurationType::Static || type == EGroupConfigurationType::Virtual) {
                    // Static groups wait for distributed configuration and virtual children wait for their tablet's fence.
                    constexpr ui32 maxCounter = 20;
                    constexpr double maxFactor = 6.0 / maxCounter;
                    backoff = TDuration::MicroSeconds(pow(10, Min(common->RestartCounter - 1, maxCounter) * maxFactor));
                }
                if (IsBehindAgent()) {
                    // when the group is decommitted, its service id points to the BlobDepot agent, which would take
                    // restarted request for its client's one; restart it right here then, never sending it to self, so
                    // that it is answered when the agent stops this proxy
                    if (!backoff) {
                        return std::move(handle);
                    }
                    DelayedRestarts.emplace(TActivationContext::Monotonic() + backoff,
                        TDelayedRestart{std::move(handle), request.RoutingBudget});
                    SchedulePendingCheck();
                    return {};
                }
                // The service can change to a BlobDepot agent or an ejected proxy before this retry arrives.
                const auto observer = ObserveForwardedReply(*handle, *common, /*trackDelivery=*/ true);
                handle.reset(CreateEventForBSProxy(observer.value_or(handle->Sender), GroupId, handle->ReleaseBase().Release(),
                    handle->Cookie, std::move(handle->TraceId)));
                if (backoff) {
                    TActivationContext::Schedule(backoff, handle.release());
                } else {
                    // our generation is higher than the recipient's; we have to route this message through node warden
                    // to ensure proxy's configuration gets in place
                    TActivationContext::Send(handle.release());
                }
            } else {
                // we can retry this message (obviously, we HAD request executed at incorrect generation, but
                // now generation is correct)
                Y_DEBUG_ABORT_UNLESS(NBridge::GetGroupPile(request.Info->Group->GetBridgeGroupState(),
                    item.Pile->BridgePileId)->GetGroupGeneration() < myGeneration);
                return std::move(handle);
            }
            return {};
        }

        // A remote pile failing a request may be about to leave data quorum, and the request restarted then can succeed
        // without it, while retrying the request or restarting the tablet that made it can't help before that. So the
        // pile is treated as the one that hasn't answered yet: its error is held for a limited time, and
        // RestartRequestsWaitingForPilesOut restarts the request if the pile gets out. Nothing tells that the pile is
        // going to stay, hence the time limit.
        template<typename TEvent>
        bool HoldError(TAutoPtr<TEventHandle<TEvent>>& ev, TRequestInFlight& item) {
            if constexpr (IsFullQuorumResult<TEvent>) {
                TRequest& request = *item.Request;
                const TBridgePileId bridgePileId = item.Pile->BridgePileId;
                if (ev->Get()->Status != NKikimrProto::ERROR || request.Finished ||
                        request.IsRestoring || // the write restores a blob on behalf of a read, which doesn't wait
                        !IsPileInDataQuorum(bridgePileId) || bridgePileId == BridgeInfo->SelfNodePile->BridgePileId ||
                        // the group can't do without its authority part, so the pile isn't going out
                        bridgePileId == NBridge::GetAuthorityPileId(Info->Group->GetBridgeGroupState())) {
                    return false;
                }
                const TDuration wait = TDuration::MilliSeconds(static_cast<i64>(FailoverWaitMs));
                if (!wait) {
                    return false;
                }
                if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvPutResult>) {
                    const auto& put = static_cast<const TEvBlobStorage::TEvPut&>(*request.OriginalRequest);
                    if (put.ExternalRelevanceWatcher && put.ExternalRelevanceWatcher->expired()) {
                        return false; // the sender doesn't need this write anymore
                    }
                }

                auto& common = dynamic_cast<TEvBlobStorage::TEvRequestCommon&>(*request.OriginalRequest);
                const auto now = TActivationContext::Monotonic();
                if (!common.BridgeFailoverWaitDeadline) {
                    common.BridgeFailoverWaitDeadline = GetWaitDeadline(*request.OriginalRequest, now, wait);
                }
                const TMonotonic deadline = *common.BridgeFailoverWaitDeadline;
                if (deadline <= now) {
                    return false;
                }

                if (!request.FailoverWaitBytes) {
                    ui64 bytes = 1024;
                    if constexpr (IsBackgroundWriteResult<TEvent>) {
                        bytes = GetBackgroundWriteBytes(*request.OriginalRequest);
                    }
                    if (static_cast<ui64>(Max<i64>(FailoverWaitBytesHeld->Val(), 0)) + bytes >
                            static_cast<ui64>(Max<i64>(FailoverWaitMaxBytes, 0))) {
                        ++*FailoverWaitErrorsOverBudget;
                        return false;
                    }
                    request.FailoverWaitBytes = bytes;
                    *FailoverWaitBytesHeld += bytes;
                    ++*FailoverWaitRequestsHeld;
                }

                YDB_LOG_NOTICE("Error is held as the pile may leave data quorum",
                    {"marker", "BPB14"},
                    {"requestId", request.RequestId},
                    {"groupId", item.GroupId},
                    {"bridgePileId", bridgePileId},
                    {"timeLeft", deadline - now},
                    {"response", ev->Get()->ToString()});
                ++*FailoverWaitErrorsHeld;
                HeldErrors.emplace(deadline, ev->Cookie);
                item.HeldError.reset(ev.Release());
                SchedulePendingCheck();
                return true;
            } else {
                return false;
            }
        }

        template<typename TEvent>
        void HandleProxyResult(TAutoPtr<TEventHandle<TEvent>>& ev) {
            const auto it = RequestsInFlight.find(ev->Cookie);
            if (it == RequestsInFlight.end()) {
                if constexpr (IsBackgroundWriteResult<TEvent>) {
                    HandleBackgroundWriteResult(*ev);
                }
                return; // request has already been completed, or it is a background write
            }
            auto& item = it->second;
            if (HoldError(ev, item)) {
                return;
            }
            auto& pile = *item.Pile;
            std::shared_ptr<TRequest> request = item.Request;
            std::unique_ptr<IEventHandle> redispatch; // the request restarted right here, once the bookkeeping is done

            const bool isError = ev->Get()->Status != NKikimrProto::OK && ev->Get()->Status != NKikimrProto::NODATA;

            YDB_LOG(isError ? PRI_NOTICE : PRI_DEBUG, "Intermediate response",
                {"marker", "BPB02"},
                {"requestId", request->RequestId},
                {"groupId", item.GroupId},
                {"status", ev->Get()->Status},
                {"pileState", pile.State},
                {"response", ev->Get()->ToString()});

            Y_ABORT_UNLESS(request->ResponsesPending);
            --request->ResponsesPending;

            if (!request->Finished) {
                auto *msg = ev->Get();

                if constexpr (HasStatusFlags<TEvent>) {
                    request->StatusFlags.Merge(msg->StatusFlags.Raw);
                }

                if constexpr (HasApproximateFreeSpaceShare<TEvent>) {
                    if (msg->ApproximateFreeSpaceShare) {
                        request->ApproximateFreeSpaceShare = request->ApproximateFreeSpaceShare
                            ? Min(request->ApproximateFreeSpaceShare, msg->ApproximateFreeSpaceShare)
                            : msg->ApproximateFreeSpaceShare;
                    }
                }

                if (msg->Status == NKikimrProto::RACE && !item.Payload.IsStandbyGet &&
                        item.Payload.LeaseQuery == ELeaseQuery::None) {
                    redispatch = RestartAfterGroupRace(*request, item, msg->RacingGeneration);
                    FinishRequest(*request);
                } else {
                    std::unique_ptr<TEvent> ptr(ev->Release().Release());
                    request->SubrequestTimings.emplace_back(TypeName<TEvent>(), TDuration::Seconds(item.Timer.Passed()));

                    if (auto response = request->ProcessResponse(*this, std::move(ptr), pile, item.Payload)) {
                        FixGroupId(*response);

                        auto *common = dynamic_cast<TEvBlobStorage::TEvResultCommon*>(response.get());
                        Y_ABORT_UNLESS(common);
                        Y_DEBUG_ABORT_UNLESS(common->Status != NKikimrProto::RACE);
                        const bool success = common->Status == NKikimrProto::OK
                            || (common->Status == NKikimrProto::NODATA && response->Type() == TEvBlobStorage::EvDiscoverResult);
                        auto makeSubrequestTimings = [&] {
                            return FormatList(std::views::transform(request->SubrequestTimings, [&](const auto& item) {
                                const auto& [name, duration] = item;
                                return TStringBuilder() << name << ':' << duration;
                            }));
                        };

                        YDB_LOG(success ? PRI_INFO : PRI_NOTICE, "Request finished",
                            {"marker", "BPB01"},
                            {"requestId", request->RequestId},
                            {"status", common->Status},
                            {"response", response->ToString()},
                            {"passed", TDuration::Seconds(request->Timer.Passed())},
                            {"subrequestTimings", makeSubrequestTimings()});

                        if (success) {
                            request->Span.EndOk();
                        } else if (request->Span) {
                            request->Span.EndError(common->ErrorReason);
                        }

                        SendReply(*request->OriginalRequest, request->Sender, request->Cookie, std::move(response));
                        FinishRequest(*request);
                    } else if (request->RestartNeeded && item.Payload.LeaseQuery != ELeaseQuery::None) {
                        // Falling back from a local confirmation doesn't spend a routing restart.
                        redispatch = IEventHandle::MakeUnique(SelfId(), request->Sender,
                            request->OriginalRequest.release(), 0, request->Cookie);
                        FinishRequest(*request);
                    } else if (request->RestartNeeded) {
                        YDB_LOG_INFO("Request restarted as its restoration source is out of data quorum",
                            {"marker", "BPB13"},
                            {"requestId", request->RequestId},
                            {"groupId", GroupId});
                        redispatch = TryMakeRestartHandle(*request).first;
                        FinishRequest(*request);
                    }
                }
            }

            Y_ABORT_UNLESS(request->ResponsesPending || request->Finished);

            request->CookiesInFlight.erase(it->first);
            RequestsInFlight.erase(it);

            if (request->Finished) {
                ForgetSubrequests(*request);
            }

            if (redispatch) {
                // routed right away rather than sent to self, so that it is never out of sight of this proxy, and with the
                // routing wait it has left
                Redispatch(std::move(redispatch), request->RoutingBudget);
            }
        }

        void Handle(TEvBlobStorage::TEvConfigureProxy::TPtr ev) {
            auto *msg = ev->Get();
            if (msg->Info && msg->Info->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::DONE) {
                // decommitted group has lost its piles, so there is nothing to route requests to; BlobDepot agent in front
                // of us stops us right away, and the requests we hold are answered with error then
                return;
            }
            if (InnerProxyId && msg->Info && !msg->Info->IsBridged()) {
                // the bridged cluster has been rolled back, the group is an ordinary one with the VDisks of its inline
                // pile; the inner proxy serves it as such, and so do the requests waiting here
                if (!Passthrough) {
                    YDB_LOG_INFO("Group is not bridged anymore, passing requests through",
                        {"marker", "BPB11"},
                        {"groupId", GroupId},
                        {"groupGeneration", msg->Info->GroupGeneration});
                    Passthrough = true;
                }
                Send(InnerProxyId, NActors::NewEvent<TEvBlobStorage::TEvConfigureProxy>(std::move(msg->Info), msg->NodeLayoutInfo,
                    msg->StoragePoolCounters));
                for (auto *queue : {&PendingForNextGeneration, &PendingForClusterState}) {
                    for (auto& [deadline, ev] : std::exchange(*queue, {})) {
                        ForwardToOrdinaryProxy(*ev, dynamic_cast<TEvBlobStorage::TEvRequestCommon&>(*ev->GetBase()));
                    }
                }
                return;
            }
            if (Passthrough && msg->Info) {
                // the group is bridged again (the cluster is converted once more), its inline pile is routed as before
                Y_ABORT_UNLESS(msg->Info->IsInlinePile());
                Passthrough = false;
            }
            if (InnerProxyId && msg->Info && !msg->Info->IsInlinePile()) {
                // the pile of the inline pile has been removed from the cluster along with its VDisks, the group serves
                // as bridge proxy group only now
                TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Poison, 0, InnerProxyId, SelfId(), nullptr, 0));
                InnerProxyId = {};
            }
            if (InnerProxyId) {
                // inner proxy has to see its group as an ordinary pile one
                Y_ABORT_UNLESS(!msg->Info || msg->Info->IsInlinePile());
                Send(InnerProxyId, NActors::NewEvent<TEvBlobStorage::TEvConfigureProxy>(
                    msg->Info ? msg->Info->MakeInlinePileView() : nullptr, msg->NodeLayoutInfo, msg->StoragePoolCounters));
            }
            if (!msg->Info) {
                // keep current configuration; the inner proxy (if any) waits for the new one, and subrequests are sent
                // with forced group generation anyway
                return;
            }
            auto prevInfo = std::exchange(Info, std::move(msg->Info));
            Y_ABORT_UNLESS(prevInfo);
            Y_ABORT_UNLESS(Info);
            if (prevInfo->GetStoragePoolName() != Info->GetStoragePoolName()) {
                PoolCounters = std::make_shared<TBridgeProxyPoolCounters>(Info->GetStoragePoolName());
            }
            if (prevInfo->GroupGeneration < Info->GroupGeneration) {
                RetryPending(PendingForNextGeneration);
                RetryParkedBackgroundWrites();
            }
        }

        void Handle(TEvBlobStorage::TEvBunchOfEvents::TPtr ev) {
            // puts restarted by DS proxy of the inline pile, which were started before the group got converted and
            // came back through node warden to the service of the group
            ev->Get()->Process(this);
        }

        void FixGroupId(IEventBase& ev) {
            switch (ev.Type()) {
                case TEvBlobStorage::EvPutResult:
                    const_cast<ui32&>(static_cast<TEvBlobStorage::TEvPutResult&>(ev).GroupId) = GroupId.GetRawId();
                    break;

                case TEvBlobStorage::EvGetResult:
                    const_cast<ui32&>(static_cast<TEvBlobStorage::TEvGetResult&>(ev).GroupId) = GroupId.GetRawId();
                    break;

                case TEvBlobStorage::EvRangeResult:
                    const_cast<ui32&>(static_cast<TEvBlobStorage::TEvRangeResult&>(ev).GroupId) = GroupId.GetRawId();
                    break;

                case TEvBlobStorage::EvPatchResult:
                    const_cast<TGroupId&>(static_cast<TEvBlobStorage::TEvPatchResult&>(ev).GroupId) = GroupId;
                    break;
            }
        }

#define HANDLE_REQUEST(NAME) hFunc(NAME, HandleProxyRequest)
#define HANDLE_RESULT(NAME) hFunc(NAME##Result, HandleProxyResult)

        STRICT_STFUNC(StateFunc,
            DSPROXY_ENUM_EVENTS(HANDLE_REQUEST)
            DSPROXY_ENUM_EVENTS(HANDLE_RESULT)

            hFunc(TEvBlobStorage::TEvConfigureProxy, Handle)
            hFunc(TEvBlobStorage::TEvBunchOfEvents, Handle)
            hFunc(TEvNodeWardenStorageConfig, Handle)
            hFunc(TEvBridgeProxyReadLayouts, Handle)
            hFunc(NStorage::TEvNodeWardenStandbySeal, Handle)
            hFunc(TEvCheckPendingRequests, Handle)
            cFunc(TEvents::TSystem::Poison, PassAway)
            IgnoreFunc(TEvents::TEvWakeup) // the last tick from waiting for initial configuration
        )

#undef HANDLE_RESULT
#undef HANDLE_REQUEST

        static bool IsRequest(ui32 type) {
            switch (type) {
#define REQUEST_TYPE(TYPE) case TYPE::EventType:
                DSPROXY_ENUM_EVENTS(REQUEST_TYPE)
#undef REQUEST_TYPE
                case TEvBlobStorage::EvBunchOfEvents:
                    return true;

                default:
                    return false;
            }
        }

        // the config comes from distconf, which may take forever to get it on a dynamic node unable to bind to a static
        // one; no event tells of that, so the wait is limited the same way the DS proxy limits its wait for configuration
        void CheckWaitBridgeInfoTimeout() {
            if (WaitBridgeInfoTimedOut ||
                    TActivationContext::Monotonic() < WaitBridgeInfoSince + ProxyConfigurationTimeout) {
                return;
            }
            WaitBridgeInfoTimedOut = true;
            for (auto& ev : std::exchange(PendingQ, {})) {
                if (IsRequest(ev->GetTypeRewrite())) {
                    ReplyWithError(*ev, "bridge proxy has no storage config", /*routingTimeout=*/ true);
                } else {
                    PendingQ.push_back(std::move(ev));
                }
            }
        }

        void MarkPendingReceived(IEventHandle& ev) {
            if (ev.GetTypeRewrite() == TEvBlobStorage::EvBunchOfEvents) {
                for (const auto& item : ev.Get<TEvBlobStorage::TEvBunchOfEvents>()->Bunch) {
                    MarkPendingReceived(*item);
                }
            } else if (IsRequest(ev.GetTypeRewrite())) {
                MarkReceived(dynamic_cast<TEvBlobStorage::TEvRequestCommon&>(*ev.GetBase()));
            }
        }

        STATEFN(StateWaitBridgeInfo) {
            MarkPendingReceived(*ev);
            if (ev->GetTypeRewrite() == TEvNodeWardenStorageConfig::EventType) {
                StateFunc(ev);
                Become(&TThis::StateFunc);
                // handled right here rather than sent to self, so that the requests are answered when the proxy stops
                for (auto& ev : std::exchange(PendingQ, {})) {
                    TAutoPtr<IEventHandle> handle(ev.release());
                    StateFunc(handle);
                }
            } else if (ev->GetTypeRewrite() == TEvBridgeProxyReadLayouts::EventType ||
                    ev->GetTypeRewrite() == TEvents::TSystem::Poison) {
                StateFunc(ev);
            } else if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup) {
                HandleWakeup();
                CheckWaitBridgeInfoTimeout();
            } else if (WaitBridgeInfoTimedOut && IsRequest(ev->GetTypeRewrite())) {
                ReplyWithError(*ev, "bridge proxy has no storage config");
            } else {
                PendingQ.emplace_back(ev.Release());
            }
        }
    };

    IActor *CreateBridgeProxyActor(TIntrusivePtr<TBlobStorageGroupInfo> info) {
        return new TBridgedBlobStorageProxyActor(std::move(info), TActorId());
    }

    IActor *CreateInlinePileBridgeProxyActor(TIntrusivePtr<TBlobStorageGroupInfo> info, TActorId innerProxyId) {
        return new TBridgedBlobStorageProxyActor(std::move(info), innerProxyId);
    }

} // NKikimr
