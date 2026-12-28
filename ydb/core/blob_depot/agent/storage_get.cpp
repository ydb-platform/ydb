#include "agent_impl.h"
#include "blob_mapping_cache.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    template<>
    TBlobDepotAgent::TQuery *TBlobDepotAgent::CreateQuery<TEvBlobStorage::EvGet>(std::unique_ptr<IEventHandle> ev,
            TMonotonic received) {
        class TGetQuery : public TBlobStorageQuery<TEvBlobStorage::TEvGet> {
            std::unique_ptr<TEvBlobStorage::TEvGetResult> Response;
            ui32 AnswersRemain;
            const bool IsIndexOnly = Request.IsIndexOnly || Request.PhantomCheck; // the index is enough to find a phantom
            // The response waits for these blocks, but the reads do not. A query confirms one block at a time.
            std::vector<ui64> BlocksToConfirm;

            struct TBridgeLookup : TRequestContext {
                std::vector<bool> Found;
                explicit TBridgeLookup(size_t count) : Found(count) {}
            };

            struct TResolveKeyContext : TRequestContext {
                ui32 QueryIdx;

                TResolveKeyContext(ui32 queryIdx)
                    : QueryIdx(queryIdx)
                {}
            };

        public:
            using TBlobStorageQuery::TBlobStorageQuery;

            void Initiate() override {
                // Blocked generation never decreases, so the cached one is enough to reject a reader or to satisfy a
                // forced block. The opposite answers have to come from the tablet.
                if (const auto& blk = Request.ReaderTabletData) {
                    if (blk->Generation <= GetKnownBlock(blk->Id)) {
                        return EndWithError(NKikimrProto::BLOCKED, "block race detected");
                    }
                    BlocksToConfirm.push_back(blk->Id);
                }
                if (const auto& blk = Request.ForceBlockTabletData; blk && GetKnownBlock(blk->Id) < blk->Generation &&
                        (BlocksToConfirm.empty() || BlocksToConfirm.back() != blk->Id)) {
                    BlocksToConfirm.push_back(blk->Id);
                }
                if (!BlocksToConfirm.empty()) {
                    ConfirmBlock(BlocksToConfirm.back());
                }

                if (IS_LOG_PRIORITY_ENABLED(NLog::PRI_TRACE, NKikimrServices::BLOB_DEPOT_EVENTS)) {
                    for (ui32 i = 0; i < Request.QuerySize; ++i) {
                        const auto& q = Request.Queries[i];
                        YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvGet_new",
                            {"marker", "BDEV19"},
                            {"VG", Agent.VirtualGroupId},
                            {"BDT", Agent.TabletId},
                            {"G", Agent.BlobDepotGeneration},
                            {"Q", QueryId},
                            {"U.BlobId", q.Id},
                            {"U.Shift", q.Shift},
                            {"U.Size", q.Size},
                            {"U.MustRestoreFirst", Request.MustRestoreFirst},
                            {"U.IsIndexOnly", Request.IsIndexOnly});
                    }
                }

                Response = std::make_unique<TEvBlobStorage::TEvGetResult>(NKikimrProto::OK, Request.QuerySize,
                    TGroupId::FromValue(Agent.VirtualGroupId));
                AnswersRemain = Request.QuerySize;

                NKikimrBlobDepot::TEvResolve bridgeResolve;
                for (ui32 i = 0; i < Request.QuerySize; ++i) {
                    auto& query = Request.Queries[i];

                    auto& response = Response->Responses[i];
                    response.Id = query.Id;
                    response.Shift = query.Shift;
                    response.RequestedSize = query.Size;

                    TString blobId = query.Id.AsBinaryString();
                    if (Agent.ManagedBridgeChild) {
                        // Bridge reads carry current collect flags, which can change without a new value chain.
                        auto *item = bridgeResolve.AddItems();
                        item->SetExactKey(std::move(blobId));
                        item->SetCookie(i);
                        item->SetMustRestoreFirst(Request.MustRestoreFirst);
                    } else if (const TResolvedValue *value = Agent.BlobMappingCache.ResolveKey(blobId, this,
                            std::make_shared<TResolveKeyContext>(i), Request.MustRestoreFirst, Request.DataKind)) {
                        if (!ProcessSingleResult(i, value)) {
                            return; // error occured
                        }
                    } else {
                        YDB_LOG_DEBUG("Resolve pending",
                            {"marker", "BDA29"},
                            {"agentId", Agent.LogId},
                            {"queryId", GetQueryId()},
                            {"queryIdx", i},
                            {"blobId", query.Id});
                    }
                }

                if (bridgeResolve.ItemsSize()) {
                    SetResolveParameters(bridgeResolve, Request.DataKind);
                    Agent.Issue(std::move(bridgeResolve), this, std::make_shared<TBridgeLookup>(Request.QuerySize));
                }
                CheckAndFinish();
            }

            void OnBlockConfirmed(ui32 blockedGeneration) override {
                const ui64 tabletId = BlocksToConfirm.back();
                if (const auto& blk = Request.ReaderTabletData; blk && blk->Id == tabletId &&
                        blk->Generation <= blockedGeneration) {
                    return EndWithError(NKikimrProto::BLOCKED, "block race detected");
                }
                if (const auto& blk = Request.ForceBlockTabletData; blk && blk->Id == tabletId &&
                        blockedGeneration < blk->Generation) {
                    // this can happen only in distributed storage, but not possible in BlobDepot
                    return EndWithError(NKikimrProto::ERROR, TStringBuilder() << "incorrect blocked generation"
                        " provided for ForceBlockTabletData in TEvGet query to BlobDepot"
                        << " Id# " << blk->Id << " required Generation# " << blk->Generation
                        << " actual Generation# " << blockedGeneration);
                }
                BlocksToConfirm.pop_back();
                if (BlocksToConfirm.empty()) {
                    CheckAndFinish();
                } else {
                    ConfirmBlock(BlocksToConfirm.back());
                }
            }

            bool ProcessSingleResult(ui32 queryIdx, const TKeyResolved& result) {
                YDB_LOG_DEBUG("ProcessSingleResult",
                    {"marker", "BDA27"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"queryIdx", queryIdx},
                    {"result", result});

                auto& r = Response->Responses[queryIdx];
                Y_ABORT_UNLESS(r.Status == NKikimrProto::UNKNOWN);
                if (result.Error()) {
                    r.Status = NKikimrProto::ERROR;
                    --AnswersRemain;
                } else if (const TResolvedValue *value = result.GetResolvedValue(); !value) {
                    r.Status = NKikimrProto::NODATA;
                    --AnswersRemain;
                } else if (IsIndexOnly && !(Agent.ManagedBridgeChild && Request.MustRestoreFirst)) {
                    r.Status = NKikimrProto::OK;
                    --AnswersRemain;
                } else {
                    Y_ABORT_UNLESS(Request.MustRestoreFirst <= value->ReliablyWritten);
                    const auto& query = Request.Queries[queryIdx];
                    if (query.Shift >= query.Id.BlobSize()) {
                        EndWithError(NKikimrProto::ERROR, "GET offset is outside the blob");
                        return false;
                    }
                    const ui32 available = query.Id.BlobSize() - query.Shift;
                    TReadArg arg{
                        *value,
                        Request.GetHandleClass,
                        Request.MustRestoreFirst,
                        query.Shift,
                        query.Size ? Min(query.Size, available) : available,
                        queryIdx,
                        Request.ReaderTabletData,
                        query.Id.AsBinaryString(),
                        Request.DataKind,
                    };
                    TString error;
                    const bool success = IssueRead(std::move(arg), error);
                    if (!success) {
                        EndWithError(NKikimrProto::ERROR, std::move(error));
                        return false;
                    }
                }
                return true;
            }

            void OnRead(ui64 tag, TReadOutcome&& outcome) override {
                YDB_LOG_DEBUG("OnRead",
                    {"marker", "BDA35"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"tag", tag},
                    {"outcome", outcome});

                auto& resp = Response->Responses[tag];
                Y_ABORT_UNLESS(resp.Status == NKikimrProto::UNKNOWN);
                std::visit(TOverloaded{
                    [&](TReadOutcome::TOk& ok) {
                        resp.Status = NKikimrProto::OK;
                        if (!IsIndexOnly) {
                            resp.Buffer = std::move(ok.Data);
                        }
                    },
                    [&](TReadOutcome::TNodata& /*nodata*/) {
                        resp.Status = NKikimrProto::NODATA;
                    },
                    [&](TReadOutcome::TError& error) {
                        resp.Status = error.Status;
                        if (Response->ErrorReason) {
                            Response->ErrorReason += ", ";
                        }
                        Response->ErrorReason += error.ErrorReason;
                    }
                }, outcome.Value);
                --AnswersRemain;
                CheckAndFinish();
            }

            void CheckAndFinish() {
                if (!AnswersRemain && Response && BlocksToConfirm.empty()) {
                    if (!IsIndexOnly) {
                        for (size_t i = 0, count = Response->ResponseSz; i < count; ++i) {
                            const auto& item = Response->Responses[i];
                            if (item.Status == NKikimrProto::OK) {
                                const ui32 available = item.Id.BlobSize() - Min(item.Id.BlobSize(), item.Shift);
                                Y_VERIFY_S(item.Buffer.size() == (item.RequestedSize ? Min(item.RequestedSize, available) : available),
                                    "Id# " << item.Id << " Shift# " << item.Shift << " RequestedSize# " << item.RequestedSize
                                    << " Buffer.size# " << item.Buffer.size());
                            }
                        }
                    }
                    EndWithSuccess();
                }
            }

            void EndWithSuccess() {
                for (ui32 i = 0; Request.PhantomCheck && i < Response->ResponseSz; ++i) {
                    auto& r = Response->Responses[i];
                    r.LooksLikePhantom = r.Status == NKikimrProto::NODATA;
                }
                TraceResponse(std::nullopt);
                TBlobStorageQuery::EndWithSuccess(std::move(Response));
            }

            void EndWithError(NKikimrProto::EReplyStatus status, const TString& errorReason) {
                TraceResponse(status);
                TBlobStorageQuery::EndWithError(status, errorReason);
            }

            void TraceResponse(std::optional<NKikimrProto::EReplyStatus> status) {
                if (Response && IS_LOG_PRIORITY_ENABLED(NLog::PRI_TRACE, NKikimrServices::BLOB_DEPOT_EVENTS)) {
                    for (ui32 i = 0; i < Response->ResponseSz; ++i) {
                        const auto& r = Response->Responses[i];
                        YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvGet_end",
                            {"marker", "BDEV20"},
                            {"VG", Agent.VirtualGroupId},
                            {"BDT", Agent.TabletId},
                            {"G", Agent.BlobDepotGeneration},
                            {"Q", QueryId},
                            {"blobId", r.Id},
                            {"shift", r.Shift},
                            {"requestedSize", r.RequestedSize},
                            {"status", status.value_or(r.Status)},
                            {"Buffer.size", r.Buffer.size()});
                    }
                }
            }

            void HandleBridgeLookup(ui64 requestId, std::shared_ptr<TBridgeLookup> lookup,
                    const NKikimrBlobDepot::TEvResolveResult& record) {
                if (record.GetStatus() != NKikimrProto::OK && record.GetStatus() != NKikimrProto::OVERRUN) {
                    return EndWithError(record.GetStatus(), record.GetErrorReason());
                }
                for (const auto& item : record.GetResolvedKeys()) {
                    const ui64 i = item.GetCookie();
                    Y_ABORT_UNLESS(item.HasCookie() && i < lookup->Found.size() && !lookup->Found[i]);
                    lookup->Found[i] = true;
                    auto& response = Response->Responses[i];
                    response.Keep = item.GetKeepState() == NKikimrBlobDepot::Keep;
                    response.DoNotKeep = item.GetKeepState() == NKikimrBlobDepot::DoNotKeep;
                    if (item.HasErrorReason()) {
                        if (!ProcessSingleResult(i, TKeyResolved(TKeyResolved::ResolutionError, item.GetErrorReason()))) {
                            return;
                        }
                    } else if (item.ValueChainSize()) {
                        const TResolvedValue value(item);
                        if (!ProcessSingleResult(i, &value)) {
                            return;
                        }
                    } else if (!ProcessSingleResult(i, nullptr)) {
                        return;
                    }
                }
                if (record.GetStatus() == NKikimrProto::OVERRUN) {
                    Agent.RegisterRequest(requestId, this, std::move(lookup), {}, true);
                    return;
                }
                for (ui32 i = 0; i != lookup->Found.size(); ++i) {
                    if (!lookup->Found[i]) {
                        Response->Responses[i].Status = NKikimrProto::NODATA;
                        --AnswersRemain;
                    }
                }
                CheckAndFinish();
            }

            void ProcessResponse(ui64 id, TRequestContext::TPtr context, TResponse response) override {
                if (auto *p = std::get_if<TKeyResolved>(&response)) {
                    ProcessSingleResult(context->Obtain<TResolveKeyContext>().QueryIdx, *p);
                    CheckAndFinish();
                } else if (auto *p = std::get_if<TEvBlobStorage::TEvGetResult*>(&response)) {
                    TQuery::HandleGetResult(context, **p);
                } else if (auto *p = std::get_if<TEvBlobDepot::TEvResolveResult*>(&response)) {
                    if (auto lookup = std::dynamic_pointer_cast<TBridgeLookup>(context)) {
                        HandleBridgeLookup(id, std::move(lookup), (*p)->Record);
                    } else {
                        TQuery::HandleResolveResult(context, **p);
                    }
                } else if (std::holds_alternative<TTabletDisconnected>(response)) {
                    if (dynamic_cast<TBridgeLookup*>(context.get())) {
                        EndWithError(NKikimrProto::ERROR, "BlobDepot tablet disconnected during resolve");
                    } else if (auto *resolveContext = dynamic_cast<TResolveKeyContext*>(context.get())) {
                        YDB_LOG_DEBUG("TTabletDisconnected",
                            {"marker", "BDA26"},
                            {"agentId", Agent.LogId},
                            {"queryId", GetQueryId()},
                            {"queryIdx", resolveContext->QueryIdx});
                        Response->Responses[resolveContext->QueryIdx].Status = NKikimrProto::ERROR;
                        --AnswersRemain;
                        CheckAndFinish();
                    } else {
                        TQuery::HandleResolveDisconnected(context);
                    }
                } else {
                    Y_ABORT();
                }
            }

            ui64 GetTabletId() const override {
                ui64 value = 0;
                for (ui32 i = 0; i < Request.QuerySize; ++i) {
                    auto& req = Request.Queries[i];
                    if (value && value != req.Id.TabletID()) {
                        return 0;
                    }
                    value = req.Id.TabletID();
                }
                return value;
            }
        };

        return new TGetQuery(*this, std::move(ev), received);
    }

} // NKikimr::NBlobDepot
