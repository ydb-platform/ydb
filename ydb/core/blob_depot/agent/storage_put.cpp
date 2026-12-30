#include "agent_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT_AGENT

namespace NKikimr::NBlobDepot {

    template<>
    TBlobDepotAgent::TQuery *TBlobDepotAgent::CreateQuery<TEvBlobStorage::EvPut>(std::unique_ptr<IEventHandle> ev,
            TMonotonic received) {
        class TPutQuery : public TBlobStorageQuery<TEvBlobStorage::TEvPut> {
            const bool SuppressFooter = true;
            const bool IssueUncertainWrites = false;

            enum : ui32 { MaxS3SlowDownRetries = 100 };

            ui32 PutsInFlight = 0;
            bool PutsIssued = false;
            bool WaitingForCommitBlobSeq = false;
            bool IsInFlight = false;
            bool WrittenBeyondBarrier = false;
            NKikimrBlobDepot::TEvCommitBlobSeq CommitBlobSeq;
            TBlobSeqId BlobSeqId;
            std::optional<TS3Locator> LocatorInFlight;
            ui64 ConnectionInstanceOnStart = 0;
            ui64 PrepareS3RequestId = 0;
            bool S3PutMayArriveLate = false;
            ui32 S3SlowDownRetries = 0;
            ui64 ReservedHotWriteBytes = 0;

            NWilson::TSpan PrepareWriteS3Span;
            NWilson::TSpan WriteS3Span;
            NWilson::TSpan CommitBlobSeqSpan;

        public:
            using TBlobStorageQuery::TBlobStorageQuery;

            // Send TEvDiscardSpoiledBlobSeq with currently spoiled BlobSeqId/LocatorInFlight (whichever is set),
            // clear them, and optionally tag the message as caused by S3 SlowDown so the tablet arms its put throttle.
            void SendDiscardSpoiled(bool s3SlowDown) {
                if (!IsInFlight && !LocatorInFlight) {
                    return;
                }
                // Latch this before RemoveBlobSeqFromInFlight(), which clears IsInFlight. An id the tablet has
                // already reclaimed must not be handed back -- it no longer holds a point for it.
                const bool returnBlobSeqId = IsInFlight && !Agent.IsBlobSeqIdExpired(BlobSeqId);
                if (IsInFlight) {
                    RemoveBlobSeqFromInFlight();
                }
                NKikimrBlobDepot::TEvDiscardSpoiledBlobSeq msg;
                if (returnBlobSeqId) {
                    BlobSeqId.ToProto(msg.AddItems());
                }
                if (LocatorInFlight && ConnectionInstanceOnStart == Agent.ConnectionInstance) {
                    LocatorInFlight->ToProto(msg.AddS3Locators());
                    msg.SetS3PutMayArriveLate(S3PutMayArriveLate);
                    if (s3SlowDown) {
                        msg.SetS3SlowDown(true);
                    }
                }
                LocatorInFlight.reset();
                S3PutMayArriveLate = false;
                if (msg.ItemsSize() || msg.S3LocatorsSize()) {
                    Agent.Issue(std::move(msg), nullptr, nullptr);
                }
            }

            void OnDestroy(bool success) override {
                if (PrepareS3RequestId) {
                    Agent.TakeOverS3Preparation(PrepareS3RequestId);
                }
                if (IsInFlight || LocatorInFlight) {
                    Y_ABORT_UNLESS(!success);
                    SendDiscardSpoiled(false);
                }

                if (ReservedHotWriteBytes && Agent.IsConnected && ConnectionInstanceOnStart == Agent.ConnectionInstance) {
                    Y_DEBUG_ABORT_UNLESS((TIntrusiveListItem<TQuery, TPendingHotWriteCredit>::Empty()));
                    Agent.HotWriteCreditAvailable += std::exchange(ReservedHotWriteBytes, 0);
                    Agent.ProcessHotWriteCreditQueue();
                    // A recall may have arrived while these bytes were reserved for this PUT.
                    Agent.ReturnHotWriteCredits();
                }

                TBlobStorageQuery::OnDestroy(success);
            }

            void Initiate() override {
                if (Agent.S3BackendSettings && Agent.S3BackendSettings->HasSyncMode()) {
                    LimitS3Deadline(Request.Deadline);
                    if (CheckDeadline(TActivationContext::Monotonic())) {
                        return;
                    }
                }
                if (Request.Buffer.size() > MaxBlobSize) {
                    return EndWithError(NKikimrProto::ERROR, "blob is way too big");
                } else if (Request.Buffer.size() != Request.Id.BlobSize()) {
                    return EndWithError(NKikimrProto::ERROR, "blob size mismatch");
                } else if (!Request.Buffer) {
                    return EndWithError(NKikimrProto::ERROR, "no blob data");
                } else if (!Request.Id) {
                    return EndWithError(NKikimrProto::ERROR, "blob id is zero");
                }

                BlockChecksRemain = (1 + Request.ExtraBlockChecks.size()) * 3; // set number of tries for every block
                CheckBlocks();
            }

            void CheckBlocks() {
                bool someBlocksMissing = false;
                for (size_t i = Request.IgnoreBlock; i <= Request.ExtraBlockChecks.size(); ++i) {
                    const auto *blkp = i ? &Request.ExtraBlockChecks[i - 1] : nullptr;
                    const ui64 tabletId = blkp ? blkp->first : Request.Id.TabletID();
                    const ui32 generation = blkp ? blkp->second : Request.Id.Generation();
                    const auto status = CheckBlockForTablet(tabletId, generation);
                    if (status == NKikimrProto::OK) {
                        continue;
                    } else {
                        someBlocksMissing = true;
                    }
                }
                if (!someBlocksMissing) {
                    IssuePuts();
                }
            }

            void IssuePuts() {
                Y_ABORT_UNLESS(!PutsIssued);
                if (CheckDeadline(TActivationContext::Monotonic())) {
                    return;
                }

                auto prepare = [&] {
                    Y_ABORT_UNLESS(CommitBlobSeq.ItemsSize() == 0);
                    auto *commitItem = CommitBlobSeq.AddItems();
                    commitItem->SetKey(Request.Id.AsBinaryString());
                    if (Request.IssueKeepFlag) {
                        commitItem->SetIssueKeepFlag(true);
                    }
                    if (Request.IgnoreBlock) {
                        commitItem->SetIgnoreBlock(true);
                    }
                    for (const auto& [tabletId, generation] : Request.ExtraBlockChecks) {
                        auto *p = commitItem->AddExtraBlockChecks();
                        p->SetTabletId(tabletId);
                        p->SetGeneration(generation);
                    }
                    return commitItem;
                };

                if (const auto& s3 = Agent.S3BackendSettings; s3 && s3->HasSyncMode()) {
                    auto *commitItem = prepare();
                    commitItem->MutableS3Locator();
                    return IssueS3Put();
                }

                const auto it = Agent.ChannelKinds.find(NKikimrBlobDepot::TChannelKind::Data);
                if (it == Agent.ChannelKinds.end()) {
                    return EndWithError(NKikimrProto::ERROR, "no Data channels");
                }
                auto& kind = it->second;

                // A recall must not take this PUT's grant while it waits for a blob sequence ID.
                if (Agent.HotWriteCreditEpoch && !ReservedHotWriteBytes) {
                    const ui64 charge = Request.Buffer.size() + (SuppressFooter ? 0 : sizeof(TVirtualGroupBlobFooter));
                    if (!Agent.ReserveHotWriteCredit(this, charge, Request.FailOnSlowDown)) {
                        return;
                    }
                    ReservedHotWriteBytes = charge;
                    ConnectionInstanceOnStart = Agent.ConnectionInstance;
                }

                std::optional<TBlobSeqId> blobSeqId = kind.Allocate(Agent);
                YDB_LOG_DEBUG("Allocated BlobSeqId",
                    {"marker", "BDA21"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"blobSeqId", blobSeqId},
                    {"blobId", Request.Id});
                if (!blobSeqId) {
                    if (ReservedHotWriteBytes) {
                        LimitHotWriteCreditWait();
                    }
                    return kind.EnqueueQueryWaitingForId(this);
                }
                BlobSeqId = *blobSeqId;
                if (!IssueUncertainWrites) {
                    // small optimization -- do not put this into WritesInFlight as it will be deleted right after in
                    // this function
                    kind.WritesInFlight.insert(BlobSeqId);
                    IsInFlight = true;
                }

                YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvPut_new",
                    {"marker", "BDEV09"},
                    {"VG", Agent.VirtualGroupId},
                    {"BDT", Agent.TabletId},
                    {"G", Agent.BlobDepotGeneration},
                    {"Q", QueryId},
                    {"U.BlobId", Request.Id},
                    {"U.BufferSize", Request.Buffer.size()},
                    {"U.HandleClass", Request.HandleClass});

                auto *commitItem = prepare();
                if (ReservedHotWriteBytes) {
                    commitItem->SetHotWriteCreditEpoch(Agent.HotWriteCreditEpoch);
                    // Once admitted, the write and commit use the caller's original deadline.
                    if (Request.Deadline == TInstant::Max()) {
                        Deadline = TInstant::Max();
                        DeadlineMonotonic = TMonotonic::Max();
                    }
                }
                auto *locator = commitItem->MutableBlobLocator();
                BlobSeqId.ToProto(locator->MutableBlobSeqId());
                //locator->SetChecksum(Crc32c(Request.Buffer.data(), Request.Buffer.size()));
                locator->SetTotalDataLen(Request.Buffer.size());
                if (!SuppressFooter) {
                    locator->SetFooterLen(sizeof(TVirtualGroupBlobFooter));
                }

                TRcBuf footerData;
                if (!SuppressFooter) {
                    footerData = TRcBuf::Uninitialized(sizeof(TVirtualGroupBlobFooter));
                    auto& footer = *reinterpret_cast<TVirtualGroupBlobFooter*>(footerData.UnsafeGetDataMut());
                    memset(&footer, 0, sizeof(footer));
                    footer.StoredBlobId = Request.Id;
                }

                if (EncryptionInfo && !Request.AlreadyEncrypted) {
                    Request.Buffer = CryptPayload(Request.Buffer, Request.Id, 0);
                }
                auto put = [&](EBlobType type, TRope&& buffer) {
                    const auto& [id, groupId] = kind.MakeBlobId(Agent, BlobSeqId, type, 0, buffer.size());
                    Y_ABORT_UNLESS(!locator->HasGroupId() || locator->GetGroupId() == groupId);
                    locator->SetGroupId(groupId);
                    auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                        .BlobId = id,
                        .Buffer = std::move(buffer),
                        .Deadline = Request.Deadline,
                        .HandleClass = Request.HandleClass,
                        .Tactic = Request.Tactic,
                        .WriteSource = Request.WriteSource,
                        .DataKind = Request.DataKind,
                        .IsZeroEntry = Request.IsZeroEntry,
                    });
                    ev->ExtraBlockChecks = Request.ExtraBlockChecks;
                    if (!Request.IgnoreBlock) {
                        ev->ExtraBlockChecks.emplace_back(Request.Id.TabletID(), Request.Id.Generation());
                    }
                    YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvPut_sendToProxy",
                        {"marker", "BDEV10"},
                        {"VG", Agent.VirtualGroupId},
                        {"BDT", Agent.TabletId},
                        {"G", Agent.BlobDepotGeneration},
                        {"Q", QueryId},
                        {"blobSeqId", BlobSeqId},
                        {"groupId", groupId},
                        {"blobId", id});
                    Agent.SendToProxy(groupId, std::move(ev), this, nullptr, Span.GetTraceId());
                    Agent.BytesWritten += id.BlobSize();
                    ++PutsInFlight;
                };

                if (SuppressFooter) {
                    // write the blob as is, we don't need footer for this kind
                    put(EBlobType::VG_DATA_BLOB, std::move(Request.Buffer));
                } else if (Request.Buffer.size() + sizeof(TVirtualGroupBlobFooter) <= MaxBlobSize) {
                    // write single blob with footer
                    TRope buffer = TRope(std::move(Request.Buffer));
                    buffer.Insert(buffer.End(), std::move(footerData));
                    buffer.Compact();
                    put(EBlobType::VG_COMPOSITE_BLOB, std::move(buffer));
                } else {
                    // write data blob and blob with footer
                    put(EBlobType::VG_DATA_BLOB, std::move(Request.Buffer));
                    put(EBlobType::VG_FOOTER_BLOB, TRope(std::move(footerData)));
                }

                // The proxy owns the payload now. Keep the query metadata charged through commit.
                ReleaseCharge(Request.Id.BlobSize());

                if (IssueUncertainWrites) {
                    IssueCommitBlobSeq(true);
                }

                PutsIssued = true;
            }

            void IssueCommitBlobSeq(bool uncertainWrite) {
                auto *item = CommitBlobSeq.MutableItems(0);
                if (Agent.SupportsHotWriteCreditRefill && !Agent.HotWriteCreditInFlight &&
                        Agent.HotWriteCreditAvailable < ReservedHotWriteBytes) {
                    CommitBlobSeq.SetRefillHotWriteCredit(true);
                }
                if (uncertainWrite) {
                    item->SetUncertainWrite(true);
                } else {
                    item->ClearUncertainWrite();
                }

                YDB_LOG_DEBUG("IssueCommitBlobSeq",
                    {"marker", "BDA30"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"uncertainWrite", uncertainWrite},
                    {"msg", CommitBlobSeq});

                CommitBlobSeqSpan = NWilson::TSpan(TWilsonBlobDepot::AgentInternals, Span.GetTraceId(),
                    "BlobDepotAgent.CommitBlobSeq", NWilson::EFlags::AUTO_END);

                Agent.Issue(CommitBlobSeq, this, nullptr, CommitBlobSeqSpan.GetTraceId());
                ReservedHotWriteBytes = 0; // The commit now owns the credit, including on failure.

                Y_ABORT_UNLESS(!WaitingForCommitBlobSeq);
                WaitingForCommitBlobSeq = true;
            }

            void RemoveBlobSeqFromInFlight() {
                YDB_LOG_DEBUG("RemoveBlobSeqFromInFlight",
                    {"marker", "BDA32"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()});

                Y_ABORT_UNLESS(IsInFlight);
                IsInFlight = false;

                // find and remove the write in flight record to ensure it won't be reported upon TEvPushNotify
                // reception AND to check that it wasn't already trimmed by answering TEvPushNotifyResult
                const auto it = Agent.ChannelKinds.find(NKikimrBlobDepot::TChannelKind::Data);
                if (it == Agent.ChannelKinds.end()) {
                    return EndWithError(NKikimrProto::ERROR, "no Data channels");
                }
                auto& kind = it->second;
                const size_t numErased = kind.WritesInFlight.erase(BlobSeqId);
                Y_ABORT_UNLESS(numErased || BlobSeqId.Generation < Agent.BlobDepotGeneration ||
                    Agent.IsBlobSeqIdExpired(BlobSeqId));
            }

            void OnUpdateBlock() override {
                CheckBlocks(); // just restart request
            }

            void OnIdAllocated(bool success, const TString& errorReason) override {
                if (success) {
                    IssuePuts();
                } else {
                    EndWithError(NKikimrProto::ERROR, errorReason);
                }
            }

            void OnHotWriteCredit() override {
                IssuePuts();
            }

            void ProcessResponse(ui64 /*id*/, TRequestContext::TPtr context, TResponse response) override {
                std::visit(TOverloaded{
                    [&](TEvBlobStorage::TEvPutResult *ev) {
                        HandlePutResult(std::move(context), *ev);
                    },
                    [&](TEvBlobDepot::TEvCommitBlobSeqResult *ev) {
                        HandleCommitBlobSeqResult(std::move(context), ev->Record);
                    },
                    [&](TS3PutResult& result) {
                        S3PutMayArriveLate = result.MayArriveLate;
                        OnPutS3ObjectResponse(std::move(result.Error), result.SlowDown);
                    },
                    [&](TTabletDisconnected) {
                        EndWithError(NKikimrProto::ERROR, "BlobDepot tablet disconnected");
                    },
                    [&](TEvBlobDepot::TEvPrepareWriteS3Result *ev) {
                        HandlePrepareWriteS3Result(std::move(context), ev->Record);
                    },
                    [&](auto /*other*/) {
                        Y_ABORT("unexpected response");
                    }
                }, response);
            }

            void HandlePutResult(TRequestContext::TPtr /*context*/, TEvBlobStorage::TEvPutResult& msg) {
                YDB_LOG_DEBUG("TEvPutResult",
                    {"marker", "BDA22"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"msg", msg});

                YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvPut_resultFromProxy",
                    {"marker", "BDEV11"},
                    {"VG", Agent.VirtualGroupId},
                    {"BDT", Agent.TabletId},
                    {"G", Agent.BlobDepotGeneration},
                    {"Q", QueryId},
                    {"blobId", msg.Id},
                    {"status", msg.Status},
                    {"errorReason", msg.ErrorReason});

                if (msg.Status == NKikimrProto::OK && msg.WrittenBeyondBarrier) {
                    WrittenBeyondBarrier = true;
                }

                --PutsInFlight;
                if (msg.Status != NKikimrProto::OK) {
                    EndWithError(msg.Status, std::move(msg.ErrorReason));
                } else if (PutsInFlight) {
                    // wait for all puts to complete
                } else if (!Agent.IsConnected) {
                    // Registration may invalidate this id. Do not queue a commit on the reconnecting pipe before
                    // RegisterAgentResult has supplied the current generation and expired steps.
                    EndWithError(NKikimrProto::ERROR, "BlobDepot tablet disconnected during write");
                } else if (BlobSeqId.Generation != Agent.BlobDepotGeneration) {
                    // FIXME: although this is error now, we can handle this in the future, when BlobDepot picks records
                    // on restarts; it may have scanned written record and already updated it in its local database;
                    // however, if it did not, we can't try to commit this records as it may be already scheduled for
                    // garbage collection by the tablet
                    EndWithError(NKikimrProto::ERROR, "BlobDepot tablet was restarting during write");
                } else if (ReservedHotWriteBytes && ConnectionInstanceOnStart != Agent.ConnectionInstance) {
                    EndWithError(NKikimrProto::ERROR, "hot write credit was reclaimed after disconnect");
                } else if (Agent.IsBlobSeqIdExpired(BlobSeqId)) {
                    // we were disconnected long enough for the tablet to reclaim this id and it may already have
                    // collected the blob we have just written, so this put cannot be committed
                    EndWithError(NKikimrProto::ERROR, "BlobSeqId was reclaimed by BlobDepot while agent was disconnected");
                } else if (!IssueUncertainWrites) { // proceed to second phase
                    IssueCommitBlobSeq(false);
                    RemoveBlobSeqFromInFlight();
                } else {
                    CheckIfFinished();
                }
            }

            void HandleCommitBlobSeqResult(TRequestContext::TPtr /*context*/, NKikimrBlobDepot::TEvCommitBlobSeqResult& msg) {
                YDB_LOG_DEBUG("TEvCommitBlobSeqResult",
                    {"marker", "BDA31"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"msg", msg});

                Y_ABORT_UNLESS(WaitingForCommitBlobSeq);
                WaitingForCommitBlobSeq = false;

                Y_ABORT_UNLESS(msg.ItemsSize() == 1);
                auto& item = msg.GetItems(0);
                if (const auto status = item.GetStatus(); status != NKikimrProto::OK &&
                        (status != NKikimrProto::RACE || msg.HasBridgeGroupGeneration())) {
                    if (CommitBlobSeqSpan) {
                        CommitBlobSeqSpan.EndError(item.GetErrorReason());
                    }

                    EndWithError(item.GetStatus(), item.GetErrorReason());
                } else {
                    if (CommitBlobSeqSpan) {
                        CommitBlobSeqSpan.EndOk();
                    }

                    // it's okay to treat RACE as OK here since values are immutable in Virtual Group mode
                    CheckIfFinished();
                }
            }

            void CheckIfFinished() {
                if (!PutsInFlight && !WaitingForCommitBlobSeq) {
                    EndWithSuccess();
                }
            }

            void EndWithError(NKikimrProto::EReplyStatus status, const TString& errorReason) {
                if (BlobSeqId) {
                    YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvPut_end",
                        {"marker", "BDEV12"},
                        {"VG", Agent.VirtualGroupId},
                        {"BDT", Agent.TabletId},
                        {"G", Agent.BlobDepotGeneration},
                        {"Q", QueryId},
                        {"status", status},
                        {"errorReason", errorReason});
                }
                TBlobStorageQuery::EndWithError(status, errorReason);
            }

            void EndWithSuccess() {
                if (BlobSeqId) {
                    YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "TEvPut_end",
                        {"marker", "BDEV13"},
                        {"VG", Agent.VirtualGroupId},
                        {"BDT", Agent.TabletId},
                        {"G", Agent.BlobDepotGeneration},
                        {"Q", QueryId},
                        {"status", NKikimrProto::OK});
                }

                if (IssueUncertainWrites) { // send a notification
                    auto *item = CommitBlobSeq.MutableItems(0);
                    item->SetCommitNotify(true);
                    IssueCommitBlobSeq(false);
                }

                // ensure that blob was written not beyond the barrier, or it will be lost otherwise
                Y_ABORT_UNLESS(!WrittenBeyondBarrier);

                TBlobStorageQuery::EndWithSuccess(std::make_unique<TEvBlobStorage::TEvPutResult>(NKikimrProto::OK, Request.Id,
                    Agent.GetStorageStatusFlags(), TGroupId::FromValue(Agent.VirtualGroupId), Agent.GetApproximateFreeSpaceShare()));
            }

            ui64 GetTabletId() const override {
                return Request.Id.TabletID();
            }

            ////////////////////////////////////////////////////////////////////////////////////////////////////////////
            // writing directly to S3

            void IssueS3Put() {
                LimitS3Deadline(Request.Deadline);
                if (CheckDeadline(TActivationContext::Monotonic())) {
                    return;
                }
                NKikimrBlobDepot::TEvPrepareWriteS3 query;
                auto *item = query.AddItems();
                item->SetKey(Request.Id.AsBinaryString());
                for (const auto& [tabletId, generation] : Request.ExtraBlockChecks) {
                    auto *p = item->AddExtraBlockChecks();
                    p->SetTabletId(tabletId);
                    p->SetGeneration(generation);
                }
                item->SetLen(Request.Id.BlobSize());

                PrepareWriteS3Span = NWilson::TSpan(TWilsonBlobDepot::AgentInternals, Span.GetTraceId(),
                    "BlobDepotAgent.PrepareWriteS3", NWilson::EFlags::AUTO_END);
                if (PrepareWriteS3Span && S3SlowDownRetries) {
                    PrepareWriteS3Span.Attribute("slow_down_retry", S3SlowDownRetries);
                }

                ConnectionInstanceOnStart = Agent.ConnectionInstance;
                PrepareS3RequestId = Agent.Issue(query, this, nullptr, PrepareWriteS3Span.GetTraceId());
            }

            void HandlePrepareWriteS3Result(TRequestContext::TPtr /*context*/, NKikimrBlobDepot::TEvPrepareWriteS3Result& msg) {
#ifndef KIKIMR_DISABLE_S3_OPS
                PrepareS3RequestId = 0;
                Y_ABORT_UNLESS(msg.ItemsSize() == 1);
                const auto& item = msg.GetItems(0);
                if (item.GetStatus() == NKikimrProto::OK) {
                    LocatorInFlight = TS3Locator::FromProto(item.GetS3Locator());
                }
                if (CheckDeadline(TActivationContext::Monotonic())) {
                    return;
                }
                if (item.GetStatus() != NKikimrProto::OK) {
                    if (PrepareWriteS3Span) {
                        PrepareWriteS3Span.EndError(item.GetErrorReason());
                    }

                    return EndWithError(item.GetStatus(), item.GetErrorReason());
                }
                if (PrepareWriteS3Span) {
                    PrepareWriteS3Span.EndOk();
                }

                auto *commitItem = CommitBlobSeq.MutableItems(0);
                auto *locator = commitItem->MutableS3Locator();
                locator->CopyFrom(item.GetS3Locator());

                TString key = LocatorInFlight->MakeObjectName(Agent.S3BasePath);

                YDB_LOG_DEBUG("Starting WriteActor",
                    {"marker", "BDA54"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"key", key});

                WriteS3Span = NWilson::TSpan(TWilsonBlobDepot::AgentInternals, Span.GetTraceId(),
                    "BlobDepotAgent.WriteS3", NWilson::EFlags::AUTO_END);
                if (WriteS3Span) {
                    WriteS3Span.Attribute("size", static_cast<i64>(Request.Buffer.size()));
                }

                // Pass a copy so Request.Buffer remains intact for potential SlowDown-driven retries.
                S3PutMayArriveLate = true;
                IssueWriteS3(std::move(key), TRope(Request.Buffer), Request.Id, *LocatorInFlight);
#else
                Y_UNUSED(msg);
                Y_ABORT("S3 is not supported");
#endif
            }

            void OnPutS3ObjectResponse(std::optional<TString>&& error, bool slowDown) {
                YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "Written_to_S3",
                    {"marker", "BDEV37"},
                    {"VG", Agent.VirtualGroupId},
                    {"BDT", Agent.TabletId},
                    {"G", Agent.BlobDepotGeneration},
                    {"Q", QueryId},
                    {"blobId", Request.Id},
                    {"locator", LocatorInFlight});
                YDB_LOG_COMP(error ? PRI_WARN : PRI_DEBUG, BLOB_DEPOT_AGENT, "OnPutS3ObjectResponse",
                    {"marker", "BDA53"},
                    {"agentId", Agent.LogId},
                    {"queryId", GetQueryId()},
                    {"error", error},
                    {"slowDown", slowDown});

                if (WriteS3Span) {
                    if (error) {
                        if (slowDown) {
                            WriteS3Span.Attribute("slow_down", true);
                        }

                        WriteS3Span.EndError(*error);
                    } else {
                        WriteS3Span.EndOk();
                    }
                }

                if (ConnectionInstanceOnStart != Agent.ConnectionInstance) {
                    error = "BlobDepot tablet disconnected";
                    slowDown = false;
                    LocatorInFlight.reset(); // prevent discarding this locator
                }
                if (CheckDeadline(TActivationContext::Monotonic())) {
                    return;
                }

                if (!error) {
                    ++*Agent.S3PutsOk;
                    *Agent.S3PutBytesOk += LocatorInFlight->Len;

                    CommitBlobSeq.MutableItems(0)->SetS3PutMayArriveLate(S3PutMayArriveLate);
                    LocatorInFlight.reset();
                    IssueCommitBlobSeq(false);
                    return;
                }

                ++*Agent.S3PutsError;
                if (slowDown) {
                    ++*Agent.S3PutsSlowDown;
                }

                if (slowDown && !Request.FailOnSlowDown && S3SlowDownRetries < MaxS3SlowDownRetries) {
                    // Transparent retry: report SlowDown to the tablet via the discard message, then immediately
                    // re-issue TEvPrepareWriteS3. Pipe ordering guarantees the discard (which arms throttling) is
                    // processed before the retry, so the retry will be parked by the tablet until backoff clears.
                    YDB_LOG_TRACE_COMP(BLOB_DEPOT_EVENTS, "S3_put_slow_down",
                        {"marker", "BDEV41"},
                        {"VG", Agent.VirtualGroupId},
                        {"BDT", Agent.TabletId},
                        {"G", Agent.BlobDepotGeneration},
                        {"Q", QueryId},
                        {"locator", LocatorInFlight},
                        {"retry", S3SlowDownRetries});
                    ++S3SlowDownRetries;
                    SendDiscardSpoiled(/*s3SlowDown=*/true);
                    // Reset the per-attempt S3Locator from CommitBlobSeq so HandlePrepareWriteS3Result repopulates it.
                    if (CommitBlobSeq.ItemsSize()) {
                        CommitBlobSeq.MutableItems(0)->ClearS3Locator();
                    }
                    IssueS3Put();
                    return;
                }

                if (slowDown) {
                    // Either fail-fast was requested or we ran out of retries. Discard the spoiled locator with the
                    // SlowDown flag so other agents still get throttled, then fail the query.
                    SendDiscardSpoiled(/*s3SlowDown=*/true);
                    const TString reason = Request.FailOnSlowDown
                        ? TString("SlowDown")
                        : TStringBuilder() << "too many S3 SlowDown retries: " << *error;
                    EndWithError(NKikimrProto::ERROR, reason);
                    return;
                }

                // Generic (non-SlowDown) error: LocatorInFlight is not reset here on purpose -- OnDestroy will
                // generate a spoiled blob message to the tablet.
                EndWithError(NKikimrProto::ERROR, TStringBuilder() << "failed to put object to S3: " << *error);
            }
        };

        return new TPutQuery(*this, std::move(ev), received);
    }

} // NKikimr::NBlobDepot
