#include "data.h"
#include "coro_tx.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    class TBlobDepot::TData::TResolveDecommitActor : public TActorBootstrapped<TResolveDecommitActor> {
        struct TEvPrivate {
            enum {
                EvTxComplete = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvRetryPut,
            };
        };

        TBlobDepot* const Self;
        std::weak_ptr<TToken> Token;
        std::shared_ptr<TToken> ActorToken = std::make_shared<TToken>();
        std::deque<TEvBlobStorage::TEvAssimilateResult::TBlob> DecommitBlobs;
        THashSet<TLogoBlobID> ResolutionErrors;
        TEvBlobDepot::TEvResolve::TPtr Ev;
        TInstant Deadline = TInstant::Max(); // the one of the requesting query

        ui32 TxInFlight = 0;

        ui32 RangesInFlight = 0;

        std::deque<std::tuple<TLogoBlobID, bool>> GetQ;
        ui32 GetsInFlight = 0;
        ui32 GetBytesInFlight = 0;
        static constexpr ui32 MaxGetsInFlight = 10;
        static constexpr ui32 MaxGetBytesInFlight = 10'000'000;

        ui32 PutsInFlight = 0;

        struct TPendingPut {
            TKey Key;
            TRope Buffer;
            bool Keep;
            bool DoNotKeep;
        };
        std::deque<TPendingPut> PendingPuts;

        THashMap<TLogoBlobID, TKey> IdToKey;

        bool Finished = false;

        std::vector<TAssimilatedBlobInfo> AssimilatedBlobs;

        using TRange = std::tuple<ui64, TLogoBlobID, TLogoBlobID, bool>;
        using TScan = std::tuple<TKey, TKey, TScanFlags, bool, std::optional<TRange>>;

        class TTxPrepare : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
            TResolveDecommitActor *Actor;
            std::weak_ptr<TToken> ActorToken;
            int Index = 0;
            std::deque<TScan> Scans;
            std::optional<TScanRange> ScanRange;
            bool IssueGets;
            std::optional<TRange> IssueRangeAfter;

            // transaction-local state
            bool Progress = false;
            bool RestartTx = false;

        public:
            TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_PREPARE; }

            TTxPrepare(TResolveDecommitActor *actor, std::deque<TScan>&& scans)
                : TTransactionBase(actor->Self)
                , Actor(actor)
                , ActorToken(Actor->ActorToken)
                , Scans(std::move(scans))
            {}

            TTxPrepare(TTxPrepare& other)
                : TTransactionBase(other.Self)
                , Actor(other.Actor)
                , ActorToken(std::move(other.ActorToken))
                , Index(other.Index)
                , Scans(std::move(other.Scans))
                , ScanRange(std::move(other.ScanRange))
                , IssueGets(other.IssueGets)
                , IssueRangeAfter(std::move(other.IssueRangeAfter))
            {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                if (ActorToken.expired()) {
                    return true;
                }

                auto checkProgress = [&] {
                    if (Progress) {
                        RestartTx = true;
                        return true;
                    } else {
                        return false;
                    }
                };

                // process pending scans
                auto doScanRange = [&] {
                    auto callback = [&](const TKey& key, const TValue& value) {
                        if (IssueGets && value.GoingToAssimilate) {
                            InvokeOtherActor(*Actor, &TResolveDecommitActor::IssueGet, key.GetBlobId(), true /*mustRestoreFirst*/);
                        }
                        return true;
                    };
                    if (Self->Data->ScanRange(*ScanRange, &txc, &Progress, callback)) { // scan has been finished completely
                        ScanRange.reset();
                        if (IssueRangeAfter) {
                            auto&& [tabletId, from, to, mustRestoreFirst] = *IssueRangeAfter;
                            InvokeOtherActor(*Actor, &TResolveDecommitActor::IssueRange, tabletId, from, to, mustRestoreFirst);
                            IssueRangeAfter.reset();
                        }
                        return true;
                    } else { // some data remains
                        return false;
                    }
                };
                if (ScanRange && !doScanRange()) {
                    return checkProgress();
                }
                while (!Scans.empty()) {
                    auto& [from, to, flags, issueGets, issueRangeAfter] = Scans.front();
                    ScanRange.emplace(std::move(from), std::move(to), flags);
                    IssueGets = issueGets;
                    IssueRangeAfter = std::move(issueRangeAfter);
                    Scans.pop_front();

                    if (!doScanRange()) {
                        return checkProgress();
                    }
                }

                // process explicit items after doing all scans
                for (auto& items = Actor->Ev->Get()->Record.GetItems(); Index < items.size(); ++Index) {
                    if (const auto& item = items[Index]; item.HasExactKey()) {
                        TData::TKey key = TKey::FromBinaryKey(item.GetExactKey(), Self->Config);
                        if (!Self->Data->EnsureKeyLoaded(key, txc, &Progress)) {
                            return checkProgress();
                        }
                        const TValue *value = Self->Data->FindKey(key);
                        const bool notYetAssimilated = Self->Data->LastAssimilatedBlobId < key.GetBlobId();
                        const bool doGet = !value ? notYetAssimilated :
                            value->GoingToAssimilate ? item.GetMustRestoreFirst() : notYetAssimilated;
                        if (doGet) {
                            InvokeOtherActor(*Actor, &TResolveDecommitActor::IssueGet, key.GetBlobId(),
                                item.GetMustRestoreFirst());
                        }
                    }
                }

                return true;
            }

            void Complete(const TActorContext&) override {
                if (ActorToken.expired()) {
                    return;
                } else if (RestartTx) {
                    Self->Execute(std::make_unique<TTxPrepare>(*this));
                } else {
                    TActivationContext::Send(IEventHandle::Create(TEvPrivate::EvTxComplete, 0, Actor->SelfId(), {}, nullptr, 0));
                }
            }
        };

        class TTxDecommitBlobs : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
            THashSet<TLogoBlobID> ResolutionErrors;
            std::deque<TEvBlobStorage::TEvAssimilateResult::TBlob> DecommitBlobs;
            TEvBlobDepot::TEvResolve::TPtr Ev;

        public:
            TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_DECOMMIT_BLOBS; }

            TTxDecommitBlobs(TBlobDepot *self, THashSet<TLogoBlobID>&& resolutionErrors,
                    std::deque<TEvBlobStorage::TEvAssimilateResult::TBlob>&& decommitBlobs,
                    TEvBlobDepot::TEvResolve::TPtr ev)
                : TTransactionBase(self)
                , ResolutionErrors(std::move(resolutionErrors))
                , DecommitBlobs(std::move(decommitBlobs))
                , Ev(ev)
            {}

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                for (size_t num = 0; !DecommitBlobs.empty() && num < 10'000; DecommitBlobs.pop_front()) {
                    num += Self->Data->AddDataOnDecommit(DecommitBlobs.front(), txc, this);
                }
                return true;
            }

            void Complete(const TActorContext&) override {
                Self->Data->CommitTrash(this);
                if (DecommitBlobs.empty()) {
                    Self->Data->ExecuteTxResolve(Ev, std::move(ResolutionErrors));
                } else {
                    Self->Execute(std::make_unique<TTxDecommitBlobs>(Self, std::move(ResolutionErrors),
                        std::move(DecommitBlobs), Ev));
                }
            }
        };

    public:
        TResolveDecommitActor(TBlobDepot *self, TEvBlobDepot::TEvResolve::TPtr ev)
            : Self(self)
            , Token(self->Token)
            , Ev(ev)
        {}

        void Bootstrap() {
            if (Token.expired()) {
                return PassAway();
            }
            if (const auto& record = Ev->Get()->Record; record.HasDeadlineUs()) {
                Deadline = TInstant::MicroSeconds(record.GetDeadlineUs());
                // nobody waits for the result afterwards; this also bounds the local transactions
                Schedule(Deadline - TActivationContext::Now(), NActors::NewEvent<TEvents::TEvWakeup>());
            }

            YDB_LOG_DEBUG("TResolveDecommitActor::Bootstrap",
                {"marker", "BDT42"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie});

            std::deque<TScan> scans;

            for (const auto& item : Ev->Get()->Record.GetItems()) {
                switch (item.GetKeyDesignatorCase()) {
                    case NKikimrBlobDepot::TEvResolve::TItem::kKeyRange: {
                        if (!item.HasTabletId()) {
                            return FinishWithError(NLog::PRI_CRIT, "incorrect request: tablet id not set");
                        }

                        const ui64 tabletId = item.GetTabletId();
                        const auto& range = item.GetKeyRange();

                        TLogoBlobID minId = range.HasBeginningKey()
                            ? TKey::FromBinaryKey(range.GetBeginningKey(), Self->Config).GetBlobId()
                            : TLogoBlobID(tabletId, 0, 0, 0, 0, 0);

                        TLogoBlobID maxId = range.HasEndingKey()
                            ? TKey::FromBinaryKey(range.GetEndingKey(), Self->Config).GetBlobId()
                            : TLogoBlobID(tabletId, Max<ui32>(), Max<ui32>(), TLogoBlobID::MaxChannel,
                                TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie, TLogoBlobID::MaxPartId,
                                TLogoBlobID::MaxCrcMode);

                        if (maxId < minId) {
                            return FinishWithError(NLog::PRI_CRIT, "incorrect request: ending key goes before beginning one");
                        }

                        Y_ABORT_UNLESS(minId <= maxId);

                        if (Self->Data->LastAssimilatedBlobId < maxId) {
                            // adjust minId to skip already assimilated items in range query
                            if (minId < Self->Data->LastAssimilatedBlobId) {
                                if (item.GetMustRestoreFirst()) {
                                    scans.emplace_back(TKey(minId), TKey(*Self->Data->LastAssimilatedBlobId),
                                        EScanFlags::INCLUDE_BEGIN, true, std::nullopt);
                                }
                                minId = *Self->Data->LastAssimilatedBlobId;
                            }

                            // prepare the range first -- we must have it loaded in memory
                            scans.emplace_back(TKey(minId), TKey(maxId),
                                EScanFlags::INCLUDE_BEGIN | EScanFlags::INCLUDE_END, false,
                                std::make_tuple(tabletId, minId, maxId, item.GetMustRestoreFirst()));
                        } else if (item.GetMustRestoreFirst()) {
                            scans.emplace_back(TKey(minId), TKey(maxId),
                                EScanFlags::INCLUDE_BEGIN | EScanFlags::INCLUDE_END, true, std::nullopt);
                        }

                        break;
                    }

                    case NKikimrBlobDepot::TEvResolve::TItem::kExactKey:
                        // this would be processed inside the tx
                        break;

                    case NKikimrBlobDepot::TEvResolve::TItem::KEYDESIGNATOR_NOT_SET:
                        return FinishWithError(NLog::PRI_CRIT, "incorrect request: key designator not set");
                }
            }

            Self->Execute(std::make_unique<TTxPrepare>(this, std::move(scans)));
            ++TxInFlight;
            Become(&TThis::StateFunc);
        }

        template<typename TEvent>
        void SendBackingRequest(ui32 groupId, std::unique_ptr<TEvent> event, ui64 cookie) {
            event->IsProxySubrequest = Ev->Get()->Record.GetSkipBridgeAccountingForSubrequests();
            SendToBSProxy(SelfId(), groupId, event.release(), cookie);
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // RANGE QUERIES are for metadata only -- they scan not yet assimilated parts of the original group and do not
        // recover any data; thus they are IsIndexOnly and not MustRestoreFirst range queries

        void IssueRange(ui64 tabletId, TLogoBlobID from, TLogoBlobID to, bool mustRestoreFirst) {
            YDB_LOG_DEBUG("Going to TEvRange",
                {"marker", "BDT50"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"tabletId", tabletId},
                {"from", from},
                {"to", to},
                {"mustRestoreFirst", mustRestoreFirst});
            auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvRange>(tabletId, from, to, false, Deadline, true);
            ev->Decommission = true;
            SendBackingRequest(Self->Config.GetVirtualGroupId(), std::move(ev), mustRestoreFirst);
            ++RangesInFlight;
        }

        void Handle(TEvBlobStorage::TEvRangeResult::TPtr ev) {
            auto& msg = *ev->Get();
            YDB_LOG_DEBUG("TEvRangeResult",
                {"marker", "BDT55"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"msg", msg},
                {"getsInFlight", GetsInFlight},
                {"rangesInFlight", RangesInFlight},
                {"txInFlight", TxInFlight},
                {"putsInFlight", PutsInFlight},
                {"GetQ.size", GetQ.size()});

            if (msg.Status == NKikimrProto::OK) {
                for (const auto& r : msg.Responses) {
                    if (ev->Cookie) {
                        if (const TValue *value = Self->Data->FindKey(TKey(r.Id)); !value || value->GoingToAssimilate ||
                                Self->Data->LastAssimilatedBlobId < r.Id) {
                            IssueGet(r.Id, true /*mustRestoreFirst*/);
                        }
                    } else {
                        DecommitBlobs.push_back({r.Id, r.Keep, r.DoNotKeep});
                    }
                }
            } else {
                TStringBuilder err;
                err << "TEvRange query failed: " << NKikimrProto::EReplyStatus_Name(msg.Status);
                if (msg.ErrorReason) {
                    err << " (" << msg.ErrorReason << ')';
                }
                return FinishWithError(NLog::PRI_NOTICE, err);
            }

            Y_ABORT_UNLESS(RangesInFlight);
            --RangesInFlight;
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // GET QUERIES may contain request either just for metadata, or for the data too; in case we receive data, we
        // have to put it to BlobDepot storage

        void IssueGet(TLogoBlobID id, bool mustRestoreFirst) {
            YDB_LOG_DEBUG("Going to TEvGet",
                {"marker", "BDT86"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"blobId", id},
                {"mustRestoreFirst", mustRestoreFirst});
            GetQ.emplace_back(id, mustRestoreFirst);
            ProcessGetQueue();
        }

        static ui32 GetBytesFor(const std::tuple<TLogoBlobID, bool>& q) {
            const auto& [id, mustRestoreFirst] = q;
            return mustRestoreFirst ? id.BlobSize() : 0;
        }

        void ProcessGetQueue() {
            while (PendingPuts.empty() && !GetQ.empty() && GetsInFlight < MaxGetsInFlight &&
                    (!GetBytesInFlight || GetBytesInFlight + GetBytesFor(GetQ.front()) <= MaxGetBytesInFlight)) {
                const auto [id, mustRestoreFirst] = GetQ.front();
                ++GetsInFlight;
                const ui32 bytes = GetBytesFor(GetQ.front());
                GetBytesInFlight += bytes;
                GetQ.pop_front();
                auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGet>(id, 0, 0, Deadline,
                    NKikimrBlobStorage::EGetHandleClass::FastRead, false /*mustRestoreFirst*/,
                    !mustRestoreFirst /*isIndexOnly*/);
                ev->Decommission = true;
                SendBackingRequest(Self->Config.GetVirtualGroupId(), std::move(ev), bytes);
            }
        }

        void Handle(TEvBlobStorage::TEvGetResult::TPtr ev) {
            auto& msg = *ev->Get();
            YDB_LOG_DEBUG("TEvGetResult",
                {"marker", "BDT87"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"msg", msg},
                {"getsInFlight", GetsInFlight},
                {"rangesInFlight", RangesInFlight},
                {"txInFlight", TxInFlight},
                {"putsInFlight", PutsInFlight},
                {"GetQ.size", GetQ.size()});

            const bool startPuts = PendingPuts.empty();
            for (ui32 i = 0; i < msg.ResponseSz; ++i) {
                auto& r = msg.Responses[i];
                if (r.Status == NKikimrProto::OK) {
                    if (r.Buffer) { // wasn't index read
                        PendingPuts.push_back({TKey(r.Id), std::move(r.Buffer), r.Keep, r.DoNotKeep});
                    } else {
                        DecommitBlobs.push_back({r.Id, r.Keep, r.DoNotKeep});
                    }
                } else if (r.Status == NKikimrProto::NODATA) {
                    AssimilatedBlobs.push_back({TData::TKey(r.Id), TAssimilatedBlobInfo::TDrop{}});
                    if (AssimilatedBlobs.size() >= 10'000) {
                        IssueTxCommitAssimilatedBlob();
                    }
                } else {
                    // mark this specific key as unresolvable
                    ResolutionErrors.emplace(r.Id);
                }
            }

            Y_ABORT_UNLESS(GetsInFlight);
            Y_ABORT_UNLESS(GetBytesInFlight >= ev->Cookie);
            --GetsInFlight;
            GetBytesInFlight -= ev->Cookie;
            if (startPuts) {
                ProcessPutQueue();
            }
            ProcessGetQueue();
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // PUT QUERIES are used to store retrieved MustRestoreFirst blobs in local storage

        void ProcessPutQueue() {
            while (!PendingPuts.empty() && IssuePut(PendingPuts.front())) {
                PendingPuts.pop_front();
            }
            if (!PendingPuts.empty() && !AssimilatedBlobs.empty()) {
                IssueTxCommitAssimilatedBlob();
            }
        }

        void HandleRetryPut() {
            ProcessPutQueue();
            ProcessGetQueue();
        }

        bool IssuePut(TPendingPut& pending) {
            auto& [key, buffer, keep, doNotKeep] = pending;
            std::vector<ui8> channels(1);
            if (Self->PickChannels(NKikimrBlobDepot::TChannelKind::Data, channels)) {
                TChannelInfo& channel = Self->Channels[channels.front()];
                const auto blobSeqId = Self->TryAllocateInternalBlobSeqId(channel, buffer.size(), SelfId());
                if (!blobSeqId) {
                    Self->WaitForInternalHotWrite(buffer.size(), SelfId(), TEvPrivate::EvRetryPut);
                    return false;
                }
                const TLogoBlobID id = blobSeqId->MakeBlobId(Self->TabletID(), EBlobType::VG_DATA_BLOB, 0, buffer.size());
                YDB_LOG_DEBUG("Going to TEvPut",
                    {"marker", "BDT91"},
                    {"id", Self->GetLogId()},
                    {"sender", Ev->Sender},
                    {"cookie", Ev->Cookie},
                    {"key", key},
                    {"blobId", id});
                // This is the restore the MustRestoreFirst read asked for, so it inherits the kind of
                // the reader: the payload is user data, but a tablet reading its own log during boot
                // cannot get up until this copy lands.
                auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvPut>(TEvBlobStorage::TEvPut::TParameters{
                    .BlobId = id,
                    .Buffer = TRope(TRcBuf(buffer)),
                    .Deadline = Deadline,
                    .WriteSource = TWriteSource::BlobDepotPut,
                    .DataKind = Ev->Get()->Record.GetDataKind(),
                });
                SendBackingRequest(channel.GroupId, std::move(ev), (ui64)keep | (ui64)doNotKeep << 1);
                const bool inserted = IdToKey.try_emplace(id, std::move(key)).second;
                Y_ABORT_UNLESS(inserted);
                ++PutsInFlight;
            } else { // we couldn't restore this blob -- there was no place to write it to
                Self->ReleaseInternalHotWriteGrant(SelfId());
                ResolutionErrors.insert(key.GetBlobId());
            }
            return true;
        }

        void Handle(TEvBlobStorage::TEvPutResult::TPtr ev) {
            auto& msg = *ev->Get();

            const auto it = IdToKey.find(msg.Id);
            Y_ABORT_UNLESS(it != IdToKey.end());
            TKey key = std::move(it->second);
            IdToKey.erase(it);

            const bool keep = ev->Cookie & 1;
            const bool doNotKeep = ev->Cookie >> 1 & 1;

            YDB_LOG_DEBUG("Got TEvPutResult",
                {"marker", "BDT88"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"msg", msg},
                {"key", key},
                {"keep", keep},
                {"doNotKeep", doNotKeep},
                {"getsInFlight", GetsInFlight},
                {"rangesInFlight", RangesInFlight},
                {"txInFlight", TxInFlight},
                {"putsInFlight", PutsInFlight},
                {"GetQ.size", GetQ.size()});

            if (msg.Status != NKikimrProto::OK) { // do not reply OK to this item
                ResolutionErrors.insert(key.GetBlobId());
                // this copy won't ever get its blob bound to the key, so it doesn't hold garbage collection back anymore
                Self->ReleaseInternalBlobSeqId(TBlobSeqId::FromLogoBlobId(msg.Id));
            } else {
                AssimilatedBlobs.push_back({std::move(key), TAssimilatedBlobInfo::TUpdate{
                    TBlobSeqId::FromLogoBlobId(msg.Id), keep, doNotKeep}});
                if (!PendingPuts.empty() || AssimilatedBlobs.size() >= 10'000) {
                    IssueTxCommitAssimilatedBlob();
                }
            }

            Y_ABORT_UNLESS(PutsInFlight);
            --PutsInFlight;
        }

        void HandleTxComplete() {
            YDB_LOG_DEBUG("HandleTxComplete",
                {"marker", "BDT84"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"getsInFlight", GetsInFlight},
                {"rangesInFlight", RangesInFlight},
                {"txInFlight", TxInFlight},
                {"putsInFlight", PutsInFlight},
                {"GetQ.size", GetQ.size()});

            Y_ABORT_UNLESS(TxInFlight);
            --TxInFlight;
        }

        void CheckIfDone() {
            if (TxInFlight + RangesInFlight + GetsInFlight + GetQ.size() + PutsInFlight + PendingPuts.size() != 0) {
                return;
            }

            if (!AssimilatedBlobs.empty()) {
                return IssueTxCommitAssimilatedBlob();
            }

            Y_ABORT_UNLESS(!Finished);
            Finished = true;

            YDB_LOG_DEBUG("Request succeeded",
                {"marker", "BDT92"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"ResolutionErrors.size", ResolutionErrors.size()},
                {"DecommitBlobs.size", DecommitBlobs.size()});

            Self->Execute(std::make_unique<TTxDecommitBlobs>(Self, std::move(ResolutionErrors), std::move(DecommitBlobs), Ev));
            PassAway();
        }

        void IssueTxCommitAssimilatedBlob() {
            Self->Data->ExecuteTxCommitAssimilatedBlob(std::exchange(AssimilatedBlobs, {}), TEvPrivate::EvTxComplete,
                SelfId(), 0);
            ++TxInFlight;
        }

        void FinishWithError(NLog::EPriority prio, TString errorReason) {
            Y_ABORT_UNLESS(!Finished);
            Finished = true;

            YDB_LOG(prio, "Request failed",
                {"marker", "BDT89"},
                {"id", Self->GetLogId()},
                {"sender", Ev->Sender},
                {"cookie", Ev->Cookie},
                {"errorReason", errorReason});
            auto [response, record] = TEvBlobDepot::MakeResponseFor(*Ev, NKikimrProto::ERROR, std::move(errorReason));
            TActivationContext::Send(response.release());
            PassAway();
        }

        void PassAway() override {
            ActorToken.reset(); // pending preparation transactions must stop issuing requests
            if (!Token.expired()) {
                if (!PendingPuts.empty()) {
                    Self->CancelInternalHotWriteWait(PendingPuts.front().Buffer.size(), SelfId());
                }
                // Transactions already submitted own their copies. These copies have no transaction to bind them.
                for (const auto& [id, key] : IdToKey) {
                    Self->ReleaseInternalBlobSeqId(TBlobSeqId::FromLogoBlobId(id));
                }
                for (const auto& blob : AssimilatedBlobs) {
                    if (const auto *update = std::get_if<TAssimilatedBlobInfo::TUpdate>(&blob.Action)) {
                        Self->ReleaseInternalBlobSeqId(update->BlobSeqId);
                    }
                }
            }
            TActorBootstrapped::PassAway();
        }

        STATEFN(StateFunc) {
            if (Token.expired()) {
                return PassAway();
            }

            switch (const ui32 type = ev->GetTypeRewrite()) {
                case TEvents::TSystem::Wakeup:
                    return FinishWithError(NLog::PRI_NOTICE, "decommission resolve deadline exceeded");
                hFunc(TEvBlobStorage::TEvGetResult, Handle);
                hFunc(TEvBlobStorage::TEvRangeResult, Handle);
                hFunc(TEvBlobStorage::TEvPutResult, Handle);
                cFunc(TEvPrivate::EvTxComplete, HandleTxComplete);
                cFunc(TEvPrivate::EvRetryPut, HandleRetryPut);

                default:
                    Y_DEBUG_ABORT("unexpected event Type# %08" PRIx32, type);
                    YDB_LOG_CRIT("Unexpected event",
                        {"marker", "BDT90"},
                        {"id", Self->GetLogId()},
                        {"type", type});
                    break;
            }

            CheckIfDone();
        }
    };

    IActor *TBlobDepot::TData::CreateResolveDecommitActor(TEvBlobDepot::TEvResolve::TPtr ev) {
        return new TResolveDecommitActor(Self, ev);
    }

} // NKikimr::NBlobDepot
