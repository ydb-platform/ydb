#include "blob_depot_tablet.h"
#include "data.h"
#include "s3.h"
#include "schema.h"

#define YDB_LOG_THIS_FILE_COMPONENT BLOB_DEPOT

namespace NKikimr::NBlobDepot {

    void TBlobDepot::ReplyToS3EmptyChecks() {
        if (PendingS3EmptyChecks.empty() || !Data->IsLoaded()) {
            return;
        }
        // The detached generation recovers staged and unfinished PUTs as watches or trash.
        // After a watch retires, periodic scans still collect late PUTs at the original destination.
        const bool empty = !Config.HasS3BackendSettings() && Data->RefCountS3.empty() &&
            Data->PublishedRetriedS3Puts.empty() && Data->InFlightTrashS3.empty() &&
            !S3Manager->GetTotalS3TrashObjects() && !S3Manager->NumPutWatches && !S3Manager->NextOrphanScan;
        for (auto& response : PendingS3EmptyChecks) {
            response->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record.SetS3Empty(empty);
            TActivationContext::Send(response.release());
        }
        PendingS3EmptyChecks.clear();
    }

    void TBlobDepot::RevokeBlockLeases() {
        const auto now = TActivationContext::Monotonic();
        for (auto& [nodeId, agent] : Agents) {
            if (!agent.Connection || agent.Connection->GuardedReads) {
                continue;
            }
            const auto& connection = *agent.Connection;
            if (connection.BlockLeaseUntil > now) {
                RecommissionLeases.emplace(connection.BlockLeaseUntil, nodeId);
            }

            // Switch existing connections to the same read checks as new registrations.
            // Only a holder of an outstanding lease needs to delay preparation.
            const ui64 id = ++agent.LastRequestId;
            agent.PushCallbacks.emplace(id, [this](TEvBlobDepot::TEvPushNotifyResult::TPtr ev) {
                if (ev->Get()->Record.GetBlockLeasesRevoked()) {
                    auto& connection = *GetAgent(ev->Recipient).Connection;
                    connection.GuardedReads = true;
                    if (RecommissionLeases.erase({connection.BlockLeaseUntil, connection.NodeId})) {
                        ReplyToRecommissionChecks();
                    }
                }
            });
            auto ev = std::make_unique<TEvBlobDepot::TEvPushNotify>();
            ev->Record.SetRevokeBlockLeases(true);
            TActivationContext::Send(new IEventHandle(connection.AgentId, connection.PipeServerId, ev.release(), 0, id));
        }
    }

    void TBlobDepot::OnRecommissionLeasesExpired(TAutoPtr<IEventHandle> ev) {
        if (RecommissionLeaseTimer.Consume(ev->Cookie)) {
            ReplyToRecommissionChecks();
        }
    }

    void TBlobDepot::OnRecommissionCopyComplete() {
        class TTxSeal : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
        public:
            explicit TTxSeal(TBlobDepot* self)
                : TTransactionBase(self)
            {}

            TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_APPLY_CONFIG; }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                Y_ABORT_UNLESS(Self->RecommissionClosing);
                NIceDb::TNiceDb db(txc.DB);
                db.Table<Schema::Config>().Key(Schema::Config::Key::Value).Update(
                    NIceDb::TUpdate<Schema::Config::RecommissionedGeneration>(Self->Config.GetRecommissionGeneration()));
                return true;
            }

            void Complete(const TActorContext&) override {
                Self->RecommissionSealed = true;
                Self->JsonHandler.Invalidate();
                Self->ReplyToRecommissionChecks();
            }
        };
        Execute(std::make_unique<TTxSeal>(this));
    }

    void TBlobDepot::ReplyToRecommissionChecks() {
        if (PendingRecommissionChecks.empty() || !DecommitCompleted || !Data->IsLoaded() ||
                RecommissionConfigGeneration != Config.GetRecommissionGeneration()) {
            return;
        }
        if (Config.GetPrepareRecommission()) {
            const auto deadline = RecommissionLeases.empty() ? UntrackedBlockLeaseUntil :
                Max(UntrackedBlockLeaseUntil, RecommissionLeases.rbegin()->first);
            if (deadline > TActivationContext::Monotonic()) {
                RecommissionLeaseTimer.Schedule(deadline, SelfId(), TEvPrivate::EvRecommissionLeasesExpired);
                return;
            }
        } else if (!Config.GetCancelRecommission() && !RecommissionSealed) {
            if (!RecommissionSealToken) {
                return;
            }
            for (const auto& check : PendingRecommissionChecks) {
                // A controller without the handshake has already checked readiness before starting the copy.
                if (!check.SealToken || (*check.SealToken && check.SealToken == RecommissionSealToken)) {
                    RecommissionSealToken.reset();
                    RecommissionSealApproved = true;
                    Send(RecommissionerId, NActors::NewEvent<TEvents::TEvWakeup>());
                    return;
                }
            }
            // Supersede any permission still in transit from a previous controller incarnation.
            RecommissionSealToken = RandomNumber<ui64>() | 1;
        }
        for (auto& [response, _] : PendingRecommissionChecks) {
            auto& record = response->Get<TEvBlobDepot::TEvApplyConfigResult>()->Record;
            if (Config.GetPrepareRecommission()) {
                record.SetRecommissionBytes(Data->GetTotalStoredDataSize() + Data->GetTotalS3DataSize());
            } else if (RecommissionSealToken) {
                record.SetRecommissionSealToken(*RecommissionSealToken);
            } else {
                record.SetRecommissionedGeneration(RecommissionConfigGeneration);
            }
            TActivationContext::Send(response.release());
        }
        PendingRecommissionChecks.clear();
    }

    void TBlobDepot::Handle(TEvBlobDepot::TEvApplyConfig::TPtr ev) {
        YDB_LOG_DEBUG("TEvApplyConfig",
            {"marker", "BDT15"},
            {"id", GetLogId()},
            {"txId", ev->Get()->Record.GetTxId()},
            {"groupId", ev->Get()->Record.GetConfig().GetVirtualGroupId()});

        class TTxApplyConfig : public NTabletFlatExecutor::TTransactionBase<TBlobDepot> {
            std::unique_ptr<IEventHandle> Response;
            NKikimrBlobDepot::TBlobDepotConfig Next;
            TString ConfigProtobuf;
            const bool CheckS3Empty;
            const std::optional<ui64> SealToken;
            bool RestartRequired = false;
            bool PrepareInPlace = false;

        public:
            TTxType GetTxType() const override { return NKikimrBlobDepot::TXTYPE_APPLY_CONFIG; }

            TTxApplyConfig(TBlobDepot *self, TEvBlobDepot::TEvApplyConfig& ev, std::unique_ptr<IEventHandle> response,
                    TActorId interconnectSession)
                : TTransactionBase(self)
                , Response(std::move(response))
                , Next(ev.Record.GetConfig())
                , CheckS3Empty(ev.Record.GetCheckS3Empty())
                , SealToken(ev.Record.HasRecommissionSealToken()
                    ? std::make_optional(ev.Record.GetRecommissionSealToken()) : std::nullopt)
            {
                if (interconnectSession) {
                    Response->Rewrite(TEvInterconnect::EvForward, interconnectSession);
                }
                const bool success = ev.Record.GetConfig().SerializeToString(&ConfigProtobuf);
                Y_ABORT_UNLESS(success);
            }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                YDB_LOG_DEBUG("TTxApplyConfig::Execute",
                    {"marker", "BDT16"},
                    {"id", Self->GetLogId()});

                NIceDb::TNiceDb db(txc.DB);

                auto table = db.Table<Schema::Config>().Key(Schema::Config::Key::Value).Select();
                if (!table.IsReady()) {
                    return false;
                }

                if (Self->RecommissionConfigGeneration || Next.HasRecommissionGeneration()) {
                    // A previous config transaction may still be awaiting completion.
                    const ui32 generation = Next.GetRecommissionGeneration();
                    if (!generation || generation < Self->RecommissionConfigGeneration ||
                            Next.GetTabletId() != Self->TabletID() || !Self->Config.GetIsDecommittingGroup() ||
                            Next.GetVirtualGroupId() != Self->Config.GetVirtualGroupId() ||
                            (generation == Self->RecommissionConfigGeneration &&
                             table.GetValue<Schema::Config::ConfigProtobuf>() != ConfigProtobuf)) {
                        Response.reset();
                        return true;
                    }
                    Self->RecommissionConfigGeneration = generation;
                }

                if (!Self->Configured && !Self->Config.HasBridgeGroupGeneration() && Next.HasBridgeGroupGeneration()) {
                    // The first transaction can still be awaiting completion while its successor executes.
                    // Install the initial fence now; admission stays closed until StartOperation().
                    Self->Config = Next;
                }
                if (Self->Config.HasBridgeGroupGeneration()) {
                    const ui32 generation = Next.GetBridgeGroupGeneration();
                    if (generation < Self->Config.GetBridgeGroupGeneration() ||
                            Next.GetBackupConfigRevision() < Self->Config.GetBackupConfigRevision()) {
                        return true; // a retried controller request from an older stage
                    }
                    // Transactions executed after this update must apply the new fence, even before its completion.
                    Self->Config.SetBridgeGroupGeneration(generation);
                    Self->Config.SetBackupConfigRevision(Next.GetBackupConfigRevision());
                }
                const bool changed = !table.IsValid() || !table.HaveValue<Schema::Config::ConfigProtobuf>() ||
                    table.GetValue<Schema::Config::ConfigProtobuf>() != ConfigProtobuf;
                if (changed) {
                    RestartRequired = !Self->Config.HasBridgeGroupGeneration() || Self->Config.SerializeAsString() != ConfigProtobuf;
                    if (Self->DecommitCompleted && Next.GetPrepareRecommission() &&
                            (!Self->Config.HasRecommissionGeneration() || Self->Config.GetCancelRecommission())) {
                        // Preserve the lease holders only for a pure transition from DONE to preparation.
                        auto prepare = Self->Config;
                        prepare.ClearCancelRecommission();
                        prepare.SetPrepareRecommission(true);
                        prepare.SetRecommissionGeneration(Next.GetRecommissionGeneration());
                        if (prepare.SerializeAsString() == ConfigProtobuf) {
                            PrepareInPlace = true;
                            RestartRequired = false;
                        }
                    }
                    db.Table<Schema::Config>().Key(Schema::Config::Key::Value).Update(
                        NIceDb::TUpdate<Schema::Config::ConfigProtobuf>(ConfigProtobuf));
                }

                return true;
            }

            void Complete(const TActorContext&) override {
                YDB_LOG_DEBUG("TTxApplyConfig::Complete",
                    {"marker", "BDT17"},
                    {"id", Self->GetLogId()});

                if (!Response) {
                    return;
                }
                const bool wasConfigured = std::exchange(Self->Configured, true);
                if (!wasConfigured) {
                    if (!Self->Config.HasBridgeGroupGeneration()) {
                        Self->Config = Next;
                    }
                    Self->StartOperation();
                }
                if (!CheckS3Empty && !Next.HasRecommissionGeneration()) {
                    TActivationContext::Send(Response.release());
                }
                if (wasConfigured && RestartRequired) {
                    // BSC resends the empty check on pipe disconnect, after the old S3 writers have stopped.
                    Self->RestartingForConfigChange = true;
                    Self->Send(Self->Tablet(), new TEvents::TEvPoison);
                } else if (Next.HasRecommissionGeneration()) {
                    if (PrepareInPlace && Next.GetRecommissionGeneration() == Self->RecommissionConfigGeneration) {
                        Self->Config = Next;
                        Self->RevokeBlockLeases();
                    }
                    if (Next.GetRecommissionGeneration() == Self->Config.GetRecommissionGeneration()) {
                        Self->PendingRecommissionChecks.push_back({std::move(Response), SealToken});
                        Self->ReplyToRecommissionChecks();
                    }
                } else if (CheckS3Empty) {
                    Self->PendingS3EmptyChecks.push_back(std::move(Response));
                    Self->ReplyToS3EmptyChecks();
                }
            }
        };

        auto responseEvent = std::make_unique<TEvBlobDepot::TEvApplyConfigResult>(TabletID(), ev->Get()->Record.GetTxId());
        auto response = std::make_unique<IEventHandle>(ev->Sender, SelfId(), responseEvent.release(), 0, ev->Cookie);
        Execute(std::make_unique<TTxApplyConfig>(this, *ev->Get(), std::move(response), ev->InterconnectSession));
    }

} // NKikimr::NBlobDepot
