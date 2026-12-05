#include "impl.h"

#include <ydb/core/base/auth.h>
#include <ydb/core/blob_depot/s3_route.h>

namespace NKikimr::NBsController {

    void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerSetBackupCredentials::TPtr ev) {
        class TTxSetBackupCredentials : public TTransactionBase<TBlobStorageController> {
            TEvBlobStorage::TEvControllerSetBackupCredentials::TPtr Request;
            std::unique_ptr<TEvBlobStorage::TEvControllerSetBackupCredentialsResult> Result;
            TString CredentialRef;
            bool Changed = false;

        public:
            TTxSetBackupCredentials(TBlobStorageController* self, decltype(Request) request)
                : TTransactionBase(self)
                , Request(std::move(request))
                , Result(std::make_unique<TEvBlobStorage::TEvControllerSetBackupCredentialsResult>())
            {}

            TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_SET_BACKUP_CREDENTIALS; }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                const auto& request = Request->Get()->Record;
                auto fail = [&](Ydb::StatusIds::StatusCode status, const char* message) {
                    Result->Record.SetStatus(status);
                    Result->Record.SetError(message);
                    return true;
                };
                if (!IsAdministrator(AppData(), request.GetUserToken())) {
                    return fail(Ydb::StatusIds::UNAUTHORIZED, "Bridge operations require administrator privileges");
                }
                if (request.GetAccessKey().empty() || request.GetSecretKey().empty()) {
                    return fail(Ydb::StatusIds::BAD_REQUEST, "Both S3 credential fields are required");
                }
                if (!Self->BridgeInfo) {
                    return fail(Ydb::StatusIds::PRECONDITION_FAILED, "Bridge configuration is unavailable");
                }
                const auto* pile = Self->BridgeInfo->ResolvePile(request.GetPileName());
                if (!pile) {
                    return fail(Ydb::StatusIds::NOT_FOUND, "Pile does not exist");
                }
                if (pile->Type != NKikimrBridge::BACKUP || pile->Backup.GetS3().GetCredentialRef().empty()) {
                    return fail(Ydb::StatusIds::PRECONDITION_FAILED, "Pile has no backup credential reference");
                }
                CredentialRef = pile->Backup.GetS3().GetCredentialRef();
                using T = Schema::BackupPileCredentials;
                NIceDb::TNiceDb db(txc.DB);
                auto row = db.Table<T>().Key(pile->Name, CredentialRef).Select();
                if (!row.IsReady()) {
                    return false;
                }
                if (!row.IsValid() || row.GetValue<T::AccessKey>() != request.GetAccessKey() ||
                        row.GetValue<T::SecretKey>() != request.GetSecretKey()) {
                    const ui64 revision = row.IsValid() ? row.GetValue<T::Revision>() + 1 : 1;
                    db.Table<T>().Key(pile->Name, CredentialRef).Update<T::Revision, T::AccessKey, T::SecretKey>(
                        revision, request.GetAccessKey(), request.GetSecretKey());
                    Changed = true;
                }
                Result->Record.SetStatus(Ydb::StatusIds::SUCCESS);
                return true;
            }

            void Complete(const TActorContext&) override {
                if (Changed) {
                    const std::pair<TString, TString> key{Request->Get()->Record.GetPileName(), CredentialRef};
                    for (const auto& [id, node] : Self->Nodes) {
                        if (node.ConnectedServerId && node.BackupCredentialRefs.contains(key)) {
                            auto changed = std::make_unique<TEvBlobStorage::TEvControllerBackupCredentialsChanged>();
                            changed->Record.SetCredentialRef(CredentialRef);
                            Self->SendToWarden(id, std::move(changed), 0);
                        }
                    }
                }
                Self->SendInReply(*Request, std::move(Result));
            }
        };
        Execute(new TTxSetBackupCredentials(this, std::move(ev)));
    }

    void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerGetBackupCredentials::TPtr ev) {
        class TTxGetBackupCredentials : public TTransactionBase<TBlobStorageController> {
            TEvBlobStorage::TEvControllerGetBackupCredentials::TPtr Request;
            std::unique_ptr<TEvBlobStorage::TEvControllerBackupCredentials> Result;

        public:
            TTxGetBackupCredentials(TBlobStorageController* self, decltype(Request) request)
                : TTransactionBase(self)
                , Request(std::move(request))
            {}

            TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_GET_BACKUP_CREDENTIALS; }

            bool Execute(TTransactionContext& txc, const TActorContext&) override {
                if (!Self->ValidateIncomingNodeWardenEvent(*Request)) {
                    return true;
                }
                const auto& request = Request->Get()->Record;
                const auto id = TGroupId::FromValue(request.GetGroupId());
                auto& node = Self->GetNode(Request->Sender.NodeId());
                const auto* group = Self->FindGroup(id);
                const auto* pile = group && Self->BridgeInfo ? Self->BridgeInfo->FindPile(group->BridgePileId) : nullptr;
                if (!pile || pile->Type != NKikimrBridge::BACKUP || !group->IsBackupPileMember() ||
                        !group->BlobDepotConfig || !request.GetTabletId() || !node.GroupsRequested.contains(id)) {
                    return true;
                }
                const TKikimrScopeId scope(Request->OriginScopeId);
                if (Request->InterconnectSession && scope.IsTenantScope() && scope != TKikimrScopeId::DynamicTenantScopeId) {
                    const auto& pool = Self->StoragePools.at(group->StoragePoolId);
                    if (!pool.SchemeshardId || !pool.PathItemId ||
                            scope != TKikimrScopeId(*pool.SchemeshardId, *pool.PathItemId)) {
                        return true;
                    }
                }
                NKikimrBlobDepot::TBlobDepotConfig config;
                Y_ABORT_UNLESS(config.ParseFromString(*group->BlobDepotConfig));
                const auto& backend = config.GetS3BackendSettings();
                // Clients only receive the credentials for the tablet and destination configured by BSC.
                if (config.GetTabletId() != request.GetTabletId() || backend.GetCredentialRef().empty() ||
                        NBlobDepot::BackupCredentialSettingsDigest(backend) != request.GetSettingsDigest()) {
                    return true;
                }
                using T = Schema::BackupPileCredentials;
                NIceDb::TNiceDb db(txc.DB);
                auto row = db.Table<T>().Key(pile->Name, backend.GetCredentialRef()).Select();
                if (!row.IsReady()) {
                    return false;
                }
                node.BackupCredentialRefs.emplace(pile->Name, backend.GetCredentialRef());
                if (row.IsValid()) {
                    Result = std::make_unique<TEvBlobStorage::TEvControllerBackupCredentials>();
                    Result->Record.SetTabletId(request.GetTabletId());
                    Result->Record.SetRevision(row.GetValue<T::Revision>());
                    Result->Record.SetAccessKey(row.GetValue<T::AccessKey>());
                    Result->Record.SetSecretKey(row.GetValue<T::SecretKey>());
                }
                return true;
            }

            void Complete(const TActorContext&) override {
                if (Result && Self->ValidateIncomingNodeWardenEvent(*Request)) {
                    Self->SendToWarden(Request->Sender.NodeId(), std::move(Result), Request->Cookie);
                }
            }
        };
        Execute(new TTxGetBackupCredentials(this, std::move(ev)));
    }

} // namespace NKikimr::NBsController
