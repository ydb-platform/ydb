#include "impl.h"
#include "config.h"

#include <ydb/core/base/auth.h>

namespace NKikimr::NBsController {

    void TBlobStorageController::Handle(TEvBlobStorage::TEvControllerSetBackupCredentials::TPtr ev) {
        class TTxSetBackupCredentials : public TTransactionBase<TBlobStorageController> {
            TEvBlobStorage::TEvControllerSetBackupCredentials::TPtr Request;
            std::unique_ptr<TEvBlobStorage::TEvControllerSetBackupCredentialsResult> Result;
            std::optional<TConfigState> State;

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
                NKikimrBlobStorage::TUpdateBlobDepotS3 cmd;
                cmd.SetBackupPileName(pile->Name);
                auto* credentials = cmd.MutableUpdate()->MutableCredentials();
                credentials->SetAccessKey(request.GetAccessKey());
                credentials->SetSecretKey(request.GetSecretKey());
                State.emplace(*Self, Self->HostRecords, TActivationContext::Now(), TActivationContext::Monotonic());
                try {
                    State->UpdateBlobDepotS3(cmd);
                } catch (const TExError& e) {
                    State.reset();
                    return fail(Ydb::StatusIds::PRECONDITION_FAILED, e.what());
                }
                if (auto error = Self->ValidateAndCommitConfigUpdate(State, TConfigTxFlags::SuppressAll(), txc)) {
                    return fail(Ydb::StatusIds::PRECONDITION_FAILED, error->c_str());
                }
                Result->Record.SetStatus(Ydb::StatusIds::SUCCESS);
                return true;
            }

            void Complete(const TActorContext&) override {
                if (State) {
                    State->ApplyConfigUpdates();
                }
                Self->SendInReply(*Request, std::move(Result));
            }
        };
        Execute(new TTxSetBackupCredentials(this, std::move(ev)));
    }

} // namespace NKikimr::NBsController
