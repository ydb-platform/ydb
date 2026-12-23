#include "impl.h"
#include "console_interaction.h"
#include "bsc_audit.h"

namespace NKikimr::NBsController {

    class TBlobStorageController::TTxCommitConfig
        : public TTransactionBase<TBlobStorageController>
    {
        TYamlConfig YamlConfig;
        std::optional<NKikimrBlobStorage::TStorageConfig> StorageConfig;
        std::unique_ptr<IEventHandle> Handle;
        std::optional<bool> SwitchEnableConfigV2;
        std::optional<TAuditLogInfo> AuditLogInfo;

        ui64 GenerationOnStart = 0;
        TString FingerprintOnStart;

    public:
        TTxCommitConfig(TBlobStorageController *controller, TYamlConfig&& yamlConfig,
                std::optional<NKikimrBlobStorage::TStorageConfig>&& storageConfig,
                std::unique_ptr<IEventHandle> handle, std::optional<bool> switchEnableConfigV2,
                std::optional<TAuditLogInfo>&& auditLogInfo)
            : TTransactionBase(controller)
            , YamlConfig(std::move(yamlConfig))
            , StorageConfig(std::move(storageConfig))
            , Handle(std::move(handle))
            , SwitchEnableConfigV2(switchEnableConfigV2)
            , AuditLogInfo(std::move(auditLogInfo))
        {}

        TTxType GetTxType() const override { return NBlobStorageController::TXTYPE_COMMIT_CONFIG; }

        bool Execute(TTransactionContext& txc, const TActorContext&) override {
            YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "Executing TTxCommitConfig",
                {"marker", "BSCTXCFG03"});
            NIceDb::TNiceDb db(txc.DB);
            auto& conf = Self->StorageConfig;
            GenerationOnStart = conf->GetGeneration();
            FingerprintOnStart = conf->GetFingerprint();
            auto row = db.Table<Schema::State>().Key(true);
            row.Update<Schema::State::YamlConfig>(CompressYamlConfig(YamlConfig));
            if (SwitchEnableConfigV2) {
                row.Update<Schema::State::EnableConfigV2>(*SwitchEnableConfigV2);
            }
            return true;
        }

        void Complete(const TActorContext& ctx) override {
            YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "Completing TTxCommitConfig",
                {"marker", "BSCTXCFG04"});
            auto& conf = Self->StorageConfig;
            if (conf->GetGeneration() != GenerationOnStart || conf->GetFingerprint() != FingerprintOnStart) {
                YDB_LOG_ALERT_CTX_COMP(ctx, NKikimrServices::BS_CONTROLLER, "Storage config changed");
                Y_DEBUG_ABORT("Storage config changed");
            }

            if (AuditLogInfo) {
                AuditLogCommitConfigTransaction(
                    /* peer = */ AuditLogInfo->PeerName,
                    /* userSID = */ AuditLogInfo->UserToken.GetUserSID(),
                    /* sanitizedToken = */ AuditLogInfo->UserToken.GetSanitizedToken(),
                    /* oldConfig = */ Self->YamlConfig ? GetSingleConfigYaml(*Self->YamlConfig) : TString{},
                    /* newConfig = */ GetSingleConfigYaml(YamlConfig),
                    /* reason = */ {},
                    /* success = */ true);
            }

            if (StorageConfig) {
                Self->StorageConfig = std::make_shared<NKikimrBlobStorage::TStorageConfig>(*StorageConfig);
                Self->UpdatePileOverrides();
                Self->ApplyStorageConfig(true);
            }

            Self->YamlConfig = std::move(YamlConfig);
            Self->YamlConfigHash = GetSingleConfigHash(*Self->YamlConfig);

            NKikimrBlobStorage::TYamlConfig update;
            update.SetCompressedMainConfig(CompressSingleConfig(*Self->YamlConfig));
            update.SetMainConfigVersion(GetVersion(*Self->YamlConfig));
            if (SwitchEnableConfigV2) {
                YDB_LOG_INFO_COMP(BS_CONTROLLER, "Updating EnableConfigV2",
                    {"marker", "BSCTXCFG01"},
                    {"value", *SwitchEnableConfigV2});
                Self->EnableConfigV2 = *SwitchEnableConfigV2;
            }

            if (Handle) {
                TActivationContext::Send(Handle.release());
            } else {
                Self->ConsoleInteraction->OnConfigCommit();
            }

            YDB_LOG_DEBUG_COMP(BS_CONTROLLER, "Send persist new config command to connected nodes",
                {"marker", "BSCTXCFG02"});
            for (auto& node: Self->Nodes) {
                if (node.second.ConnectedServerId) {
                    auto configPersistEv = std::make_unique<TEvBlobStorage::TEvControllerNodeServiceSetUpdate>();
                    configPersistEv->Record.MutableYamlConfig()->CopyFrom(update);
                    Self->SendToWarden(node.first, std::move(configPersistEv), 0);
                }
            }
        }
    };

    ITransaction* TBlobStorageController::CreateTxCommitConfig(TYamlConfig&& yamlConfig,
            std::optional<NKikimrBlobStorage::TStorageConfig>&& storageConfig,
            std::unique_ptr<IEventHandle> handle, std::optional<bool> switchEnableConfigV2,
            std::optional<TAuditLogInfo>&& auditLogInfo) {
        return new TTxCommitConfig(this, std::move(yamlConfig), std::move(storageConfig),
            std::move(handle), switchEnableConfigV2, std::move(auditLogInfo));
    }

} // namespace NKikimr::NBsController
