#include "console_interaction.h"
#include "impl.h"

#include <ydb/library/yaml_config/public/yaml_config.h>
#include <ydb/library/yaml_config/yaml_config_helpers.h>
#include <ydb/library/yaml_json/yaml_to_json.h>
#include <ydb/core/blobstorage/nodewarden/distconf.h>
#include <ydb/core/blobstorage/nodewarden/node_warden_impl.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_CONTROLLER

namespace NKikimr::NBsController {

    namespace {
        NKikimrConfig::TAppConfig ParseStoredConfig(const TString& yaml) {
            const auto json = NYaml::Yaml2Json(YAML::Load(yaml), true);
            NKikimrConfig::TAppConfig appConfig;
            NYaml::Parse(json, NYaml::GetJsonToProtoConfig(true), appConfig, true);
            return appConfig;
        }
    }

    void TBlobStorageController::StartConsoleInteraction() {
        ConsoleInteraction = std::make_unique<TConsoleInteraction>(*this);
        YDB_LOG_DEBUG("Console interaction started",
            {"marker", "BSC22"});
    }

    TBlobStorageController::TConsoleInteraction::TConsoleInteraction(TBlobStorageController& controller)
        : Self(controller)
    {}

    void TBlobStorageController::TConsoleInteraction::Start() {
        if (ClientId) {
            IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::SessionClosed, "race");
        }
        GetBlockBackoff.Reset();
        if (ConsolePipe) {
            NTabletPipe::CloseClient(Self.SelfId(), ConsolePipe);
        }
        auto pipe = NTabletPipe::CreateClient(Self.SelfId(), MakeConsoleID(), NTabletPipe::TClientRetryPolicy::WithRetries());
        ConsolePipe = Self.Register(pipe);
        YDB_LOG_DEBUG("Console connection service started",
            {"marker", "BSC18"});
        auto proposeConfigEv = std::make_unique<TEvBlobStorage::TEvControllerProposeConfigRequest>();
        if (Self.YamlConfig) {
            const auto& [yaml, configVersion, yamlReturnedByFetch] = *Self.YamlConfig;
            proposeConfigEv->Record.SetConfigHash(NKikimr::NYaml::GetConfigHash(yamlReturnedByFetch));
            proposeConfigEv->Record.SetConfigVersion(configVersion);
        } else {
            // otherwise Console will send us the most relevant stored YamlConfig
        }
        NTabletPipe::SendData(Self.SelfId(), ConsolePipe, proposeConfigEv.release());
        Working = true;
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvTabletPipe::TEvClientConnected::TPtr& /*ev*/) {
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev) {
        if (ConsolePipe != ev->Get()->ClientId) {
            return;
        }
        YDB_LOG_DEBUG("Console pipe destroyed",
            {"marker", "BSC33"},
            {"consolePipe", ConsolePipe},
            {"clientId", ev->Get()->ClientId},
            {"working", Working});
        ConsolePipe = {};
        if (Working) {
            if (ClientId) {
                IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::SessionClosed,
                    "connection to Console tablet terminated");
            }
            MakeGetBlock();
        }
    }

    void TBlobStorageController::TConsoleInteraction::MaybeDisableConfigV2() {
        if (!Self.PendingV2MigrationCheck) {
            return;
        }
        Self.PendingV2MigrationCheck = false;

        // check if switch_to_config_v2 is set in the committed YAML config
        bool switchToConfigV2 = false;
        if (Self.YamlConfig) {
            try {
                const auto& [yaml, configVersion, yamlReturnedByFetch] = *Self.YamlConfig;
                NKikimrConfig::TAppConfig appConfig = ParseStoredConfig(yamlReturnedByFetch);
                switchToConfigV2 = appConfig.GetFeatureFlags().GetSwitchToConfigV2();
            } catch (const std::exception& ex) {
                YDB_LOG_ERROR("Failed to parse YAML config for V2 migration check",
                    {"marker", "BSC43"},
                    {"errorReason", ex.what()});
            }
        }

        if (!switchToConfigV2) {
            YDB_LOG_INFO("Disabling EnableConfigV2 as SwitchToConfigV2 is not set in YAML config",
                {"marker", "BSC44"});
            Self.Execute(Self.CreateTxUpdateEnableConfigV2(false));
        }
    }

    void TBlobStorageController::TConsoleInteraction::MakeGetBlock() {
        YDB_LOG_DEBUG("Issuing GetBlock for BSC",
            {"marker", "BSC34"});
        auto ev = NActors::MakeEventUnique<TEvBlobStorage::TEvGetBlock>(Self.TabletID(), TInstant::Max());
        auto bsProxyEv = CreateEventForBSProxy(Self.SelfId(), Self.Info()->GroupFor(0, Self.Executor()->Generation()),
            ev.release(), 0);
        TActivationContext::Schedule(GetBlockBackoff.Next(), bsProxyEv);
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvBlobStorage::TEvControllerProposeConfigResponse::TPtr &ev) {
        if (!Working) {
            return;
        }

        auto& record = ev->Get()->Record;
        YDB_LOG_DEBUG("Console proposed config response",
            {"marker", "BSC19"},
            {"response", record});

        if (!Self.EnableConfigV2 && !PendingReplaceRequest) {
            YDB_LOG_DEBUG("Skipping Console propose response due disabled ConfigV2 and no pending replace",
                {"marker", "BSC49"},
                {"enableConfigV2", Self.EnableConfigV2},
                {"hasPendingReplaceRequest", static_cast<bool>(PendingReplaceRequest)},
                {"status", record.GetStatus()},
                {"consoleConfigVersion", record.GetConsoleConfigVersion()});
            return;
        }

        auto overwriteConfig = [&] {
            TString yamlReturnedByFetch = record.GetYAML();
            if (!yamlReturnedByFetch) {
                MaybeDisableConfigV2();
                return; // no yaml config stored in Console
            }
            try {
                NKikimrConfig::TAppConfig appConfig = ParseStoredConfig(yamlReturnedByFetch);
                NKikimrBlobStorage::TStorageConfig storageConfig;
                TString temp;
                if (!NKikimr::NStorage::DeriveStorageConfig(appConfig, &storageConfig, &temp)) {
                    YDB_LOG_ERROR("Failed to derive storage config from one stored in Console",
                        {"marker", "BSC21"},
                        {"errorReason", temp},
                        {"appConfig", appConfig});
                } else if (auto errorReason = NKikimr::NStorage::ValidateConfig(storageConfig)) {
                    YDB_LOG_ERROR("Failed to validate StorageConfig",
                        {"marker", "BSC23"},
                        {"errorReason", errorReason},
                        {"storageConfig", storageConfig});
                } else {
                    // try to obtain original config, without version incremented
                    TString yaml;
                    ui64 version = record.GetConsoleConfigVersion() - 1; // Console config version is the next expected one
                    if (auto m = NYamlConfig::GetMainMetadata(yamlReturnedByFetch); m.Version.value_or(0)) {
                        version = m.Version.emplace(*m.Version - 1);
                        yaml = NYamlConfig::ReplaceMetadata(yamlReturnedByFetch, m);
                    }

                    TYamlConfig yamlConfig(std::move(yaml), version, std::move(yamlReturnedByFetch));
                    YDB_LOG_DEBUG("Committing config during overwriteConfig",
                        {"marker", "BSC50"});
                    Self.Execute(Self.CreateTxCommitConfig(std::move(yamlConfig), std::move(storageConfig),
                        nullptr, std::nullopt, std::nullopt));
                    CommitInProgress = true;
                    MaybeDisableConfigV2();
                }
            } catch (const std::exception& ex) {
                YDB_LOG_ERROR("Failed to parse config obtained from Console",
                    {"marker", "BSC26"},
                    {"errorReason", ex.what()},
                    {"yaml", yamlReturnedByFetch});
            }
        };

        switch (record.GetStatus()) {
            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::HashMismatch:
                YDB_LOG_CRIT("Config hash mismatch",
                    {"marker", "BSC25"});
                Y_DEBUG_ABORT();
                break;

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::UnexpectedConfig:
                if (record.GetProposedConfigVersion() + 1 < record.GetConsoleConfigVersion()) {
                    // console has a newer config, possibly updated during older version of server running
                    if (record.HasYAML()) {
                        overwriteConfig();
                    } else {
                        YDB_LOG_ERROR("Console has newer config, but no yaml was returned",
                            {"marker", "BSC32"});
                    }
                } else {
                    YDB_LOG_CRIT("Console has older config version than BSC",
                        {"marker", "BSC31"});
                    Y_DEBUG_ABORT();
                }
                break;

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::CommitIsNotNeeded:
                MaybeDisableConfigV2();
                break;

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::CommitIsNeeded:
                if (ConsolePipe) {
                    Y_ABORT_UNLESS(Self.YamlConfig);
                    if (const auto& [yaml, configVersion, yamlReturnedByFetch] = *Self.YamlConfig; yaml) {
                        NTabletPipe::SendData(Self.SelfId(), ConsolePipe, new TEvBlobStorage::TEvControllerConsoleCommitRequest(yaml));
                    }
                }
                break;

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::ReverseCommit:
                YDB_LOG_DEBUG("Doing reverse commit",
                    {"marker", "BSC45"});
                if (PendingReplaceRequest) {
                    YDB_LOG_DEBUG("ReverseCommit status received when BSC has PendingReplaceRequest",
                        {"marker", "BSC47"});
                    ExpectedYamlConfigVersion.emplace(record.GetConsoleConfigVersion());
                    Handle(PendingReplaceRequest);
                    PendingReplaceRequest.Reset();
                } else if (!Self.YamlConfig) {
                    YDB_LOG_DEBUG("Overwriting config",
                        {"marker", "BSC46"});
                    overwriteConfig();
                } else {
                    YDB_LOG_CRIT("ReverseCommit status received when BSC has YamlConfig",
                        {"marker", "BSC29"},
                        {"yamlConfig", Self.YamlConfig},
                        {"record", record});
                    Y_DEBUG_ABORT();
                }
                break;

            default:
                MakeGetBlock();
                break;
        }
    }

    void TBlobStorageController::TConsoleInteraction::OnConfigCommit() {
        CommitInProgress = false;
        if (!Working) {
            return;
        }
        if (ConsolePipe) {
            Y_ABORT_UNLESS(Self.YamlConfig);
            if (const auto& [yaml, configVersion, yamlReturnedByFetch] = *Self.YamlConfig; yaml) {
                NTabletPipe::SendData(Self.SelfId(), ConsolePipe, new TEvBlobStorage::TEvControllerConsoleCommitRequest(yaml));
            }
        } else {
            Y_ABORT_UNLESS(!ClientId);
        }
    }

    void TBlobStorageController::TConsoleInteraction::Stop() {
        YDB_LOG_DEBUG("Stopping console interaction",
            {"marker", "BSC35"},
            {"consolePipe", ConsolePipe},
            {"working", Working});
        if (ConsolePipe) {
            NTabletPipe::CloseClient(Self.SelfId(), ConsolePipe);
            ConsolePipe = {};
        }
        Working = false;
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvBlobStorage::TEvControllerConsoleCommitResponse::TPtr &ev) {
        if (!Working) {
            return;
        }
        YDB_LOG_DEBUG("Console commit config response",
            {"marker", "BSC20"},
            {"response", ev->Get()->Record});
        auto& record = ev->Get()->Record;
        switch (auto status = record.GetStatus()) {
            case NKikimrBlobStorage::TEvControllerConsoleCommitResponse::SessionMismatch:
                NTabletPipe::CloseAndForgetClient(Self.SelfId(), ConsolePipe);
                MakeGetBlock();
                break;

            case NKikimrBlobStorage::TEvControllerConsoleCommitResponse::NotCommitted:
                YDB_LOG_CRIT("Console config not committed",
                    {"marker", "BSC28"});
                Y_DEBUG_ABORT_S(record.GetErrorReason()); // FIXME: fails here on force
                break;

            case NKikimrBlobStorage::TEvControllerConsoleCommitResponse::Committed:
                MaybeDisableConfigV2();
                if (ClientId) {
                    IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::Success);
                }
                break;

            default:
                Y_FAIL("Unexpected console commit config response status: %d", status);
        }
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvBlobStorage::TEvControllerReplaceConfigRequest::TPtr &ev) {
        YDB_LOG_DEBUG("Console replace config request",
            {"marker", "BSC24"},
            {"request", ev->Get()->Record});

        auto& record = ev->Get()->Record;

        const bool reasonOngoingCommit = CommitInProgress || (ClientId && ClientId != ev->Sender);
        const bool splitConfig = record.HasStorageYaml() || record.HasSwitchDedicatedStorageSection() ||
            record.GetDedicatedConfigMode();
        if (splitConfig || !ConsolePipe || reasonOngoingCommit || (!Self.EnableConfigV2 && !record.GetSwitchEnableConfigV2())) {
            // reply to newly came query; the state of the request going on, if any, stays as it is
            auto reject = [&](NKikimrBlobStorage::TEvControllerReplaceConfigResponse::EStatus status, TString errorReason,
                    bool disabledConfigV2 = false) {
                auto resp = std::make_unique<TEvBlobStorage::TEvControllerReplaceConfigResponse>(status,
                    std::move(errorReason));
                if (disabledConfigV2) {
                    resp->Record.SetDisabledConfigV2(true);
                }
                Self.Send(ev->Sender, resp.release());
            };
            if (splitConfig) {
                reject(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::InvalidRequest,
                    "Dedicated storage configuration (storage.yaml) is no longer supported");
            } else if (!ConsolePipe) {
                reject(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::SessionClosed,
                    "connection to Console tablet terminated");
            } else if (reasonOngoingCommit) {
                reject(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::OngoingCommit, "ongoing commit");
            } else {
                reject(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::InvalidRequest, "configuration v2 is disabled", true);
            }
            return;
        }

        ClientId = ev->Sender;
        ++ExpectedValidationTimeoutCookie;

        // audit log settings
        AuditLogInfo.emplace(record.GetPeerName(), NACLib::TUserToken{record.GetUserToken()});

        if (!Self.ConfigLock.empty() || Self.SelfManagementEnabled) {
            return IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::OngoingCommit,
                "configuration is locked by distconf");
        }

        SwitchEnableConfigV2 = record.HasSwitchEnableConfigV2()
            ? std::make_optional(record.GetSwitchEnableConfigV2())
            : std::nullopt;

        if (!Self.EnableConfigV2 && !PendingReplaceRequest) {
            Y_ABORT_UNLESS(SwitchEnableConfigV2);
            Y_ABORT_UNLESS(*SwitchEnableConfigV2);
            YDB_LOG_DEBUG("Switching to configuration v2 with ReplaceConfig",
                {"marker", "BSC48"});
            if (!ConsolePipe) {
                return IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::SessionClosed,
                    "connection to Console tablet terminated");
            }

            // just ask console for the latest config
            NTabletPipe::SendData(Self.SelfId(), ConsolePipe, new TEvBlobStorage::TEvControllerProposeConfigRequest);
            PendingReplaceRequest = std::move(ev);
            return;
        }

        if (Self.YamlConfig && record.GetClusterYaml() == std::get<0>(*Self.YamlConfig)) {
            return IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::Success);
        }

        AllowUnknownFields = record.GetAllowUnknownFields();
        IsDryRun = record.GetDryRun();
        PendingYamlConfig.emplace(record.GetClusterYaml());

        const ui64 expected = ExpectedYamlConfigVersion.value_or(Self.YamlConfig ? GetVersion(*Self.YamlConfig) + 1 : 0);
        if (!NYamlConfig::IsMainConfig(*PendingYamlConfig)) {
            return IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::InvalidRequest,
                "cluster YAML config is not of MainConfig kind");
        } else if (const auto& meta = NYamlConfig::GetMainMetadata(*PendingYamlConfig); meta.Version != expected) {
            return IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::InvalidRequest,
                TStringBuilder() << "cluster YAML config version mismatch got# " << meta.Version
                    << " expected# " << expected);
        } else if (meta.Cluster != AppData()->ClusterName) {
            return IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::InvalidRequest,
                TStringBuilder() << "cluster YAML config cluster name mismatch got# " << meta.Cluster
                    << " expected# " << AppData()->ClusterName);
        }

        if (record.GetSkipConsoleValidation()) {
            // TODO(alexvru): INCORRECT!!!
            Y_DEBUG_ABORT();
            auto validateConfigResponse = std::make_unique<TEvBlobStorage::TEvControllerValidateConfigResponse>();
            validateConfigResponse->Record.SetStatus(NKikimrBlobStorage::TEvControllerValidateConfigResponse::ConfigIsValid);
            Self.Send(ev->Sender, validateConfigResponse.release());
            return;
        }

        if (!std::exchange(ValidationTimeout, TActivationContext::Now() + TDuration::Minutes(2))) {
            // no timeout event was scheduled
            TActivationContext::Schedule(ValidationTimeout, IEventHandle::Create(TEvPrivate::EvValidationTimeout, 0,
                Self.SelfId(), TActorId(), nullptr, ExpectedValidationTimeoutCookie));
        }

        auto validateConfigEv = std::make_unique<TEvBlobStorage::TEvControllerValidateConfigRequest>();
        validateConfigEv->Record.SetYAML(record.GetClusterYaml());
        validateConfigEv->Record.SetAllowUnknownFields(record.GetAllowUnknownFields());
        validateConfigEv->Record.SetBypassMetadataChecks(record.GetBypassMetadataChecks());
        YDB_LOG_DEBUG("Sending TEvControllerValidateConfigRequest to console",
            {"marker", "BSC36"},
            {"consolePipe", ConsolePipe});
        // the reply comes with the cookie of the request, so a late one is told from the reply to a newer request
        ValidationRequestCookie = ExpectedValidationTimeoutCookie;
        NTabletPipe::SendData(Self.SelfId(), ConsolePipe, validateConfigEv.release(), ExpectedValidationTimeoutCookie);
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvBlobStorage::TEvControllerFetchConfigRequest::TPtr &ev) {
        YDB_LOG_DEBUG("Received TEvControllerFetchConfigRequest",
            {"marker", "BSC51"},
            {"enableConfigV2", Self.EnableConfigV2});
        const auto& record = ev->Get()->Record;
        auto response = std::make_unique<TEvBlobStorage::TEvControllerFetchConfigResponse>();
        if (record.GetDedicatedClusterSection() || record.GetDedicatedStorageSection()) {
            response->Record.SetErrorReason("Dedicated storage configuration (storage.yaml) is no longer supported");
        } else if (!Self.EnableConfigV2) {
            response->Record.SetErrorReason("configuration v2 is disabled");
            response->Record.SetDisabledConfigV2(true);
        } else if (!Self.ConfigLock.empty() || Self.SelfManagementEnabled) {
            response->Record.SetErrorReason("configuration is locked by distconf");
        } else if (Self.YamlConfig) {
            response->Record.SetClusterYaml(GetSingleConfigYaml(*Self.YamlConfig));
        }
        TAutoPtr<IEventHandle> h = IEventHandle::Create(ev->Sender, Self.SelfId(), response.release(), 0, ev->Cookie);
        if (ev->InterconnectSession) {
            h->Rewrite(TEvInterconnect::EvForward, ev->InterconnectSession);
        }
        TActivationContext::Send(h);
    }

    void TBlobStorageController::TConsoleInteraction::HandleValidationTimeout(TAutoPtr<IEventHandle>& ev) {
        Y_ABORT_UNLESS(ValidationTimeout); // sanity check

        // the replacement going on still waits for Console to validate it
        const bool pending = ClientId && ValidationRequestCookie == ExpectedValidationTimeoutCookie;
        if (ev->Cookie == ExpectedValidationTimeoutCookie || (pending && ValidationTimeout <= TActivationContext::Now())) {
            // the timer of a finished request may come late, after the deadline of the one going on
            ValidationTimeout = {};
            IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::ValidationTimeout, "validation timeout");
        } else if (pending) {
            // the timer of a finished request; the one going on now relies on it for its deadline, as no timer of
            // its own was scheduled while this one was
            TActivationContext::Schedule(ValidationTimeout, IEventHandle::Create(TEvPrivate::EvValidationTimeout, 0,
                Self.SelfId(), TActorId(), nullptr, ExpectedValidationTimeoutCookie));
        } else {
            ValidationTimeout = {};
        }
    }

    void TBlobStorageController::TConsoleInteraction::CommitConfig() {
        Y_ABORT_UNLESS(PendingCommitState);
        Self.Execute(Self.CreateTxCommitConfig(
            std::move(PendingCommitState->YamlConfig),
            std::move(PendingCommitState->StorageConfig),
            nullptr,
            SwitchEnableConfigV2,
            std::move(AuditLogInfo)
        ));
        CommitInProgress = true;

        PendingCommitState.reset();
        PendingYamlConfig.reset();
    }

    void TBlobStorageController::TConsoleInteraction::ProcessDryRunResponse(bool success, TString errorReason) {
        if (success) {
            if (IsDryRun) {
                IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::Success);
            } else {
                CommitConfig();
            }
        } else {
            IssueGRpcResponse(NKikimrBlobStorage::TEvControllerReplaceConfigResponse::InvalidRequest, std::move(errorReason));
        }
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvBlobStorage::TEvControllerValidateConfigResponse::TPtr &ev) {
        YDB_LOG_DEBUG("Console validate config response",
            {"marker", "BSC27"},
            {"response", ev->Get()->Record});
        if (ev->Cookie != ExpectedValidationTimeoutCookie || !ClientId) {
            // the request it replies to has timed out, a newer one may be going on
            YDB_LOG_DEBUG("Late console validate config response ignored",
                {"marker", "BSC56"},
                {"cookie", ev->Cookie},
                {"expectedCookie", ExpectedValidationTimeoutCookie});
            return;
        }
        ++ExpectedValidationTimeoutCookie; // spoil validation timeout cookie to prevent event from firing
        using TResponseProto = NKikimrBlobStorage::TEvControllerReplaceConfigResponse;
        auto& record = ev->Get()->Record;
        switch (auto status = record.GetStatus()) {
            case NKikimrBlobStorage::TEvControllerValidateConfigResponse::IdPipeServerMismatch:
                NTabletPipe::CloseAndForgetClient(Self.SelfId(), ConsolePipe);
                MakeGetBlock();
                return;

            case NKikimrBlobStorage::TEvControllerValidateConfigResponse::ConfigNotValid:
                return IssueGRpcResponse(TResponseProto::ConsoleInvalidConfig, record.GetErrorReason());

            case NKikimrBlobStorage::TEvControllerValidateConfigResponse::ConfigIsValid:
                break;

            default:
                Y_FAIL("Unexpected console validate config response status: %d", status);
        }

        struct TExError : std::exception {
            TString ErrorReason;
            TExError(TString errorReason) : ErrorReason(std::move(errorReason)) {}
        };

        try {
            NKikimrConfig::TAppConfig appConfig;
            ui64 yamlConfigVersion = 0;
            try {
                auto json = NYaml::Yaml2Json(YAML::Load(*PendingYamlConfig), true);
                NYaml::Parse(json, NYaml::GetJsonToProtoConfig(AllowUnknownFields), appConfig, true);
                if (json.Has("metadata")) {
                    if (auto& metadata = json["metadata"]; metadata.Has("version")) {
                        yamlConfigVersion = metadata["version"].GetUIntegerRobust();
                    }
                }
            } catch (const std::exception& ex) {
                throw TExError(TStringBuilder() << "failed to parse YAML config: " << ex.what() << "\n" << *PendingYamlConfig);
            }

            NKikimrBlobStorage::TStorageConfig storageConfig;
            TString temp;
            if (!NKikimr::NStorage::DeriveStorageConfig(appConfig, &storageConfig, &temp)) {
                throw TExError(TStringBuilder() << "failed to derive AppConfig to StorageConfig: " << temp);
            } else if (auto errorReason = NKikimr::NStorage::ValidateConfig(storageConfig)) {
                throw TExError(TStringBuilder() << "failed to validate derived StorageConfig: " << *errorReason);
            } else if (auto error = Self.ValidateStoragePoolPileOverrides(storageConfig)) {
                throw TExError(*error);
            }

            PendingCommitState.emplace(TYamlConfig(std::move(*PendingYamlConfig), yamlConfigVersion, record.GetYAML()),
                std::move(storageConfig));

            const ui64 cookie = Self.NextValidationCookie++;
            Self.PendingValidationRequests.emplace(cookie, TConfigValidationInfo{
                .Sender = Self.SelfId(),
                .Cookie = ev->Cookie,
                .InterconnectSession = ev->InterconnectSession,
                .Source = TConfigValidationInfo::ESource::ConsoleInteraction,
            });

            auto tempHostRecords = std::make_shared<THostRecordMap::element_type>(PendingCommitState->StorageConfig);
            if (auto req = Self.BuildConfigRequestFromStorageConfig(PendingCommitState->StorageConfig, tempHostRecords, true)) {
                Self.Send(Self.SelfId(), req.release(), 0, cookie);
            } else {
                Self.PendingValidationRequests.erase(cookie);
                ProcessDryRunResponse(true);
            }
        } catch (const TExError& error) {
            IssueGRpcResponse(TResponseProto::BSCInvalidConfig, error.ErrorReason);
        }
    }

    void TBlobStorageController::TConsoleInteraction::Handle(TEvBlobStorage::TEvGetBlockResult::TPtr& ev) {
        auto* msg = ev->Get();

        YDB_LOG_DEBUG("TEvGetBlockResult received",
            {"marker", "BSC37"},
            {"consolePipe", ConsolePipe},
            {"working", Working},
            {"status", msg->Status},
            {"blockedGeneration", msg->BlockedGeneration},
            {"generation", Self.Executor()->Generation()});

        if (!Working) {
            return;
        }

        auto blockedGeneration = msg->BlockedGeneration;
        auto generation = Self.Executor()->Generation();
        switch (msg->Status) {
            case NKikimrProto::OK:
                if (generation <= blockedGeneration) {
                    return Self.HandlePoison(TActivationContext::AsActorContext());
                }
                if (generation == blockedGeneration + 1 && !ConsolePipe) {
                    return Start();
                }
                Y_VERIFY_DEBUG_S(generation == blockedGeneration + 1, "BlockedGeneration#" << blockedGeneration
                    << " Tablet generation#" << generation);
                break;
            case NKikimrProto::BLOCKED:
                Self.HandlePoison(TActivationContext::AsActorContext());
                break;
            case NKikimrProto::DEADLINE:
            case NKikimrProto::RACE:
            case NKikimrProto::ERROR:
                MakeGetBlock();
                break;
            default:
                Y_ABORT("unexpected status");
        }
    }

    void TBlobStorageController::TConsoleInteraction::IssueGRpcResponse(
            NKikimrBlobStorage::TEvControllerReplaceConfigResponse::EStatus status, std::optional<TString> errorReason,
            bool disabledConfigV2) {
        Y_ABORT_UNLESS(ClientId);
        auto resp = std::make_unique<TEvBlobStorage::TEvControllerReplaceConfigResponse>(status, std::move(errorReason));
        if (disabledConfigV2) {
            resp->Record.SetDisabledConfigV2(true);
        }
        Self.Send(ClientId, resp.release());
        ClientId = {};
        ++ExpectedValidationTimeoutCookie; // spoil validation cookie as incoming GRPC request has expired
        PendingYamlConfig.reset();
        ExpectedYamlConfigVersion.reset();
        PendingReplaceRequest.Reset();
    }

}
