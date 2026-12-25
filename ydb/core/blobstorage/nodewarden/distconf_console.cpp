#include "distconf.h"

#include <ydb/library/yaml_config/yaml_config.h>
#include <library/cpp/streams/zstd/zstd.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_NODE

namespace NKikimr::NStorage {

    void TDistributedConfigKeeper::ConnectToConsole(bool enablingDistconf) {
        if (ConsolePipeId) {
            return; // connection is already established
        } else if (!Scepter) {
            return; // this is not the root node
        } else if (enablingDistconf) {
            // NO RETURN HERE -> right now we are enabling distconf, so we can skip rest of the checks
        } else if (!SelfManagementEnabled || !StorageConfig->HasStateStorageConfig()) {
            return; // no self-management config enabled or no way to find Console (no statestorage configured yet)
        }

        YDB_LOG_DEBUG("ConnectToConsole: creating pipe to the Console",
            {"marker", "NWDC66"});
        ConsolePipeId = Register(NTabletPipe::CreateClient(SelfId(), MakeConsoleID(),
            NTabletPipe::TClientRetryPolicy::WithRetries()));
    }

    void TDistributedConfigKeeper::DisconnectFromConsole() {
        NTabletPipe::CloseAndForgetClient(SelfId(), ConsolePipeId);
        ResetConsoleSession();
    }

    void TDistributedConfigKeeper::SendConfigProposeRequest() {
        if (!ConsoleConnected) {
            return;
        }

        if (ProposeRequestInFlight || CommitRequestInFlight) {
            return;
        }

        ProposeRequestInFlight = true;

        if (!StorageConfig || !StorageConfig->HasConfigComposite()) {
            // send empty proposition just to connect to console
            auto ev = std::make_unique<TEvBlobStorage::TEvControllerProposeConfigRequest>();
            ev->Record.SetDistconf(true);
            NTabletPipe::SendData(SelfId(), ConsolePipeId, ev.release(), ++ProposeRequestCookie);
            return;
        }

        Y_ABORT_UNLESS(MainConfigYamlVersion);

        YDB_LOG_DEBUG("SendConfigProposeRequest: sending propose request to the Console",
            {"marker", "NWDC67"},
            {"mainConfigFetchYamlHash", MainConfigFetchYamlHash},
            {"mainConfigYamlVersion", MainConfigYamlVersion},
            {"proposedConfigHashVersion", ProposedConfigHashVersion},
            {"proposeRequestCookie", ProposeRequestCookie + 1});

        Y_DEBUG_ABORT_UNLESS(!ProposedConfigHashVersion);
        ProposedConfigHashVersion.emplace(MainConfigFetchYamlHash, *MainConfigYamlVersion);
        ProposedConfigYaml = MainConfigYaml;
        NTabletPipe::SendData(SelfId(), ConsolePipeId, new TEvBlobStorage::TEvControllerProposeConfigRequest(
            MainConfigFetchYamlHash, *MainConfigYamlVersion, true), ++ProposeRequestCookie);
    }

    void TDistributedConfigKeeper::Handle(TEvBlobStorage::TEvControllerValidateConfigResponse::TPtr ev) {
        YDB_LOG_DEBUG("Received TEvControllerValidateConfigResponse",
            {"marker", "NWDC10"},
            {"sender", ev->Sender},
            {"cookie", ev->Cookie},
            {"record", ev->Get()->Record},
            {"consoleConfigValidationQSize", ConsoleConfigValidationQ.size()});

        auto& q = ConsoleConfigValidationQ;
        auto pred = [&](const auto& item) {
            const auto& [actorId, yaml, allowUnknownFields, cookie] = item;
            const bool match = cookie == ev->Cookie;
            if (match) {
                TActivationContext::Send(ev->Forward(actorId));
            }
            return match;
        };
        q.erase(std::remove_if(q.begin(), q.end(), pred), q.end());
    }

    void TDistributedConfigKeeper::Handle(TEvBlobStorage::TEvControllerProposeConfigResponse::TPtr ev) {
        YDB_LOG_DEBUG("Received TEvControllerProposeConfigResponse",
            {"marker", "NWDC68"},
            {"consoleConnected", ConsoleConnected},
            {"proposeRequestInFlight", ProposeRequestInFlight},
            {"cookie", ev->Cookie},
            {"proposeRequestCookie", ProposeRequestCookie},
            {"proposedConfigHashVersion", ProposedConfigHashVersion},
            {"record", ev->Get()->Record});

        if (!ConsoleConnected || !ProposeRequestInFlight || ev->Cookie != ProposeRequestCookie) {
            return;
        }
        ProposeRequestInFlight = false;

        const bool configChanged = ProposedConfigHashVersion != (StorageConfig && StorageConfig->HasConfigComposite()
            ? std::make_optional(std::make_tuple(MainConfigFetchYamlHash, *MainConfigYamlVersion)) : std::nullopt);

        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::HashMismatch:
            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::UnexpectedConfig:
                // Console has the config distconf doesn't (the same version with other content, or a newer one, set
                // bypassing distconf); the main config isn't propagated to Console until distconf's one changes
                YDB_LOG_CRIT("Console refused the main config proposed by distconf",
                    {"marker", "NWDC91"},
                    {"status", NKikimrBlobStorage::TEvControllerProposeConfigResponse::EStatus_Name(record.GetStatus())},
                    {"proposedConfigHashVersion", ProposedConfigHashVersion},
                    {"proposedConfigHash", record.GetProposedConfigHash()},
                    {"consoleConfigHash", record.GetConsoleConfigHash()},
                    {"proposedConfigVersion", record.GetProposedConfigVersion()},
                    {"consoleConfigVersion", record.GetConsoleConfigVersion()});
                break;

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::CommitIsNeeded: {
                if (!ProposedConfigHashVersion) {
                    const char *err = "proposed config, but something has gone awfully wrong";
                    YDB_LOG_CRIT(err,
                        {"marker", "NWDC69"},
                        {"storageConfig", StorageConfig.get()},
                        {"proposedConfigHashVersion", ProposedConfigHashVersion},
                        {"mainConfigFetchYamlHash", MainConfigFetchYamlHash},
                        {"mainConfigYamlVersion", MainConfigYamlVersion});
                    Y_DEBUG_ABORT("%s", err);
                    return;
                }

                CommitRequestInFlight = true;
                ConsoleNeedsAnotherCommit = StorageConfig && IsVotingConfig(*StorageConfig)
                    && (!record.HasConsoleConfigVersion() || record.GetConsoleConfigVersion() < std::get<1>(*ProposedConfigHashVersion));
                NTabletPipe::SendData(SelfId(), ConsolePipeId, new TEvBlobStorage::TEvControllerConsoleCommitRequest(
                    ProposedConfigYaml), // FIXME: probably should propagate force here
                        ++CommitRequestCookie);
                return;
            }

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::CommitIsNotNeeded:
                // it's okay, just wait for another configuration change or something like that
                break;

            case NKikimrBlobStorage::TEvControllerProposeConfigResponse::ReverseCommit:
                // just do nothing, we didn't have the config in distconf, possibly it is being enabled
                break;
        }

        ProposedConfigHashVersion.reset();
        ProposedConfigYaml.clear();
        if (configChanged) {
            SendConfigProposeRequest();
        }
    }

    void TDistributedConfigKeeper::Handle(TEvBlobStorage::TEvControllerConsoleCommitResponse::TPtr ev) {
        YDB_LOG_DEBUG("Received TEvControllerConsoleCommitResponse",
            {"marker", "NWDC70"},
            {"consoleConnected", ConsoleConnected},
            {"cookie", ev->Cookie},
            {"commitRequestCookie", CommitRequestCookie},
            {"record", ev->Get()->Record});

        if (!ConsoleConnected || !CommitRequestInFlight || ev->Cookie != CommitRequestCookie) {
            return;
        }
        CommitRequestInFlight = false;
        const bool configChanged = ProposedConfigHashVersion != (StorageConfig && StorageConfig->HasConfigComposite()
            ? std::make_optional(std::make_tuple(MainConfigFetchYamlHash, *MainConfigYamlVersion)) : std::nullopt);
        ProposedConfigHashVersion.reset();
        ProposedConfigYaml.clear();

        const auto& record = ev->Get()->Record;
        switch (record.GetStatus()) {
            case NKikimrBlobStorage::TEvControllerConsoleCommitResponse::SessionMismatch:
                DisconnectFromConsole();
                ConnectToConsole();
                return;

            case NKikimrBlobStorage::TEvControllerConsoleCommitResponse::NotCommitted:
                YDB_LOG_ERROR("Failed to commit config to Console",
                    {"marker", "NWDC46"},
                    {"record", ev->Get()->Record});
                break;

            case NKikimrBlobStorage::TEvControllerConsoleCommitResponse::Committed:
                if (ConsoleNeedsAnotherCommit) {
                    return SendConfigProposeRequest();
                }
                break;
        }

        if (configChanged) {
            SendConfigProposeRequest();
        }
    }

    void TDistributedConfigKeeper::Handle(TEvTabletPipe::TEvClientConnected::TPtr ev) {
        YDB_LOG_DEBUG("Received TEvClientConnected",
            {"marker", "NWDC71"},
            {"consolePipeId", ConsolePipeId},
            {"tabletId", ev->Get()->TabletId},
            {"status", ev->Get()->Status},
            {"clientId", ev->Get()->ClientId},
            {"serverId", ev->Get()->ServerId});
        if (ev->Get()->ClientId == ConsolePipeId) {
            if (ev->Get()->Status == NKikimrProto::OK) {
                Y_ABORT_UNLESS(!ConsoleConnected);
                ConsoleConnected = true;
                SendConfigProposeRequest();
                for (auto& [actorId, yaml, allowUnknownFields, cookie] : ConsoleConfigValidationQ) {
                    Y_ABORT_UNLESS(!cookie);
                    cookie = ++ValidateRequestCookie;
                    NTabletPipe::SendData(SelfId(), ConsolePipeId,
                        new TEvBlobStorage::TEvControllerValidateConfigRequest(yaml, allowUnknownFields), cookie);
                }
            } else {
                OnConsolePipeError();
            }
        }
    }

    void TDistributedConfigKeeper::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr ev) {
        YDB_LOG_DEBUG("Received TEvClientDestroyed",
            {"marker", "NWDC72"},
            {"consolePipeId", ConsolePipeId},
            {"tabletId", ev->Get()->TabletId},
            {"clientId", ev->Get()->ClientId},
            {"serverId", ev->Get()->ServerId});
        if (ev->Get()->ClientId == ConsolePipeId) {
            OnConsolePipeError();
        }
    }

    void TDistributedConfigKeeper::OnConsolePipeError() {
        ConsolePipeId = {};
        ResetConsoleSession();
        ConnectToConsole();
    }

    void TDistributedConfigKeeper::ResetConsoleSession() {
        // the next pipe has to start the session anew with the propose request, as Console accepts requests only through
        // the pipe of the session; the request in flight through the previous pipe gets no answer that would be processed
        ConsoleConnected = false;
        ProposedConfigHashVersion.reset();
        ProposedConfigYaml.clear();
        ProposeRequestInFlight = false;
        CommitRequestInFlight = false;
        ++CommitRequestCookie; // to prevent processing any messages

        // cancel any pending requests
        for (const auto& [actorId, yaml, allowUnknownFields, cookie] : ConsoleConfigValidationQ) {
            auto ev = std::make_unique<TEvBlobStorage::TEvControllerValidateConfigResponse>();
            ev->InternalError = "pipe disconnected";
            Send(actorId, ev.release());
        }
        ConsoleConfigValidationQ.clear();
    }

    std::optional<TString> TDistributedConfigKeeper::UpdateConfigComposite(NKikimrBlobStorage::TStorageConfig& config,
            const TString& yaml, const std::optional<TString>& fetched) {
        TString temp;
        const TString *finalFetchedConfig = fetched ? &fetched.value() : &temp;

        if (!fetched) { // fill in 'to-be-fetched' version of config with version incremented by one
            try {
                auto metadata = NYamlConfig::GetMainMetadata(yaml);
                if (!metadata.Cluster) {
                    if (!HasAppData()) {
                        return "Missing cluster in config YAML";
                    }
                    metadata.Cluster = AppData()->ClusterName;
                }
                metadata.Version = metadata.Version.value_or(0) + 1;
                temp = NYamlConfig::ReplaceMetadata(yaml, metadata);
            } catch (const std::exception& ex) {
                return ex.what();
            }
        }

        TStringStream ss;
        {
            TZstdCompress zstd(&ss);
            SaveSize(&zstd, yaml.size());
            zstd.Write(yaml);
            SaveSize(&zstd, finalFetchedConfig->size());
            zstd.Write(*finalFetchedConfig);
        }
        config.SetConfigComposite(ss.Str());

        return {};
    }

    bool TDistributedConfigKeeper::EnqueueConsoleConfigValidation(TActorId actorId, bool enablingDistconf, TString yaml,
        bool allowUnknownFields) {
        if (!ConsolePipeId) {
            ConnectToConsole(enablingDistconf);
            if (!ConsolePipeId) {
                return false;
            }
        }

        auto& [qActorId, qYaml, qAllowUnknownFields, qCookie] =
            ConsoleConfigValidationQ.emplace_back(actorId, std::move(yaml), allowUnknownFields, 0);

        if (ConsoleConnected) {
            qCookie = ++ValidateRequestCookie;
            NTabletPipe::SendData(SelfId(), ConsolePipeId,
                new TEvBlobStorage::TEvControllerValidateConfigRequest(qYaml, qAllowUnknownFields), qCookie);
        }

        return true;
    }

}
