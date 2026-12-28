#include "ydb_node_config.h"
#include <util/system/fs.h>
#include <util/folder/dirut.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/config/config.h>

namespace NYdb::NConsoleClient::NNodeConfig {

constexpr const char* CONFIG_FILE_NAME = "config.yaml";

TCommandNodeConfig::TCommandNodeConfig()
    : TClientCommandTree("config", {}, "Node-wide configuration")
{
    AddCommand(std::make_unique<TCommandNodeConfigInit>());
}

TCommandNodeConfigInit::TCommandNodeConfigInit()
    : TYdbCommand("init", {}, "Initialize node configuration")
{
}

void TCommandNodeConfigInit::Config(TConfig& config) {
    TYdbCommand::Config(config);
    config.Opts->AddLongOption('f', "from-config", "Path to the initial configuration file.")
        .RequiredArgument("[config.yaml]").StoreResult(&ConfigYamlPath);
    config.Opts->AddLongOption('d', "config-dir", "Path to the directory for storing configuration files.")
        .Required().RequiredArgument("[directory]").StoreResult(&ConfigDirPath);
    config.Opts->AddLongOption('s', "seed-node", "Endpoint of the seed node from which the configuration will be fetched.")
        .RequiredArgument("[HOST:PORT]").StoreResult(&SeedNodeEndpoint);
    config.Opts->MutuallyExclusive("from-config", "seed-node");
    config.SetFreeArgsNum(0);
    config.AllowEmptyDatabase = true;
    config.AllowEmptyAddress = true;
}

bool TCommandNodeConfigInit::SaveConfig(const TString& config, const TString& configName, const TString& configDirPath) {
    try {
        TString tempPath = TStringBuilder() << configDirPath << "/temp_" << configName;
        TString configPath = TStringBuilder() << configDirPath << "/" << configName;

        {
            TFileOutput tempFile(tempPath);
            tempFile << config;
            tempFile.Flush();

            if (Chmod(tempPath.c_str(), S_IRUSR | S_IRGRP | S_IROTH) != 0) {
                return false;
            }
        }

        return NFs::Rename(tempPath, configPath);
    } catch (const std::exception& e) {
        return false;
    }
}

int TCommandNodeConfigInit::Run(TConfig& config) {
    if (NFs::Exists(ConfigDirPath + "/storage.yaml")) {
        Cerr << "Cannot initialize " << ConfigDirPath << " with a separate storage.yaml. "
             << "Automatic migration to a single config.yaml is not supported." << Endl;
        return EXIT_FAILURE;
    }
    MakePathIfNotExist(ConfigDirPath.c_str());
    TString configYaml;

    if (SeedNodeEndpoint) {
        config.Address = SeedNodeEndpoint;
        auto driver = CreateDriver(config);
        auto client = NYdb::NConfig::TConfigClient(driver);

        auto result = client.FetchAllConfigs().GetValueSync();
        NStatusHelpers::ThrowOnErrorOrPrintIssues(result);
        for (const auto& entry : result.GetConfigs()) {
            if (std::holds_alternative<NYdb::NConfig::TMainConfigIdentity>(entry.Identity)) {
                configYaml = entry.Config;
            }
        }
        if (configYaml.empty()) {
            Cerr << "No main config found" << Endl;
            return EXIT_FAILURE;
        }
    } else {
        configYaml = TFileInput(ConfigYamlPath).ReadAll();
    }

    if (!SaveConfig(configYaml, CONFIG_FILE_NAME, ConfigDirPath)) {
        Cerr << "Failed to save config to " << ConfigDirPath << Endl;
        return EXIT_FAILURE;
    }
    Cout << "Initialized config in " << ConfigDirPath << "/" << CONFIG_FILE_NAME << Endl;
    return EXIT_SUCCESS;
}

} // namespace NYdb::NConsoleClient::NNodeConfig
