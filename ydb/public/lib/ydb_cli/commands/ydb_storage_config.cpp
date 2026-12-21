#include "ydb_storage_config.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/config/config.h>
#include <ydb/library/yaml_config/public/yaml_config.h>

#include <openssl/sha.h>

#include <util/folder/path.h>
#include <util/string/hex.h>

using namespace NKikimr;

namespace NYdb::NConsoleClient::NStorageConfig {

TString WrapYaml(const TString& yaml) {
    auto doc = NFyaml::TDocument::Parse(yaml);

    TStringStream out;
    out << (doc.HasExplicitDocumentStart() ? "" : "---\n")
        << doc << (yaml[yaml.size() - 1] != '\n' ? "\n" : "");

    return out.Str();
}

TCommandStorageConfig::TCommandStorageConfig(std::optional<bool> overrideOnlyExplicitProfile)
    : TClientCommandTree("storage", {}, "Storage config")
    , OverrideOnlyExplicitProfile(overrideOnlyExplicitProfile)
{
    AddCommand(std::make_unique<TCommandStorageConfigFetch>());
    AddCommand(std::make_unique<TCommandStorageConfigReplace>());
}

void TCommandStorageConfig::PropagateFlags(const TCommandFlags& flags) {
    TClientCommand::PropagateFlags(flags);

    if (OverrideOnlyExplicitProfile) {
        OnlyExplicitProfile = *OverrideOnlyExplicitProfile;
    }

    for (auto& [_, cmd] : SubCommands) {
        cmd->PropagateFlags(TCommandFlags{.Dangerous = Dangerous, .OnlyExplicitProfile = OnlyExplicitProfile});
    }
}

TCommandStorageConfigFetch::TCommandStorageConfigFetch()
    : TYdbCommand("fetch", {}, "Fetch storage config")
{
}

void TCommandStorageConfigFetch::Config(TConfig& config) {
    TYdbCommand::Config(config);
    config.SetFreeArgsNum(0);
}

void TCommandStorageConfigFetch::Parse(TConfig& config) {
    TClientCommand::Parse(config);
}

int TCommandStorageConfigFetch::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    auto client = NYdb::NConfig::TConfigClient(driver);

    auto result = client.FetchAllConfigs().GetValueSync();
    NStatusHelpers::ThrowOnError(result);

    for (const auto& entry : result.GetConfigs()) {
        if (std::holds_alternative<NYdb::NConfig::TMainConfigIdentity>(entry.Identity) && !entry.Config.empty()) {
            Cout << WrapYaml(TString(entry.Config));
            return EXIT_SUCCESS;
        }
    }

    Cerr << "No config returned." << Endl;
    return EXIT_FAILURE;
}

TCommandStorageConfigReplace::TCommandStorageConfigReplace()
    : TYdbCommand("replace", {}, "Replace storage config")
{
}

void TCommandStorageConfigReplace::Config(TConfig& config) {
    TYdbCommand::Config(config);
    config.Opts->AddLongOption('f', "filename", "Path to the configuration file")
        .Required().RequiredArgument("[config.yaml]").StoreResult(&Filename);
    config.SetFreeArgsNum(0);
}

void TCommandStorageConfigReplace::Parse(TConfig& config) {
    TClientCommand::Parse(config);
    ClusterYaml = Filename == "-" ? Cin.ReadAll() : TFileInput(Filename).ReadAll();
}

int TCommandStorageConfigReplace::Run(TConfig& config) {
    auto driver = CreateDriver(config);
    auto client = NYdb::NConfig::TConfigClient(driver);

    auto status = client.ReplaceConfig(ClusterYaml).GetValueSync();
    NStatusHelpers::ThrowOnError(status);

    if (!status.GetIssues()) {
        Cout << status << Endl;
    }

    return EXIT_SUCCESS;
}

}
