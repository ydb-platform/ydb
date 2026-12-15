#include "ydb_root.h"
#include "ydb_update.h"
#include "ydb_version.h"

#include <ydb/public/lib/ydb_cli/commands/ydb_service_topic.h>
#include <ydb/public/lib/ydb_cli/common/oidc.h>
#include <ydb/public/lib/ydb_cli/common/scheme_path_completer.h>
#include <ydb/public/lib/ydb_cli/common/ydb_updater.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/iam/iam.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/oauth2_token_exchange/from_file.h>

#include <library/cpp/getopt/small/completer.h>
#include <library/cpp/resource/resource.h>
#include <util/string/strip.h>

#include <filesystem>

namespace NYdb::NConsoleClient {

TVector<NTopic::ECodec> InitAllowedCodecs() {
    return {NTopic::ECodec::RAW, NTopic::ECodec::ZSTD, NTopic::ECodec::GZIP};
}

TClientCommandRoot::TClientCommandRoot(const TString& name, const TClientSettings& settings)
    : TClientCommandRootCommon(name, settings)
{
}

void TClientCommandRoot::FillConfig(TConfig& config) {
    TClientCommandRootCommon::FillConfig(config);
    config.IamEndpoint = NYdb::NIam::DEFAULT_ENDPOINT;
}

void TClientCommandRoot::SetCredentialsGetter(TConfig& config) {
    config.CredentialsGetter = [](const TClientCommand::TConfig& config) {
        if (config.SecurityToken) {
            return CreateOAuthCredentialsProviderFactory(config.SecurityToken);
        }
        if (config.UseStaticCredentials) {
            if (!config.StaticCredentials.User.empty()) {
                return CreateLoginCredentialsProviderFactory(config.StaticCredentials);
            }
        }
        if (config.UseOauth2TokenExchange) {
            if (config.Oauth2KeyFile) {
                return CreateOauth2TokenExchangeFileCredentialsProviderFactory(config.Oauth2KeyFile, config.IamEndpoint);
            }
        }
        if (config.UseIamAuth) {
            if (config.YCToken) {
                return CreateIamOAuthCredentialsProviderFactory(
                    { {.Endpoint = config.IamEndpoint, .CaCerts = config.CaCerts}, config.YCToken });
            }
            if (config.UseMetadataCredentials) {
                return CreateIamCredentialsProviderFactory();
            }
            if (config.SaKeyParams) {
                return CreateIamJwtParamsCredentialsProviderFactory(
                    { {.Endpoint = config.IamEndpoint, .CaCerts = config.CaCerts}, config.SaKeyParams });
            }
            if (config.SaKeyFile) {
                return CreateIamJwtFileCredentialsProviderFactory(
                    { {.Endpoint = config.IamEndpoint, .CaCerts = config.CaCerts}, config.SaKeyFile });
            }
        }
        if (config.Oidc.IsConfigured()) {
            return CreateCliOidcCredentialsProviderFactory(config.Oidc);
        }
        return CreateInsecureCredentialsProviderFactory();
    };
}

TYdbClientCommandRoot::TYdbClientCommandRoot(const TString& name, const TClientSettings& settings)
    : TClientCommandRoot(name, settings)
{
    if (settings.StorageUrl.has_value()) {
        AddCommand(std::make_unique<TCommandUpdate>());
    }
    AddCommand(std::make_unique<TCommandVersion>());
}

namespace {
    void RemoveOption(NLastGetopt::TOpts& opts, const TString& name) {
        for (auto opt = opts.Opts_.begin(); opt != opts.Opts_.end(); ++opt) {
            if (opt->Get()->GetName() == name) {
                opts.Opts_.erase(opt);
                return;
            }
        }
    }
} // anonymous namespace

void TClientCommandRoot::Config(TConfig& config) {
    TClientCommandRootCommon::Config(config);
    RemoveOption(config.Opts->GetOpts(), "svnrevision");
}

TClientCommand::TConfig TClientCommandRoot::MakeEmbeddedConfig(const TConfig& parent, char** clientArgv) {
    TConfig config(parent.ArgC, clientArgv);
    // Interactive sessions replay the original argv, not the combined name used for help.
    config.InitialArgC = parent.InitialArgC;
    config.InitialArgV = parent.InitialArgV;
    return config;
}

int TYdbClientCommandRoot::Run(TConfig& config) {
    if (config.StorageUrl.has_value() && config.NeedToCheckForUpdate) {
        TYdbUpdater updater(config.StorageUrl.value());
        updater.PrintUpdateMessageIfNeeded(config.ForceVersionCheck);
    }

    return TClientCommandRoot::Run(config);
}

namespace {

TClientSettings MakeClientSettings(bool enableShellCompletion = true) {
    TClientSettings settings;
    settings.EnableSsl = true;
    settings.UseAccessToken = true;
    settings.UseDefaultTokenFile = false;
    settings.UseIamAuth = true;
    settings.UseStaticCredentials = true;
    settings.UseOauth2TokenExchange = true;
    settings.UseExportToYt = false;
    settings.MentionUserAccount = false;
    settings.YdbDir = "ydb";
    settings.EnableShellCompletion = enableShellCompletion;
    return settings;
}

// Build the client tree only for "client" invocations or detailed server help.
class TEmbeddedYdbClientCommand final : public TClientCommand {
public:
    TEmbeddedYdbClientCommand()
        : TClientCommand("client", {}, "Run the YDB CLI")
    {}

    // Parse the remaining arguments with a fresh client configuration in Run().
    void Prepare(TConfig&) override {}

    int Run(TConfig& config) override {
        std::string invocation = std::string(config.InitialArgV[0]) + " client";
        TVector<char*> argv(config.ArgV, config.ArgV + config.ArgC);
        argv.front() = invocation.data();
        argv.push_back(nullptr);

        TClientCommandRoot root(TString(invocation), Settings);
        root.Opts.SetTitle("YDB client");
        auto clientConfig = TClientCommandRoot::MakeEmbeddedConfig(config, argv.data());
        try {
            return root.Process(clientConfig);
        } catch (const NStatusHelpers::TYdbErrorException& e) {
            Cerr << e;
            return EXIT_FAILURE;
        } catch (const std::exception& e) {
            Cerr << e.what() << Endl;
            return EXIT_FAILURE;
        }
    }

    void RenderCommandDescription(TStringStream& stream, bool renderTree, const NColorizer::TColors& colors,
        RenderEntryType type, TString prefix, bool shortForm) override
    {
        if (renderTree) {
            TClientCommandRoot root(Name, Settings);
            root.Description = Description;
            root.RenderCommandDescription(stream, renderTree, colors, type, std::move(prefix), shortForm);
        } else {
            TClientCommand::RenderCommandDescription(stream, false, colors, type, std::move(prefix), shortForm);
        }
    }

private:
    const TClientSettings Settings = MakeClientSettings(/*enableShellCompletion=*/false);
};

} // anonymous namespace

std::unique_ptr<TClientCommand> CreateEmbeddedYdbClientCommand() {
    return std::make_unique<TEmbeddedYdbClientCommand>();
}

int NewYdbClient(int argc, char** argv) {
    auto schemeCtx = DetectSchemeCompletion(argc, const_cast<const char**>(argv));

    if (!schemeCtx) {
        NLastGetopt::NComp::TCustomCompleter::FireCustomCompleter(
            argc, const_cast<const char**>(argv));
    }

    auto settings = MakeClientSettings();
    settings.StorageUrl = "https://storage.yandexcloud.net/yandexcloud-ydb/release";

    settings.BuildInfoProvider = []() -> NYdb::NConsoleClient::TYdbCliBuildInfo {
        TString version;
        try {
            version = StripString(NResource::Find("version.txt"));
        } catch (...) {
        }
        if (version.empty()) {
            version = "0.0.0";
        }
        return {"ydb-cli", version};
    };

    auto commandsRoot = MakeHolder<TYdbClientCommandRoot>(std::filesystem::path(argv[0]).stem().string(), settings);
    commandsRoot->Opts.SetTitle("YDB client");
    if (schemeCtx) {
        commandsRoot->SetSchemeCompletionContext(std::move(*schemeCtx));
    }
    TClientCommand::TConfig config(argc, argv);
    return commandsRoot->Process(config);
}

} // namespace NYdb::NConsoleClient
