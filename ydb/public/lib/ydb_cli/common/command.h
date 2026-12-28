#pragma once

#include "build_info.h"
#include "common.h"
#include "oidc_options.h"
#include "client_command_options.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/credentials.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/credentials/oauth2_token_exchange/from_file.h>

#include <library/cpp/getopt/last_getopt.h>
#include <library/cpp/colorizer/colors.h>
#include <library/cpp/logger/priority.h>
#include <util/generic/strbuf.h>
#include <util/generic/vector.h>
#include <util/charset/utf8.h>
#include <util/string/type.h>
#include <util/system/info.h>
#include <string>
#include <functional>
#include <optional>

namespace NYdb::NConsoleClient {

struct TCommandFlags {
    bool Dangerous = false;
    bool OnlyExplicitProfile = false;
};

struct TAiPresetConfig {
    TString Name;
    TString ApiType;
    TString ApiEndpoint;
    TString ModelName;
};

struct TAiTokenConfig {
    TString Token;
    bool WasUpdated = false;
};

class TClientCommand {
protected:
    TClientCommand() = default;
public:
    static bool TIME_REQUESTS; // measure time of requests
    static bool PROGRESS_REQUESTS; // display progress of long requests
    TString Name;
    TVector<TString> Aliases;
    TString Description;
    TString CompletionDescription;
    bool Visible = true;
    bool Hidden = false;
    bool Dangerous = false;
    bool Experimental = false;
    bool Local = false;
    bool OnlyExplicitProfile = false;
    const TClientCommand* Parent;
    TClientCommandOptions Opts;
    TString Argument;
    TMap<ui32, TString> Args;

    TClientCommand(
        const TString& name,
        const std::initializer_list<TString>& aliases = std::initializer_list<TString>(),
        const TString& description = TString(),
        bool visible = true);

    class TConfig {
        struct TCommandInfo {
            TString Name;
            NLastGetopt::TOpts* Options;
        };

        struct TConnectionParam {
            TString Value;
            TString Source;
        };

    public:
        using TCredentialsGetter = std::function<std::shared_ptr<ICredentialsProviderFactory>(const TClientCommand::TConfig&)>;
        using TUsageInfoGetter = std::function<TString(const std::vector<TString>&)>;

        class TArgSetting {
        public:
            void Set(size_t value) {
                Value = value;
                IsSet = true;
            }

            size_t Get() const {
                return Value;
            }

            bool GetIsSet() const {
                return IsSet;
            }

        private:
            size_t Value = 0;
            bool IsSet = false;
        };

        struct TArgSettings {
            TArgSetting Min;
            TArgSetting Max;
        };

        int ArgC;
        char** ArgV;
        int InitialArgC;
        char** InitialArgV;
        bool IsEmbeddedClient = false;
        // Commands that print follow-up invocations can request explicit, non-secret connection arguments.
        std::optional<TVector<TString>> ConnectionHintArgs;
        TClientCommandOptions* Opts = nullptr;
        const TOptionsParseResult* ParseResult;
        TVector<TString> Tokens;
        TString SecurityToken;
        TList<TCommandInfo> ParentCommands;
        THashSet<TString> ExecutableOptions;
        bool HasExecutableOptions = false;
        TString Path;
        TArgSettings ArgsSettings;
        TString Address;
        TString Database;
        TString CaCerts;
        TString CaCertsFile;
        TString ClientCert;
        TString ClientCertPrivateKey;
        TString ClientCertPrivateKeyPassword;
        TString ClientCertFile;
        TString ClientCertPrivateKeyFile;
        TString ClientCertPrivateKeyPasswordFile;

        // Client cert initialization.
        // Parses certificate from dirrefent formats.
        // Can ask for password if private key is protected with password and it is not set in options.
        void InitClientCert();

        TMap<TString, TVector<TConnectionParam>> ConnectionParams;
        bool UseAllNodes = false;
        bool EnableSsl = false;
        bool SkipDiscovery = false;
        bool IsNetworkIntensive = false;
        bool UsePerChannelTcpConnection = false;
        TString Oauth2KeyFile;
        TString Oauth2KeyParams;
        TOidcCliOptions Oidc;

        ui32 VerbosityLevel = 0;
        size_t HelpCommandVerbosityLevel = 1; // No options -h or one - 1, -hh - 2, -hhh - 3 etc

        bool JsonUi64AsText = false;
        bool JsonBinaryAsBase64 = false;

        ui64 TabletId; // admin tablet #
        ui32 NodeId; // admin node #
        TString Tenant; // admin tenant name
        TString SlotId; // admin slot id

        TLoginCredentialsParams StaticCredentials;

        TString YCToken;
        bool UseMetadataCredentials = false;
        TString SaKeyFile;
        TString SaKeyParams;
        TString IamEndpoint;
        TString ChosenAuthMethod;

        TString ProfileFile;
        TString AiProfileFile = GetHomeDir() + "/.config/ydb/ai_profiles.yaml";
        bool UseAccessToken = true;
        bool UseIamAuth = false;
        bool UseStaticCredentials = false;
        bool UseOauth2TokenExchange = false;
        bool UseExportToYt = true;
        // Whether a command needs a connection to YDB
        bool NeedToConnect = true;
        bool NeedToCheckForUpdate = true;
        bool ForceVersionCheck = false;
        bool AllowEmptyDatabase = false;
        bool AllowEmptyAddress = false;
        bool OnlyExplicitProfile = false;
        bool AssumeYes = false;
        std::optional<std::string> StorageUrl = std::nullopt;
        bool EnableAiInteractive = false;
        bool EnableInteractiveTransactions = false;
        TUsageInfoGetter UsageInfoGetter;

        // Filled by ValidateAndRun to point at the leaf command being executed
        const TClientCommand* ActiveLeafCommand = nullptr;
        // If non-empty, overrides the computed ydb-cli-... build info tag
        TString BuildInfoCommandTag;

        std::function<TYdbCliBuildInfo()> BuildInfoProvider;
        const TYdbCliBuildInfo& GetBuildInfo();

        TCredentialsGetter CredentialsGetter;
        std::shared_ptr<ICredentialsProviderFactory> SingletonCredentialsProviderFactory = nullptr;

        TConfig(int argc, char** argv);

        std::shared_ptr<ICredentialsProviderFactory> GetSingletonCredentialsProviderFactory();

        bool HasHelpCommand() const {
            return HasArgs({ "--help" }) || HasArgs({ "-h" }) || HasArgs({ "-hh" }) || HasArgs({ "-?" }) || HasArgs({ "--help-ex" });
        }

        static size_t ParseHelpCommandVerbosity(int argc, char** argv);

        bool IsVerbose() const {
            return VerbosityLevel > 0;
        }

        void SetFreeArgsMin(size_t value) {
            ArgsSettings.Min.Set(value);
            Opts->SetFreeArgsMin(value);
        }

        void SetFreeArgsMax(size_t value) {
            ArgsSettings.Max.Set(value);
            Opts->SetFreeArgsMax(value);
        }

        void SetFreeArgsNum(size_t minValue, size_t maxValue) {
            ArgsSettings.Min.Set(minValue);
            ArgsSettings.Max.Set(maxValue);
            Opts->SetFreeArgsNum(minValue, maxValue);
        }

        void SetFreeArgsNum(size_t value) {
            SetFreeArgsNum(value, value);
        }

        void CheckParamsCount() {
            size_t count = GetParamsCount();
            if (HasHelpCommand() || HasExecutableOptions) {
                return;
            }
            bool minSet = ArgsSettings.Min.GetIsSet();
            size_t minValue = ArgsSettings.Min.Get();
            bool maxSet = ArgsSettings.Max.GetIsSet();
            size_t maxValue = ArgsSettings.Max.Get();
            bool minFailed = minSet && count < minValue;
            bool maxFailed = maxSet && count > maxValue;
            if (minFailed || maxFailed) {
                TStringBuilder errorMessage;
                if (minSet && maxSet) {
                    if (minValue == maxValue) {
                        errorMessage << "Command " << ArgV[0]
                            << " requires exactly " << minValue << " free arg(s).";
                    } else {
                        errorMessage << "Command " << ArgV[0]
                            << " requires from " << minValue << " to " << maxValue << " free arg(s).";
                    }
                } else if (minFailed) {
                    errorMessage << "Command " << ArgV[0]
                        << " requires at least " << minValue << " free arg(s).";
                } else {
                    errorMessage << "Command " << ArgV[0]
                        << " requires at most " << maxValue << " free arg(s).";
                }
                if (count == 0) {
                    Cerr << errorMessage << Endl;
                    PrintHelpAndExit();
                } else {
                    throw TMisuseException() << errorMessage;
                }
            }
        }

        void PrintHelpAndExit() {
            NLastGetopt::TOptsParser parser(&Opts->GetOpts(), ArgC, ArgV);
            parser.PrintUsage(Cerr);
            throw TNeedToExitWithCode(EXIT_FAILURE);
        }

        // Build a driver config WITHOUT any CLI build info; the underlying
        // driver will only carry the default SDK build info.
        // Use this method only if you want to use the driver without the CLI build info intentionally.
        TDriverConfig CreateDriverConfig();

        // Build a driver config and append CLI build info plus a command tag.
        // If buildInfoCommandTag is empty, the tag is derived from the active
        // command chain via GetBuildInfoCommandTag().
        TDriverConfig CreateDriverConfigWithBuildInfo(const TString& buildInfoCommandTag = "");

        TString GetBuildInfoCommandTag() const;

        size_t GetNetworkThreadNum() const;

    private:
        std::optional<TYdbCliBuildInfo> CachedBuildInfo_;

        size_t GetParamsCount() {
            size_t result = 0;
            bool optionArgument = false;
            for (int i = 1; i < ArgC; ++i) {
                char* pos = ArgV[i];
                if (!optionArgument && TStringBuf(pos) == "--") {
                    // Everything after the option terminator is a positional argument, even "-id".
                    return result + (ArgC - i - 1);
                }
                while (*pos == '\"' || *pos == '\'') {
                    ++pos;
                }
                if (*pos == '-') {
                    optionArgument = true;
                    // Exclude --opt=value  case
                    while (*pos != '\0') {
                        if (*pos == '=') {
                            optionArgument = false;
                            break;
                        }
                        ++pos;
                    }
                    // Exclude opts with no arguments
                    const NLastGetopt::TOpt* opt;
                    pos = ArgV[i] + 1;
                    if (*pos == '-') {
                        char* end = pos + 1;
                        while (*end != '\0' && *end != '\'' && *end != '\"') {
                            ++end;
                        }
                        opt = Opts->GetOpts().FindLongOption(TString(pos + 1, end));
                    } else {
                        opt = Opts->GetOpts().FindCharOption(*pos);
                    }
                    if (opt && opt->GetHasArg() == NLastGetopt::NO_ARGUMENT) {
                        optionArgument = false;
                    } else if (opt && opt->GetHasArg() == NLastGetopt::REQUIRED_ARGUMENT) {
                        // A separate required value is never an option, even in "--priority -10".
                        if (optionArgument && (*pos == '-' || pos[1] == '\0')) {
                            ++i;
                        }
                        optionArgument = false;
                    }
                } else {
                    if (optionArgument) {
                        optionArgument = false;
                    } else {
                        ++result;
                    }
                }
            }
            return result;
        }

        bool HasArgs(const std::vector<TString>& args) const {
            for (const auto& arg : args) {
                bool found = false;
                for (int i = 0; i < InitialArgC; ++i) {
                    if (InitialArgV[i] == arg) {
                        found = true;
                        break;
                    }
                }
                if (!found) {
                    return false;
                }
            }
            return true;
        }
    };

    class TOptsParseOneLevelResult : public TOptionsParseResult {
        TOptsParseOneLevelResult(TConfig& config, std::pair<int, const char**> argv);
        static std::pair<int, const char**> GetArgv(TConfig& config);

    public:
        TOptsParseOneLevelResult(TConfig& config);
    };

    virtual ~TClientCommand() {}

    virtual int Process(TConfig& config);
    void PrepareOptions(TConfig& config, bool validate = true);
    virtual void Prepare(TConfig& config);
    /*
      This method will be called after all child
      commands set their flags, so we can change
      behavior of particular environment/cli params
      handling, for example change requirements for
      database, profile and endpoint params
    */
    virtual void ExtractParams(TConfig& config);
    virtual bool Prompt(TConfig& config);
    virtual int ValidateAndRun(TConfig& config);
    virtual void PropagateFlags(const TCommandFlags& flags) {
        Dangerous |= flags.Dangerous;
        OnlyExplicitProfile |= flags.OnlyExplicitProfile;
    }
    virtual TClientCommand* FindNextCommand(TString cmd) const;

    enum RenderEntryType {
        BEGIN,
        MIDDLE,
        END
    };

    virtual void RenderCommandDescription(
        TStringStream& stream,
        bool renderTree,
        const NColorizer::TColors& colors = NColorizer::TColors(false),
        RenderEntryType type = BEGIN,
        TString prefix = {},
        bool shortForm = false
    );

    virtual bool IsExperimental() const { return Experimental; }

    void Hide();
    void MarkDangerous();
    void UseOnlyExplicitProfile();

    const TString& GetCompletionDescription() const {
        return CompletionDescription ? CompletionDescription : Description;
    }

protected:
    virtual void Config(TConfig& config);
    virtual void SaveParseResult(TConfig& config);
    virtual void Parse(TConfig& config);
    virtual void Validate(TConfig& config);
    virtual int Run(TConfig& config);

    // A scoped warning for commands where only some options or object types use a draft API.
    TString ExperimentalNote;
    void PrintHelpDescription(TStringStream& stream, const NColorizer::TColors& colors, bool isTree) const;

    void SetFreeArgTitle(size_t pos, const TString& title, const TString& help);
    virtual void SetCustomUsage(TConfig& config);

protected:
    std::shared_ptr<TOptionsParseResult> ParseResult;

private:
    void HideOption(const TString& name);
    void ChangeOptionDescription(const TString& name, const TString& description);
    void CheckForExecutableOptions(TConfig& config);

    constexpr static int DESCRIPTION_ALIGNMENT = 28;

    friend class TYdbCommandAutoCompletionWrapper;
    friend class TYdbCommandTreeAutoCompletionWrapper;
};

class TClientCommandTree : public TClientCommand {
public:
    TClientCommandTree(const TString& name, const std::initializer_list<TString>& aliases = std::initializer_list<TString>(), const TString& description = TString());
    void AddCommand(std::unique_ptr<TClientCommand> command);
    void AddHiddenCommand(std::unique_ptr<TClientCommand> command);
    void AddDangerousCommand(std::unique_ptr<TClientCommand> command);
    virtual void Prepare(TConfig& config) override;
    void RenderCommandDescription(
        TStringStream& stream,
        bool renderTree,
        const NColorizer::TColors& colors = NColorizer::TColors(false),
        RenderEntryType type = BEGIN,
        TString prefix = {},
        bool shortForm = false
    ) override;
    bool IsExperimental() const override;
    virtual void SetFreeArgs(TConfig& config);
    bool HasSelectedCommand() const { return SelectedCommand; }

protected:
    virtual void Config(TConfig& config) override;
    virtual void SaveParseResult(TConfig& config) override;
    virtual void Parse(TConfig& config) override;
    virtual int Run(TConfig& config) override;
    virtual void PropagateFlags(const TCommandFlags& flags) override {
        TClientCommand::PropagateFlags(flags);
        for (auto& [_, cmd] : SubCommands) {
            cmd->PropagateFlags(TCommandFlags{.Dangerous = Dangerous, .OnlyExplicitProfile = OnlyExplicitProfile});
        }
    }
    TClientCommand* FindNextCommand(TString cmd) const override;

    TClientCommand* SelectedCommand;

    bool HasOptionsToShow();

    TMap<TString, std::unique_ptr<TClientCommand>> SubCommands;
    TMap<TString, TString> Aliases;

    friend class TYdbCommandTreeAutoCompletionWrapper;
};

class TCommandWithPath {
protected:
    // Get path from free argument and adjust it
    void ParsePath(const TClientCommand::TConfig& config, const size_t argPos, bool isPathOptional = false);
    void AdjustPath(const TClientCommand::TConfig& config);

    TString Path;
};

class TCommandWithTopicName {
protected:
    void ParseTopicName(const TClientCommand::TConfig& config, const size_t argPos);

    TString TopicName;
};

} // namespace NYdb::NConsoleClient
