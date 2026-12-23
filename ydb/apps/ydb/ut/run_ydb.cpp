#include "run_ydb.h"

#include <util/generic/yexception.h>
#include <util/system/shellcommand.h>
#include <util/system/env.h>
#include <util/folder/tempdir.h>
#include <util/stream/str.h>
#include <util/string/cast.h>
#include <util/string/printf.h>
#include <util/string/split.h>
#include <util/string/strip.h>

#include <library/cpp/testing/common/env.h>
#include <library/cpp/testing/unittest/registar.h>

#include <memory>

TString GetYdbEndpoint()
{
    return GetEnv("YDB_ENDPOINT");
}

TString GetYdbDatabase()
{
    return GetEnv("YDB_DATABASE");
}

class TShellCommandEnvScope {
public:
    explicit TShellCommandEnvScope(const THashMap<TString, TString>& env) {
        const TStringBuf varsToUnset[] = {
            "YDB_ENDPOINT",
            "YDB_DATABASE",
            "YDB_USER",
            "YDB_PASSWORD",
            "YDB_TOKEN",
            "IAM_TOKEN",
            "YC_TOKEN",
            "USE_METADATA_CREDENTIALS",
            "SA_KEY_FILE",
            "YDB_OAUTH2_KEY_FILE",
            "YDB_OIDC_CONFIG",
            "YDB_OIDC_ISSUER",
            "YDB_OIDC_FLOW",
            "YDB_OIDC_CLIENT_ID",
            "YDB_OIDC_CLIENT_SECRET",
            "YDB_OIDC_ACCESS_TOKEN",
            "YDB_OIDC_SCOPE",
            "YDB_OIDC_CACHE_PATH",
            "YDB_CA_FILE",
            "YDB_CLIENT_CERT_FILE",
            "YDB_CLIENT_CERT_KEY_FILE",
            "YDB_CLIENT_CERT_KEY_PASSWORD",
            "YDB_CLIENT_CERT_KEY_PASSWORD_FILE",
            "YDB_ENCRYPTION_KEY",
            "YDB_ENCRYPTION_KEY_FILE",
        };
        for (const TStringBuf var : varsToUnset) {
            if (!env.contains(TString{var})) {
                Unset(TString{var});
            }
        }
        for (const auto& [key, value] : env) {
            Set(key, value);
        }
        if (!env.contains("HOME")) {
            TempHomeDir = std::make_unique<TTempDir>();
            Set("HOME", TempHomeDir->Name());
        }
    }

    ~TShellCommandEnvScope() {
        for (const auto& [key, value] : Env) {
            if (value) {
                SetEnv(key, *value);
            } else {
                UnsetEnv(key);
            }
        }
    }

    void Set(const TString& key, const TString& value) {
        Env[key] = TryGetEnv(key);
        SetEnv(key, value);
    }

    void Unset(const TString& key) {
        Env[key] = TryGetEnv(key);
        UnsetEnv(key);
    }

    THashMap<TString, TMaybe<TString>> Env;
    std::unique_ptr<TTempDir> TempHomeDir;
};

TString RunYdb(const TList<TString>& args1, const TList<TString>& args2, bool checkExitCode, bool autoAddEndpointAndDatabase, const THashMap<TString, TString>& env, int expectedExitCode, TString* stderrOutput)
{
    TShellCommand command(BinaryPath(GetEnv("YDB_CLI_BINARY")));

    if (autoAddEndpointAndDatabase) {
        command << "-e" << ("grpc://" + GetYdbEndpoint());
        command << "-d" << GetYdbDatabase();
    }

    for (auto& arg : args1) {
        command << arg;
    }

    for (auto& arg : args2) {
        command << arg;
    }

    TShellCommandEnvScope envScope(env);
    command.Run().Wait();

    if (checkExitCode && (command.GetExitCode() != expectedExitCode)) {
        ythrow yexception() << Endl <<
            "command: " << command.GetQuotedCommand() << Endl <<
            "exitcode: " << command.GetExitCode() << Endl <<
            "stdout: " << Endl << command.GetOutput() << Endl <<
            "stderr: " << Endl << command.GetError() << Endl;
    }

    if (stderrOutput) {
        *stderrOutput = command.GetError();
    }
    return command.GetOutput();
}

TString RunYdbWithInput(const TList<TString>& args1, const TList<TString>& args2, const TString& input, bool checkExitCode, bool autoAddEndpointAndDatabase, const THashMap<TString, TString>& env, int expectedExitCode, TString* stderrOutput)
{
    TShellCommandOptions options;
    TStringInput inputStream(input);
    options.InputStream = &inputStream;
    options.SetCloseInput(true);
    TShellCommand command(BinaryPath(GetEnv("YDB_CLI_BINARY")), options);

    if (autoAddEndpointAndDatabase) {
        command << "-e" << ("grpc://" + GetYdbEndpoint());
        command << "-d" << GetYdbDatabase();
    }

    for (auto& arg : args1) {
        command << arg;
    }

    for (auto& arg : args2) {
        command << arg;
    }

    TShellCommandEnvScope envScope(env);
    command.Run().Wait();

    if (checkExitCode && (command.GetExitCode() != expectedExitCode)) {
        ythrow yexception() << Endl <<
            "command: " << command.GetQuotedCommand() << Endl <<
            "exitcode: " << command.GetExitCode() << Endl <<
            "stdout: " << Endl << command.GetOutput() << Endl <<
            "stderr: " << Endl << command.GetError() << Endl;
    }

    if (stderrOutput) {
        *stderrOutput = command.GetError();
    }
    return command.GetOutput();
}

ui64 GetMostRecentValue(const TString& output)
{
    TVector<TString> lines, columns;

    Split(output, "\n", lines);
    Split(lines.back(), "\t", columns);

    return FromString<ui64>(columns.back());
}

ui64 GetFullTimeValue(const TString& output)
{
    return GetMostRecentValue(output);
}

ui64 GetCommitTimeValue(const TString& output)
{
    return GetMostRecentValue(output);
}

THashSet<TString> GetCodecsList(const TString& output)
{
    THashSet<TString> result;

    TVector<TString> lines;
    Split(output, "\n", lines);

    for (auto& line : lines) {
        TVector<TString> fields;
        Split(line, ":", fields);

        if (fields[0] == "SupportedCodecs") {
            TVector<TString> codecs;
            Split(fields[1], ",", codecs);
            for (auto& codec : codecs) {
                result.insert(Strip(codec));
            }
        }
    }

    return result;
}

void UnitAssertColumnsOrder(TString line,
                            const TVector<TString>& columns)
{
    for (size_t i = 0; i < columns.size(); ++i) {
        auto& column = columns[i];

        UNIT_ASSERT_C(line.StartsWith(column),
                      Sprintf("In column %" PRISZT ", '%s' was expected, but '%s' was received",
                              i, column.data(), line.data()));

        line = line.substr(column.length());

        size_t pos = line.find_first_not_of(" \t");
        if (pos != TString::npos) {
            line = line.substr(pos);
        } else {
            line = "";
        }
    }

    UNIT_ASSERT_C(line.empty(),
                  Sprintf("Unexpected columns '%s'", line.data()));
}
