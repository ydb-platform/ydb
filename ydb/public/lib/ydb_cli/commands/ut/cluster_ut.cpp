#include <ydb/public/lib/ydb_cli/commands/ydb_cluster.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_root_common.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/join.h>
#include <util/system/tempfile.h>

namespace NYdb::NConsoleClient {
namespace {

void ValidateCommand(TVector<TString> args, TStringBuf profile = "{}", bool validateAndRun = false) {
    TTempFileHandle profileFile;
    profileFile.Write(profile.data(), profile.size());
    TVector<TString> fullArgs = {"ydb", "-e", "grpc://127.0.0.1:0", "--profile-file", profileFile.Name()};
    fullArgs.insert(fullArgs.end(), args.begin(), args.end());
    TVector<char*> argv;
    for (auto& arg : fullArgs) {
        argv.push_back(arg.Detach());
    }

    TClientSettings settings;
    settings.EnableSsl = false;
    settings.UseAccessToken = false;
    settings.UseDefaultTokenFile = false;
    settings.UseIamAuth = false;
    settings.UseExportToYt = false;
    settings.UseStaticCredentials = false;
    settings.MentionUserAccount = false;
    settings.UseOauth2TokenExchange = false;
    settings.EnableAiInteractive = false;
    settings.YdbDir = "ydb";

    TClientCommandRootCommon root("ydb", settings);
    TClientCommand::TConfig config(argv.size(), argv.data());
    root.Prepare(config);
    if (validateAndRun) {
        // Only for invalid inputs that must fail in leaf validation before any RPC.
        root.ValidateAndRun(config);
        return;
    }
    root.ExtractParams(config);
    root.Validate(config);

    // Validate the selected cluster command without running any requests.
    TClientCommand* command = &root;
    for (const auto& token : config.Tokens) {
        command = command->FindNextCommand(token);
        if (auto* cluster = dynamic_cast<NCluster::TCommandCluster*>(command)) {
            cluster->Validate(config);
        }
    }
}

const TVector<TVector<TString>> ClusterCommands = {
    {"bridge", "switchover", "--new-primary", "r1"},
    {"bridge", "list"},
    {"bridge", "set-database-mode", "ordinary", "--database-path", "/Root/db"},
    {"bootstrap", "--uuid", "test-cluster"},
    {"config", "fetch"},
    {"dump"},
    {"restore", "--input", "unused-directory"},
    {"diagnostics", "collect"},
    {"maintenance", "drop", "--", "-team"},
};

constexpr TStringBuf TenantProfile = R"(
profiles:
  tenant:
    database: /Root/db
)";

} // namespace

Y_UNIT_TEST_SUITE(ClusterDatabaseValidation) {
    Y_UNIT_TEST(AcceptsOmittedDatabase) {
        for (const auto& command : ClusterCommands) {
            TVector<TString> args = {"admin", "cluster"};
            args.insert(args.end(), command.begin(), command.end());
            UNIT_ASSERT_NO_EXCEPTION_C(ValidateCommand(std::move(args)), JoinSeq(" ", command));
        }
    }

    Y_UNIT_TEST(AcceptsRootDomain) {
        for (const TString& database : {"/Root", "/CustomDomain", "/Root/", "//Root///"}) {
            for (const auto& command : ClusterCommands) {
                TVector<TString> args = {"-d", database, "admin", "cluster"};
                args.insert(args.end(), command.begin(), command.end());
                UNIT_ASSERT_NO_EXCEPTION_C(ValidateCommand(std::move(args)),
                    "Command: " << JoinSeq(" ", command) << ", database: " << database);
            }
        }
    }

    Y_UNIT_TEST(RejectsTenantDatabase) {
        for (const auto* option : {"-d/Root/db", "-d=/Root/db"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                ValidateCommand({option, "admin", "cluster", "maintenance", "get", "task"}), TMisuseException, "requires a root domain");
        }
        for (const TString& database : {"/Root/db", "/Root/db/nested", "//Root//db//"}) {
            for (const auto& command : ClusterCommands) {
                TVector<TString> args = {"-d", database, "admin", "cluster"};
                args.insert(args.end(), command.begin(), command.end());
                UNIT_ASSERT_EXCEPTION_CONTAINS_C(ValidateCommand(std::move(args)), TMisuseException, "requires a root domain",
                    "Command: " << JoinSeq(" ", command) << ", database: " << database);
            }
        }
    }

    Y_UNIT_TEST(RejectsPathWithoutDomain) {
        for (const TString& database : {"/", "///"}) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                ValidateCommand({"-d", database, "admin", "cluster", "bridge", "list"}),
                TMisuseException, "requires a root domain");
        }
    }

    Y_UNIT_TEST(RejectsTenantDatabaseFromProfile) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ValidateCommand({"--profile", "tenant", "admin", "cluster", "bridge", "list"}, TenantProfile),
            TMisuseException, "Database '/Root/db' is not a root domain");
    }

    Y_UNIT_TEST(ExplicitDatabaseOverridesTenantProfile) {
        for (const TString& database : {"/Root", ""}) {
            ValidateCommand({"--profile", "tenant", "-d", database, "admin", "cluster", "bridge", "list"}, TenantProfile);
        }
    }

    Y_UNIT_TEST(OtherCommandsAcceptTenantDatabase) {
        ValidateCommand({"-d", "/Root/db", "monitoring", "healthcheck"});
        ValidateCommand({"-d", "/Root/db", "scheme", "ls"});
        ValidateCommand({"-d", "/Root/db", "admin", "database", "dump"});
        ValidateCommand({"-d", "/Root/db", "admin", "cluster", "config", "resolve", "--from-cluster"});
    }

    Y_UNIT_TEST(NodeMaintenanceRejectsTenantBeforeSendingRequests) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ValidateCommand({"-y", "-d", "/Root/db", "admin", "node", "drain", "42"}, "{}", true),
            TMisuseException, "requires a root domain");
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ValidateCommand({"-y", "--profile", "tenant", "admin", "node", "cordon", "42"}, TenantProfile, true),
            TMisuseException, "Database '/Root/db' is not a root domain");
    }

    Y_UNIT_TEST(MaintenanceTaskIdsAfterOptionTerminator) {
        ValidateCommand({"admin", "cluster", "maintenance", "get", "--", "-team=test"});
        ValidateCommand({"admin", "cluster", "maintenance", "drop", "--", "-"});
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            ValidateCommand({"admin", "cluster", "maintenance", "drop", "--", "-team", "-extra"}),
            TMisuseException, "requires exactly 1 free arg");
    }

    Y_UNIT_TEST(OfflineCommandsIgnoreDatabase) {
        ValidateCommand({"-d", "/Root/db", "admin", "cluster", "config", "migration", "cleanup-v2", "-f", "unused.yaml"});
    }
}

} // namespace NYdb::NConsoleClient
