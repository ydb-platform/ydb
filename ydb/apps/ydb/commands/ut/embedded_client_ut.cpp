#include <ydb/apps/ydb/commands/ydb_root.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_embedded.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_service_topic.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/system/tempfile.h>

#include <atomic>

namespace NYdb::NConsoleClient {

// A distribution can provide its own codecs while linking both client roots.
TVector<NTopic::ECodec> InitAllowedCodecs() {
    return {NTopic::ECodec::RAW, NTopic::ECodec::ZSTD, NTopic::ECodec::GZIP, NTopic::ECodec::LZOP};
}

namespace {

int RunCommand(TVector<TString> args) {
    TVector<char*> argv;
    for (auto& arg : args) {
        argv.push_back(arg.Detach());
    }
    argv.push_back(nullptr);
    if (args.front() == "ydb") {
        return NewYdbClient(args.size(), argv.data());
    }
    TClientCommandTree root("custom-server");
    root.AddCommand(std::make_unique<TEmbeddedYdbClientCommand>());
    TClientCommand::TConfig config(args.size(), argv.data());
    return root.Process(config);
}

void RedirectStderr(const TFile& file) {
    TFileHandle handle(file.GetHandle());
    Y_DEFER { handle.Release(); };
    UNIT_ASSERT(handle.Duplicate2Posix(2) != -1);
}

TString RunExpectingError(TVector<TString> args) {
    Cerr.Flush();
    TFile saved = Duplicate(stderr);
    TTempFileHandle captured;
    Y_DEFER { RedirectStderr(saved); };
    RedirectStderr(captured);
    UNIT_ASSERT_VALUES_EQUAL(RunCommand(std::move(args)), EXIT_FAILURE);
    Cerr.Flush();
    return TFileInput(captured.Name()).ReadAll();
}

class TDiscovery final : public Ydb::Discovery::V1::DiscoveryService::Service {
public:
    grpc::Status ListEndpoints(grpc::ServerContext*, const Ydb::Discovery::ListEndpointsRequest* request,
        Ydb::Discovery::ListEndpointsResponse* response) override
    {
        ++Calls;
        auto& operation = *response->mutable_operation();
        operation.set_ready(true);
        if (request->database() == "/Root/orders") {
            operation.set_status(Ydb::StatusIds::SUCCESS);
            operation.mutable_result()->PackFrom(Ydb::Discovery::ListEndpointsResult{});
        } else {
            operation.set_status(Ydb::StatusIds::UNAUTHORIZED);
        }
        return grpc::Status::OK;
    }

    std::atomic<size_t> Calls = 0;
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(EmbeddedYdbClient) {
    Y_UNIT_TEST(UsesDistributionCodecs) {
        char name[] = "write";
        char* argv[] = {name, nullptr};
        TClientCommand::TConfig config(1, argv);
        TCommandTopicWrite write;
        config.Opts = &write.Opts;
        write.Config(config);
        const auto* codec = write.Opts.GetOpts().FindLongOption("codec");
        UNIT_ASSERT(codec);
        UNIT_ASSERT_STRING_CONTAINS(codec->GetHelp(), "LZOP");
    }

    Y_UNIT_TEST(OnlyDetailedHelpExpandsClient) {
        std::unique_ptr<TClientCommand> client = std::make_unique<TEmbeddedYdbClientCommand>();
        TStringStream brief;
        client->RenderCommandDescription(brief, false);
        UNIT_ASSERT_STRING_CONTAINS(brief.Str(), "client");
        UNIT_ASSERT(!brief.Str().Contains("scheme"));

        TStringStream full;
        client->RenderCommandDescription(full, true);
        UNIT_ASSERT_STRING_CONTAINS(full.Str(), "─ scheme ");
        UNIT_ASSERT_STRING_CONTAINS(full.Str(), "─ profile ");
        UNIT_ASSERT(!full.Str().Contains("─ completion "));
        // Nested commands such as "config profile update" are still available.
        for (const TString& prefix : {TString("\n├─ "), TString("\n└─ ")}) {
            UNIT_ASSERT(!full.Str().Contains(prefix + "update "));
            UNIT_ASSERT(!full.Str().Contains(prefix + "version "));
        }
    }

    Y_UNIT_TEST(RejectsStandaloneOnlyCommands) {
        for (const char* name : {"update", "version"}) {
            UNIT_ASSERT_STRING_CONTAINS(RunExpectingError({"custom-server", "client", name, "--help"}), "Invalid command");
            UNIT_ASSERT_VALUES_EQUAL(RunCommand({"ydb", name, "--help"}), EXIT_SUCCESS);
        }
        UNIT_ASSERT_STRING_CONTAINS(RunExpectingError({"custom-server", "client", "config", "completion", "--help"}), "Invalid command");
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"ydb", "config", "completion", "--help"}), EXIT_SUCCESS);
    }

    Y_UNIT_TEST(InteractiveReplayKeepsTheExecutableAndClientSeparate) {
        char path[] = "/opt/my build/ydbd";
        char client[] = "client";
        char profile[] = "-p";
        char name[] = "orders";
        char* original[] = {path, client, profile, name, nullptr};
        TClientCommand::TConfig parent(4, original);
        // The server parser has consumed argv[0] and selected the client command.
        ++parent.ArgV;
        --parent.ArgC;

        char invocation[] = "/opt/my build/ydbd client";
        char* parsed[] = {invocation, profile, name, nullptr};
        const auto config = TEmbeddedYdbClientCommand::MakeConfig(parent, parsed);
        UNIT_ASSERT_VALUES_EQUAL(config.ArgC, 3);
        UNIT_ASSERT_STRINGS_EQUAL(config.ArgV[0], invocation);
        UNIT_ASSERT_VALUES_EQUAL(config.InitialArgC, 4);
        for (int i = 0; i < config.InitialArgC; ++i) {
            UNIT_ASSERT_STRINGS_EQUAL(config.InitialArgV[i], original[i]);
        }
    }

    Y_UNIT_TEST(EmbeddedConfigRecognizesHelpFlags) {
        char invocation[] = "custom-server client";
        char scheme[] = "scheme";
        for (TString arg : {"--help", "-h", "-hh", "-?", "--help-ex", "ls"}) {
            char* argv[] = {invocation, scheme, arg.Detach(), nullptr};
            const TClientCommand::TConfig config(3, argv);
            UNIT_ASSERT_VALUES_EQUAL_C(config.HasHelpCommand(), arg != "ls", arg);
        }
    }

    Y_UNIT_TEST(NestedDetailedHelpNeedsNoPositionalArguments) {
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"custom-server", "client", "scheme", "-hh"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"ydb", "scheme", "-hh"}), EXIT_SUCCESS);
    }

    Y_UNIT_TEST(OverflowIsAClientError) {
        const auto error = RunExpectingError({"custom-server", "client", "workload", "topic", "run", "write",
            "--message-size", "18446744073709551616"});
        UNIT_ASSERT(!error.empty());
    }

    Y_UNIT_TEST(ProfileHintsUseTheInvokedCommand) {
        TTempFileHandle profile;
        profile.Write("{}", 2);
        const auto hint = RunExpectingError({"./custom-server", "client", "--profile-file", profile.Name(),
            "-p", "missing", "scheme", "ls"});
        UNIT_ASSERT_STRING_CONTAINS(hint, "Run \"./custom-server client config profile list\"");
        for (const char* command : {"get", "activate", "delete", "update"}) {
            const auto error = RunExpectingError({"./custom-server", "client", "--profile-file", profile.Name(),
                "config", "profile", command, "missing"});
            UNIT_ASSERT_STRING_CONTAINS(error, "Run \"./custom-server client config profile list\"");
        }
        for (const char* command : {"get", "activate"}) {
            const auto error = RunExpectingError({"./custom-server", "client", "--profile-file", profile.Name(),
                "config", "profile", command});
            UNIT_ASSERT_STRING_CONTAINS(error, "Run \"./custom-server client init\"");
        }

        const auto standalone = RunExpectingError({"ydb", "--profile-file", profile.Name(), "-p", "missing", "scheme", "ls"});
        UNIT_ASSERT_STRING_CONTAINS(standalone, "Run \"ydb config profile list\"");
    }

    Y_UNIT_TEST(UsesClientProfileAndPropagatesQueryStatus) {
        TDiscovery discovery;
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(&discovery);
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);

        TTempFileHandle profile;
        {
            TFileOutput out(profile.Name());
            out << "profiles:\n  orders:\n    endpoint: grpc://127.0.0.1:" << port
                << "\n    database: /Root/orders\n    authentication:\n      method: anonymous-auth\n";
        }
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"custom-server", "client", "--profile-file", profile.Name(), "-p", "orders",
            "--no-discovery", "discovery", "list"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"custom-server", "client", "--profile-file", profile.Name(), "-p", "orders",
            "--no-discovery", "-d", "/Root/other", "discovery", "list"}), EXIT_FAILURE);
        UNIT_ASSERT_VALUES_EQUAL(discovery.Calls.load(), 2);
    }
}

} // namespace NYdb::NConsoleClient
