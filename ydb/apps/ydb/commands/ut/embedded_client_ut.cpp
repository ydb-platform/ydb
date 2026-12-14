#include <ydb/apps/ydb/commands/ydb_root.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/stream/file.h>
#include <util/system/tempfile.h>

#include <atomic>

namespace NYdb::NConsoleClient {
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
    root.AddCommand(CreateEmbeddedYdbClientCommand());
    TClientCommand::TConfig config(args.size(), argv.data());
    return root.Process(config);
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
    Y_UNIT_TEST(OnlyDetailedHelpExpandsClient) {
        auto client = CreateEmbeddedYdbClientCommand();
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
            UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"custom-server", "client", name, "--help"}), yexception, "Invalid command");
            UNIT_ASSERT_VALUES_EQUAL(RunCommand({"ydb", name, "--help"}), EXIT_SUCCESS);
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(RunCommand({"custom-server", "client", "config", "completion", "--help"}), yexception, "Invalid command");
        UNIT_ASSERT_VALUES_EQUAL(RunCommand({"ydb", "config", "completion", "--help"}), EXIT_SUCCESS);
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
