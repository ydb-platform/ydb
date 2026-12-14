#include <ydb/public/lib/ydb_cli/commands/ydb_service_scheme.h>
#include <ydb/public/api/grpc/ydb_scheme_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/generic/scope.h>
#include <util/string/builder.h>

#include <atomic>

namespace NYdb::NConsoleClient {
namespace {

using Ydb::Scheme::Entry;
using TSchemeService = Ydb::Scheme::V1::SchemeService::Service;
using TTableService = Ydb::Table::V1::TableService::Service;

// Simulate schema changes between requests and failures that cannot be
// reproduced deterministically against a running cluster.
class TServer : public TSchemeService, public TTableService {
public:
    Entry::Type SourceType = Entry::DIRECTORY;
    Entry::Type ParentType = Entry::DATABASE;
    Entry::Type ListedSourceType = Entry::DIRECTORY;
    Entry::Type ChildType = Entry::TABLE;
    bool DestinationPopulated = false;
    std::atomic_uint SessionAttempts = 0;
    std::atomic_uint OwnerChanges = 0;
    std::atomic_uint SubdomainReads = 0;
    std::atomic_uint UnexpectedRequests = 0;

    int Run(TVector<TString> args, const TString& database = "/Root") {
        int port = 0;
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(static_cast<TSchemeService*>(this));
        builder.RegisterService(static_cast<TTableService*>(this));
        auto server = builder.BuildAndStart();
        UNIT_ASSERT(server);
        Y_DEFER {
            server->Shutdown();
        };

        args.insert(args.begin(), "scheme");
        TVector<char*> argv;
        for (auto& arg : args) {
            argv.push_back(arg.Detach());
        }
        TClientCommand::TConfig config(argv.size(), argv.data());
        config.Address = TStringBuilder() << "127.0.0.1:" << port;
        config.Database = database;
        config.SkipDiscovery = true;
        TCommandScheme scheme;
        scheme.Prepare(config);
        return scheme.ValidateAndRun(config);
    }

private:
    template <class TReply>
    static grpc::Status Reply(TReply* response, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS) {
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(status);
        return grpc::Status::OK;
    }

    grpc::Status DescribePath(grpc::ServerContext*, const Ydb::Scheme::DescribePathRequest* request,
        Ydb::Scheme::DescribePathResponse* response) override
    {
        if (request->path() == "/Root/dst") {
            return Reply(response, Ydb::StatusIds::SCHEME_ERROR);
        }
        Ydb::Scheme::DescribePathResult result;
        result.mutable_self()->set_type(request->path() == "/Root/nested" || request->path() == "/Root"
            ? Entry::DATABASE : SourceType);
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Reply(response);
    }

    grpc::Status ListDirectory(grpc::ServerContext*, const Ydb::Scheme::ListDirectoryRequest* request,
        Ydb::Scheme::ListDirectoryResponse* response) override
    {
        Ydb::Scheme::ListDirectoryResult result;
        if (request->path() == "/Root") {
            result.mutable_self()->set_type(ParentType);
        } else if (request->path() == "/Root/src") {
            result.mutable_self()->set_type(ListedSourceType);
            for (const auto* name : {"a", "b"}) {
                auto* child = result.add_children();
                child->set_name(name);
                child->set_type(ChildType);
            }
        } else if (ChildType == Entry::DATABASE && (request->path() == "/Root/src/a" || request->path() == "/Root/src/b")) {
            ++SubdomainReads;
            result.mutable_self()->set_type(Entry::DATABASE);
        } else if (request->path() == "/Root/dst") {
            result.mutable_self()->set_type(Entry::DIRECTORY);
            if (DestinationPopulated) {
                result.add_children()->set_name("concurrent");
            }
        } else {
            ++UnexpectedRequests;
            return Reply(response, Ydb::StatusIds::BAD_REQUEST);
        }
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Reply(response);
    }

    grpc::Status MakeDirectory(grpc::ServerContext*, const Ydb::Scheme::MakeDirectoryRequest*,
        Ydb::Scheme::MakeDirectoryResponse* response) override
    {
        return Reply(response);
    }

    grpc::Status CreateSession(grpc::ServerContext*, const Ydb::Table::CreateSessionRequest*,
        Ydb::Table::CreateSessionResponse* response) override
    {
        ++SessionAttempts;
        return Reply(response, Ydb::StatusIds::BAD_REQUEST);
    }

    grpc::Status ModifyPermissions(grpc::ServerContext*, const Ydb::Scheme::ModifyPermissionsRequest* request,
        Ydb::Scheme::ModifyPermissionsResponse* response) override
    {
        ++OwnerChanges;
        return Reply(response, request->path() == "/Root/src/a" ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::SUCCESS);
    }
};

} // anonymous namespace

Y_UNIT_TEST_SUITE(SchemeOperations) {
    Y_UNIT_TEST(RejectUnsafePaths) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "", "dst"}), yexception, "must not be empty");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "src", "../dst"}), yexception, "Parent navigation");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/", "dst"}, "/"), yexception, "cluster root");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/Root2/src", "dst"}), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "-r", "/Root", "dst"}), yexception, "unsupported entry type");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "../dir"}), yexception, "Parent navigation");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "nested/t"}), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "/"}, "/"), yexception, "cluster root");
    }

    Y_UNIT_TEST(NonPathDatabaseName) {
        // An alias does not identify a path prefix. In particular, "src" has no slash.
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "."}, "alias"), yexception, "Cannot remove a database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "src", "dst"}, "alias"), yexception, "Use --recursive");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/Root/src", "dst"}, "alias"), yexception, "Use --recursive");
    }

    Y_UNIT_TEST(RejectNestedDatabases) {
        TServer source;
        source.SourceType = Entry::TABLE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(source.Run({"cp", "nested/t", "dst"}), yexception, "connected database");
        UNIT_ASSERT_VALUES_EQUAL(source.SessionAttempts.load(), 0);

        TServer directory;
        directory.ChildType = Entry::DATABASE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(directory.Run({"rm", "-rf", "src"}), yexception, "/Root/src/a");
        UNIT_ASSERT_VALUES_EQUAL(directory.SubdomainReads.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(directory.UnexpectedRequests.load(), 0);
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-f", "nested"}), yexception, "cannot be removed");
    }

    Y_UNIT_TEST(RejectUnsupportedTypes) {
        TServer topic;
        topic.SourceType = Entry::TOPIC;
        UNIT_ASSERT_EXCEPTION_CONTAINS(topic.Run({"cp", "src", "dst"}), yexception, "unsupported entry type");

        TServer volume;
        volume.SourceType = Entry::BLOCK_STORE_VOLUME;
        UNIT_ASSERT_EXCEPTION_CONTAINS(volume.Run({"rm", "-f", "src"}), yexception, "Unsupported entry type for '/Root/src'");
    }

    Y_UNIT_TEST(RejectConcurrentSchemaChanges) {
        TServer parent;
        parent.ParentType = Entry::TABLE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(parent.Run({"cp", "-r", "src", "dst"}), yexception, "not a directory");
        TServer source;
        source.ListedSourceType = Entry::TABLE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(source.Run({"cp", "-r", "src", "dst"}), yexception, "no longer a directory");
        TServer destination;
        destination.DestinationPopulated = true;
        UNIT_ASSERT_EXCEPTION_CONTAINS(destination.Run({"cp", "-r", "src", "dst"}), yexception, "no longer an empty directory");
        UNIT_ASSERT_VALUES_EQUAL(destination.SessionAttempts.load(), 0);
    }

    Y_UNIT_TEST(BestEffortKeepsGoingAfterTableFailure) {
        TServer stop;
        UNIT_ASSERT_VALUES_EQUAL(stop.Run({"cp", "-r", "src", "dst"}), EXIT_FAILURE);
        UNIT_ASSERT_VALUES_EQUAL(stop.SessionAttempts.load(), 1);
        TServer keepGoing;
        UNIT_ASSERT_VALUES_EQUAL(keepGoing.Run({"cp", "-r", "--best-effort", "src", "dst"}), EXIT_FAILURE);
        UNIT_ASSERT_VALUES_EQUAL(keepGoing.SessionAttempts.load(), 2);
    }

    Y_UNIT_TEST(StopAtFirstChangeOwnerError) {
        TServer server;
        server.ChildType = Entry::DATABASE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run({"permissions", "chown", "-R", "src", "user"}), yexception, "UNAUTHORIZED");
        UNIT_ASSERT_VALUES_EQUAL(server.SubdomainReads.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(server.OwnerChanges.load(), 2);
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run({"permissions", "chown", "src/a", "user"}), yexception, "UNAUTHORIZED");
        UNIT_ASSERT_VALUES_EQUAL(server.OwnerChanges.load(), 3);
    }
}

} // namespace NYdb::NConsoleClient
