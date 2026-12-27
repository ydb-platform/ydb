#include <ydb/public/lib/ydb_cli/commands/ydb_service_scheme.h>
#include <ydb/public/api/grpc/ydb_scheme_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/generic/scope.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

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
    TString ConcurrentDirectory;
    bool WarnOnMkdir = false;
    Ydb::StatusIds::StatusCode SessionStatus = Ydb::StatusIds::SUCCESS;
    Ydb::StatusIds::StatusCode CopyStatus = Ydb::StatusIds::SCHEME_ERROR;
    Ydb::StatusIds::StatusCode LeafListStatus = Ydb::StatusIds::SUCCESS;
    Entry::Type ListedLeafType = Entry::DIRECTORY;
    Entry::Type DestinationLeafType = Entry::DIRECTORY;
    std::atomic_uint TreeReads = 0;
    std::atomic_uint BranchReads = 0;
    std::atomic_uint LeafReads = 0;
    std::atomic_uint DirectoryCreations = 0;
    std::atomic_uint SessionAttempts = 0;
    std::atomic_uint CopyAttempts = 0;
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
        result.mutable_self()->set_type(
            request->path() == "/Root/nested" || request->path() == "/Root"
            || request->path() == "/Root/mydb" || request->path() == "mydb" || request->path() == "/Root/mydb/nested"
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
        } else if (request->path() == "/Root/replaced") {
            result.mutable_self()->set_type(Entry::DIRECTORY);
            auto* child = result.add_children();
            child->set_name("nested");
            child->set_type(Entry::DIRECTORY);
        } else if (request->path() == "/Root/replaced/nested") {
            ++SubdomainReads;
            result.mutable_self()->set_type(Entry::DATABASE);
            auto* table = result.add_children();
            table->set_name("orders");
            table->set_type(Entry::TABLE);
        } else if (request->path() == "/Root/.metadata") {
            result.mutable_self()->set_type(Entry::DIRECTORY);
            for (const auto* name : {"secrets", "ordinary"}) {
                auto* child = result.add_children();
                child->set_name(name);
                child->set_type(Entry::DIRECTORY);
            }
        } else if (request->path() == "/Root/.metadata/ordinary") {
            return Reply(response, Ydb::StatusIds::UNAUTHORIZED);
        } else if (request->path() == "/Root/store") {
            result.mutable_self()->set_type(Entry::COLUMN_STORE);
            for (const auto* name : {".sys", ".sys_health", ".metadata_user", ".tmp_user", ".backups_user"}) {
                auto* child = result.add_children();
                child->set_name(name);
                child->set_type(Entry::DIRECTORY);
            }
            result.add_children()->set_type(Entry::SYS_VIEW);
        } else if (TStringBuf(request->path()).StartsWith("/Root/store/") && request->path() != "/Root/store/.sys") {
            result.mutable_self()->set_type(Entry::DIRECTORY);
        } else if (request->path() == "/Root/tree") {
            ++TreeReads;
            result.mutable_self()->set_type(Entry::DIRECTORY);
            // Put a copyable table before the branch that can fail preflight.
            auto* table = result.add_children();
            table->set_name("a");
            table->set_type(Entry::TABLE);
            auto* branch = result.add_children();
            branch->set_name("branch");
            branch->set_type(Entry::DIRECTORY);
        } else if (request->path() == "/Root/tree/branch") {
            ++BranchReads;
            result.mutable_self()->set_type(Entry::DIRECTORY);
            auto* leaf = result.add_children();
            leaf->set_name("leaf");
            leaf->set_type(Entry::DIRECTORY);
        } else if (request->path() == "/Root/tree/branch/leaf") {
            ++LeafReads;
            if (LeafListStatus != Ydb::StatusIds::SUCCESS) {
                return Reply(response, LeafListStatus);
            }
            result.mutable_self()->set_type(ListedLeafType);
            auto* entry = result.add_children();
            entry->set_name("item");
            entry->set_type(ChildType);
        } else if (request->path() == "/Root/src") {
            result.mutable_self()->set_type(ListedSourceType);
            for (const auto* name : {"a", "b"}) {
                auto* child = result.add_children();
                child->set_name(name);
                child->set_type(ChildType);
            }
        } else if (ChildType == Entry::DIRECTORY && request->path() == "/Root/src/a") {
            return Reply(response, Ydb::StatusIds::UNAUTHORIZED);
        } else if (ChildType == Entry::DATABASE && (request->path() == "/Root/src/a" || request->path() == "/Root/src/b")) {
            ++SubdomainReads;
            result.mutable_self()->set_type(Entry::DATABASE);
        } else if (request->path() == "/Root/dst" || request->path() == "/Root/dst/branch"
            || request->path() == "/Root/dst/branch/leaf")
        {
            result.mutable_self()->set_type(request->path() == "/Root/dst/branch/leaf" ? DestinationLeafType : Entry::DIRECTORY);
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

    grpc::Status MakeDirectory(grpc::ServerContext*, const Ydb::Scheme::MakeDirectoryRequest* request,
        Ydb::Scheme::MakeDirectoryResponse* response) override
    {
        if (request->path() == ConcurrentDirectory) {
            // Another client created the directory after preflight. It is still empty.
            auto* issue = response->mutable_operation()->add_issues();
            issue->set_severity(static_cast<ui32>(NIssue::ESeverity::Error));
            issue->set_message("Directory already exists");
            return Reply(response);
        }
        if (WarnOnMkdir) {
            auto* issue = response->mutable_operation()->add_issues();
            issue->set_severity(static_cast<ui32>(NIssue::ESeverity::Warning));
            issue->set_message("Unrelated warning");
        }
        ++DirectoryCreations;
        return Reply(response);
    }

    grpc::Status CreateSession(grpc::ServerContext*, const Ydb::Table::CreateSessionRequest*,
        Ydb::Table::CreateSessionResponse* response) override
    {
        ++SessionAttempts;
        Ydb::Table::CreateSessionResult result;
        result.set_session_id("scheme-test-session");
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Reply(response, SessionStatus);
    }

    grpc::Status CopyTables(grpc::ServerContext*, const Ydb::Table::CopyTablesRequest* request,
        Ydb::Table::CopyTablesResponse* response) override
    {
        ++CopyAttempts;
        if (request->tables_size() != 1
            || (request->tables(0).source_path() != "/Root/src" && request->tables(0).source_path() != "/Root/src/a"
                && request->tables(0).source_path() != "/Root/src/b" && request->tables(0).source_path() != "/Root/tree/a")
            || (request->tables(0).destination_path() != "/Root/dst" && request->tables(0).destination_path() != "/Root/dst/a"
                && request->tables(0).destination_path() != "/Root/dst/b"))
        {
            ++UnexpectedRequests;
        }
        return Reply(response, CopyStatus);
    }

    grpc::Status ModifyPermissions(grpc::ServerContext*, const Ydb::Scheme::ModifyPermissionsRequest* request,
        Ydb::Scheme::ModifyPermissionsResponse* response) override
    {
        ++OwnerChanges;
        return Reply(response, request->path() == "/Root/src/a" ? Ydb::StatusIds::UNAUTHORIZED : Ydb::StatusIds::SUCCESS);
    }
};

void CheckUnsupportedCopy(TServer& server, TVector<TString> args, TStringBuf path, NScheme::ESchemeEntryType type,
                          bool recursive = false) {
    UNIT_ASSERT_EXCEPTION_SATISFIES(server.Run(std::move(args)), yexception, [&](const yexception& ex) {
        UNIT_ASSERT_STRING_CONTAINS(ex.what(), path);
        UNIT_ASSERT_STRING_CONTAINS(ex.what(), ToString(type));
        if (recursive) {
            UNIT_ASSERT_STRING_CONTAINS(ex.what(), "--best-effort");
        }
        return true;
    });
    UNIT_ASSERT_VALUES_EQUAL(server.DirectoryCreations.load(), 0);
    UNIT_ASSERT_VALUES_EQUAL(server.CopyAttempts.load(), 0);
    UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(SchemeOperations) {
    Y_UNIT_TEST(RejectUnsafePaths) {
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "", "dst"}), yexception, "must not be empty");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "src", "../dst"}), yexception, "Parent navigation");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/", "dst"}, "/"), yexception, "cluster root");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/src", "dst"}, "/"), yexception, "Use --recursive");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/Root2/src", "dst"}), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "../dir"}), yexception, "Parent navigation");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "nested/t"}), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "/"}, "/"), yexception, "cluster root");
    }

    Y_UNIT_TEST(NonPathDatabaseName) {
        // A relative database name is interpreted under the cluster's domain.
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "."}, "alias"), yexception, "Cannot remove a database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "src", "dst"}, "alias"), yexception, "Use --recursive");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/Root/mydb/src", "dst"}, "mydb"), yexception, "Use --recursive");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"cp", "/Root/mydb2/src", "dst"}, "mydb"), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "/Root/mydb/nested/t"}, "mydb"), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "mydb/t"}, "mydb"), yexception, "connected database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "././"}, "mydb"), yexception, "Cannot remove a database");
        UNIT_ASSERT_EXCEPTION_CONTAINS(TServer().Run({"rm", "-rf", "/Root/mydb"}, "mydb"), yexception, "Cannot remove a database");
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
        TServer database;
        CheckUnsupportedCopy(database, {"cp", "-r", "/Root", "dst"}, "/Root", NScheme::ESchemeEntryType::SubDomain);

        TServer topic;
        topic.SourceType = Entry::TOPIC;
        CheckUnsupportedCopy(topic, {"cp", "src", "dst"}, "/Root/src", NScheme::ESchemeEntryType::Topic);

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

        TServer replaced;
        replaced.DestinationLeafType = Entry::TABLE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(replaced.Run({"cp", "-r", "--best-effort", "tree", "dst"}), yexception,
            "Destination is no longer an empty directory: /Root/dst/branch/leaf");
        UNIT_ASSERT_VALUES_EQUAL(replaced.CopyAttempts.load(), 0);
    }

    Y_UNIT_TEST(RecursiveCopyRejectsConcurrentEmptyDirectory) {
        const auto checkConflict = [](const TString& path, TVector<TString> args) {
            TServer server;
            server.ConcurrentDirectory = path;
            server.CopyStatus = Ydb::StatusIds::SUCCESS;
            UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run(std::move(args)), yexception,
                TString("Cannot confirm creation of a new directory: ") + path);
            UNIT_ASSERT_VALUES_EQUAL(server.SessionAttempts.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(server.CopyAttempts.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
        };
        for (const auto* path : {"/Root/dst", "/Root/dst/branch", "/Root/dst/branch/leaf"}) {
            checkConflict(path, {"cp", "-r", "tree", "dst"});
            checkConflict(path, {"cp", "-r", "--best-effort", "tree", "dst"});
        }
    }

    Y_UNIT_TEST(RecursiveCopyAllowsMkdirWarnings) {
        TServer server;
        server.WarnOnMkdir = true;
        server.CopyStatus = Ydb::StatusIds::SUCCESS;
        UNIT_ASSERT_VALUES_EQUAL(server.Run({"cp", "-r", "src", "dst"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(server.CopyAttempts.load(), 2);
        UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
    }

    Y_UNIT_TEST(RecursiveCopyPreflightsTheWholeTreeBeforeWriting) {
        TServer denied;
        denied.LeafListStatus = Ydb::StatusIds::UNAUTHORIZED;
        UNIT_ASSERT_EXCEPTION_CONTAINS(denied.Run({"cp", "-r", "--best-effort", "tree", "dst"}), yexception, "UNAUTHORIZED");
        UNIT_ASSERT_VALUES_EQUAL(denied.LeafReads.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(denied.DirectoryCreations.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(denied.CopyAttempts.load(), 0);

        TServer changed;
        changed.ListedLeafType = Entry::TABLE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(changed.Run({"cp", "-r", "--best-effort", "tree", "dst"}), yexception, "/Root/tree/branch/leaf");
        UNIT_ASSERT_VALUES_EQUAL(changed.DirectoryCreations.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(changed.CopyAttempts.load(), 0);
    }

    Y_UNIT_TEST(RecursiveCopyNeverListsUnsupportedObjects) {
        for (auto type : {Entry::DATABASE, Entry::COLUMN_STORE, Entry::BACKUP_COLLECTION, Entry::COLUMN_TABLE, Entry::VIEW}) {
            TServer strict;
            strict.ChildType = type;
            Entry entry;
            entry.set_type(type);
            CheckUnsupportedCopy(strict, {"cp", "-r", "tree", "dst"}, "/Root/tree/branch/leaf/item",
                NScheme::TSchemeEntry(entry).Type, /* recursive */ true);

            TServer skip;
            skip.ChildType = type;
            skip.CopyStatus = Ydb::StatusIds::SUCCESS;
            UNIT_ASSERT_VALUES_EQUAL(skip.Run({"cp", "-r", "--best-effort", "tree", "dst"}), EXIT_FAILURE);
            UNIT_ASSERT_VALUES_EQUAL(skip.UnexpectedRequests.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(skip.TreeReads.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(skip.BranchReads.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(skip.LeafReads.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(skip.CopyAttempts.load(), 1);
        }
    }

    Y_UNIT_TEST(CopyRejectsConcurrentDestination) {
        TServer server;
        server.SourceType = Entry::TABLE;
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run({"cp", "src", "dst"}), yexception, "SCHEME_ERROR");
        UNIT_ASSERT_VALUES_EQUAL(server.CopyAttempts.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
    }

    Y_UNIT_TEST(BestEffortStopsAtFirstRpcFailure) {
        TServer session;
        session.SessionStatus = Ydb::StatusIds::BAD_REQUEST;
        UNIT_ASSERT_VALUES_EQUAL(session.Run({"cp", "-r", "--best-effort", "src", "dst"}), EXIT_FAILURE);
        UNIT_ASSERT_VALUES_EQUAL(session.SessionAttempts.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(session.CopyAttempts.load(), 0);

        for (auto status : {Ydb::StatusIds::SCHEME_ERROR, Ydb::StatusIds::PRECONDITION_FAILED,
                            Ydb::StatusIds::OVERLOADED, Ydb::StatusIds::UNAVAILABLE, Ydb::StatusIds::UNDETERMINED}) {
            TServer server;
            server.CopyStatus = status;
            UNIT_ASSERT_VALUES_EQUAL(server.Run({"cp", "-r", "--best-effort", "src", "dst"}), EXIT_FAILURE);
            UNIT_ASSERT_VALUES_EQUAL(server.CopyAttempts.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
        }
    }

    Y_UNIT_TEST(RecursiveChownSkipsOnlyVirtualAndPrivateChildren) {
        TServer store;
        UNIT_ASSERT_VALUES_EQUAL(store.Run({"permissions", "chown", "-R", "store", "user"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(store.UnexpectedRequests.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(store.OwnerChanges.load(), 5);

        TServer table;
        table.ListedSourceType = Entry::COLUMN_TABLE;
        UNIT_ASSERT_VALUES_EQUAL(table.Run({"permissions", "chown", "-R", "src", "user"}), EXIT_SUCCESS);
        UNIT_ASSERT_VALUES_EQUAL(table.OwnerChanges.load(), 1);
    }

    Y_UNIT_TEST(RemovalRejectsDirectoryReplacedByDatabase) {
        TServer server;
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run({"rm", "-rf", "replaced"}), yexception,
            "Database '/Root/replaced/nested'");
        UNIT_ASSERT_VALUES_EQUAL(server.SubdomainReads.load(), 1);
        UNIT_ASSERT_VALUES_EQUAL(server.SessionAttempts.load(), 0);
        UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
    }

    Y_UNIT_TEST(RemovalSkipsLegacySecretsButVisitsOtherDirectories) {
        TServer server;
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run({"rm", "-rf", ".metadata"}), yexception, "UNAUTHORIZED");
        UNIT_ASSERT_VALUES_EQUAL(server.UnexpectedRequests.load(), 0);
    }

    Y_UNIT_TEST(RecursiveChownAbortsBeforeMutationOnListingError) {
        TServer server;
        server.ChildType = Entry::DIRECTORY;
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run({"permissions", "chown", "-R", "src", "user"}), yexception, "UNAUTHORIZED");
        UNIT_ASSERT_VALUES_EQUAL(server.OwnerChanges.load(), 0);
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
