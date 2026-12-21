#include <ydb/public/lib/ydb_cli/commands/ydb_admin.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_database.h>
#include <ydb/public/lib/ydb_cli/common/scheme_path_completer.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>

#include <library/cpp/getopt/small/completer.h>
#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/generic/scope.h>
#include <util/stream/file.h>
#include <util/string/builder.h>
#include <util/system/tempfile.h>

#include <limits>

namespace NYdb::NConsoleClient {
namespace {

class TDatabaseService final : public Ydb::Cms::V1::CmsService::Service {
public:
    Ydb::Cms::GetDatabaseStatusResult Status;
    Ydb::Cms::GetDatabaseStatusResult AfterRemoval;
    bool FailVerification = false;
    size_t StatusCalls = 0;
    size_t LostCreateReplies = 0;
    bool LoseFirstAlterReply = false;
    bool InterveningAlter = false;
    TVector<Ydb::Cms::CreateDatabaseRequest> CreateAttempts;
    TVector<Ydb::Cms::AlterDatabaseRequest> AlterAttempts;
    Ydb::Cms::CreateDatabaseRequest Create;
    Ydb::Cms::RemoveDatabaseRequest Remove;
    TString RemoveConnectionDatabase;
    Ydb::Cms::AlterDatabaseRequest Alter;
    TString StatusPath;

    grpc::Status ListDatabases(grpc::ServerContext*, const Ydb::Cms::ListDatabasesRequest*,
        Ydb::Cms::ListDatabasesResponse* response) override
    {
        Ydb::Cms::ListDatabasesResult result;
        result.add_paths("/Root/orders");
        result.add_paths("/Root/sales");
        Success(response)->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status DescribeDatabaseOptions(grpc::ServerContext*, const Ydb::Cms::DescribeDatabaseOptionsRequest*,
        Ydb::Cms::DescribeDatabaseOptionsResponse* response) override
    {
        Ydb::Cms::DescribeDatabaseOptionsResult result;
        result.add_storage_units()->set_kind("ssd");
        result.add_availability_zones()->set_name("zone-a");
        auto* unit = result.add_computational_units();
        unit->set_kind("small");
        unit->add_allowed_availability_zones("zone-a");
        unit->add_allowed_availability_zones("zone-b");
        Success(response)->mutable_result()->PackFrom(result);
        return grpc::Status::OK;
    }

    grpc::Status GetDatabaseStatus(grpc::ServerContext*, const Ydb::Cms::GetDatabaseStatusRequest* request,
        Ydb::Cms::GetDatabaseStatusResponse* response) override
    {
        StatusPath = request->path();
        ++StatusCalls;
        auto* operation = Success(response);
        if (Alter.storage_units_to_remove_size() && FailVerification) {
            operation->set_status(Ydb::StatusIds::UNAVAILABLE);
            operation->add_issues()->set_message("Verification failed");
        } else {
            operation->mutable_result()->PackFrom(Alter.storage_units_to_remove_size() ? AfterRemoval : Status);
        }
        return grpc::Status::OK;
    }

    grpc::Status CreateDatabase(grpc::ServerContext*, const Ydb::Cms::CreateDatabaseRequest* request,
        Ydb::Cms::CreateDatabaseResponse* response) override
    {
        Create = *request;
        CreateAttempts.push_back(*request);
        if (CreateAttempts.size() <= LostCreateReplies) {
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Lost create reply");
        }
        Success(response);
        return grpc::Status::OK;
    }

    grpc::Status AlterDatabase(grpc::ServerContext*, const Ydb::Cms::AlterDatabaseRequest* request,
        Ydb::Cms::AlterDatabaseResponse* response) override
    {
        AlterAttempts.push_back(*request);
        auto* operation = Success(response);
        // Console recognizes the most recent key before checking the generation.
        if (!InterveningAlter && !request->idempotency_key().empty() && request->idempotency_key() == Alter.idempotency_key()) {
            return grpc::Status::OK;
        }
        if (request->generation() && request->generation() != Status.generation()) {
            operation->set_status(Ydb::StatusIds::BAD_REQUEST);
            operation->add_issues()->set_message("Database generation changed");
        } else {
            Alter = *request;
            if (LoseFirstAlterReply && AlterAttempts.size() == 1) {
                Status.set_generation(Status.generation() + (InterveningAlter ? 2 : 1));
                return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Lost alter reply");
            }
        }
        return grpc::Status::OK;
    }

    grpc::Status RemoveDatabase(grpc::ServerContext* context, const Ydb::Cms::RemoveDatabaseRequest* request,
        Ydb::Cms::RemoveDatabaseResponse* response) override
    {
        Remove = *request;
        const auto& metadata = context->client_metadata();
        if (const auto it = metadata.find("x-ydb-database"); it != metadata.end()) {
            RemoveConnectionDatabase.assign(it->second.data(), it->second.size());
        }
        Success(response);
        return grpc::Status::OK;
    }

private:
    template <typename TResponse>
    static Ydb::Operations::Operation* Success(TResponse* response) {
        auto* operation = response->mutable_operation();
        operation->set_status(Ydb::StatusIds::SUCCESS);
        operation->set_ready(true);
        return operation;
    }
};

void RedirectDescriptor(const TFile& file, int descriptor) {
    TFileHandle handle(file.GetHandle());
    Y_DEFER { handle.Release(); };
    UNIT_ASSERT(handle.Duplicate2Posix(descriptor) != -1);
}

struct TDatabaseFixture {
    TDatabaseService Service;
    int Port = 0;
    std::unique_ptr<grpc::Server> Server;

    TDatabaseFixture() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &Port);
        builder.RegisterService(&Service);
        Server = builder.BuildAndStart();
        UNIT_ASSERT(Server);
        Service.Status.set_path("/Root/orders");
        Service.Status.set_state(Ydb::Cms::GetDatabaseStatusResult::RUNNING);
        Service.Status.set_generation(5);
        auto* storage = Service.Status.mutable_required_resources()->add_storage_units();
        storage->set_unit_kind("ssd");
        storage->set_count(7);
        auto* quotas = Service.Status.mutable_database_quotas();
        quotas->set_data_size_hard_quota(100);
        quotas->set_data_size_soft_quota(50);
        quotas->set_data_stream_shards_quota(10);
        Service.AfterRemoval = Service.Status;
        Service.AfterRemoval.set_generation(6);
        Service.AfterRemoval.mutable_required_resources()->mutable_storage_units(0)->set_count(5);
    }

    TString Run(TVector<TString> args, const TString& database = "/Root/orders",
        bool assumeYes = true, int expectedExit = EXIT_SUCCESS)
    {
        args.insert(args.begin(), {"admin", "database"});
        TVector<char*> argv;
        for (auto& arg : args) {
            argv.push_back(arg.Detach());
        }
        TClientCommand::TConfig config(argv.size(), argv.data());
        config.Address = TStringBuilder() << "127.0.0.1:" << Port;
        config.Database = database;
        config.EnableSsl = false;
        config.SkipDiscovery = true;
        config.AssumeYes = assumeYes;
        TCommandAdmin command;
        static_cast<TClientCommand&>(command).PropagateFlags({});
        command.Prepare(config);
        UNIT_ASSERT(config.AllowEmptyDatabase);
        return CaptureOutput([&] {
            UNIT_ASSERT_VALUES_EQUAL(command.ValidateAndRun(config), expectedExit);
        });
    }

    TString Complete(const char* name, const char* prefix) {
        const char* argv[] = {"ydb", "---CUSTOM-COMPLETION---", name, "1", prefix, ""};
        int argc = 6;
        const auto ctx = DetectSchemeCompletion(argc, argv);
        UNIT_ASSERT(ctx);
        TDriver driver(TDriverConfig().SetEndpoint("127.0.0.1:" + std::to_string(Port))
            .SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Off));
        return CaptureOutput([&] {
            RunSchemeCompletion(driver, "/Root", *ctx);
        });
    }

    template <typename TCallback>
    static TString CaptureOutput(TCallback callback) {
        Cout.Flush();
        TFile saved = Duplicate(stdout);
        TTempFileHandle captured;
        Y_DEFER {
            Cout.Flush();
            RedirectDescriptor(saved, 1);
        };
        RedirectDescriptor(captured, 1);
        callback();
        Cout.Flush();
        return TFileInput(captured.Name()).ReadAll();
    }
};

template <typename TRequest>
void CheckReplay(TVector<TRequest> attempts, size_t count = 2) {
    UNIT_ASSERT_VALUES_EQUAL(attempts.size(), count);
    UNIT_ASSERT(!attempts.front().idempotency_key().empty());
    // Per-attempt deadlines may differ, but the mutation itself must not.
    for (auto& request : attempts) {
        request.clear_operation_params();
    }
    for (size_t i = 1; i < attempts.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL(attempts.front().SerializeAsString(), attempts[i].SerializeAsString());
    }
}

} // namespace

Y_UNIT_TEST_SUITE(DatabaseCommands) {
    Y_UNIT_TEST(DatabaseTypesExposeOnlyApplicableOptions) {
        TString program = "ydb";
        char* argv[] = {program.Detach(), nullptr};
        TClientCommand::TConfig config(1, argv);
        TClientCommandTree database("database");
        AddDatabaseManagementCommands(database);
        TClientCommand& commands = database;
        auto* create = commands.FindNextCommand("create");
        for (const TString& type : {TString("dedicated"), TString("shared"), TString("serverless")}) {
            auto* command = create->FindNextCommand(type);
            command->PrepareOptions(config, false);
            const auto& opts = command->Opts.GetOpts();
            const bool serverless = type == "serverless";
            UNIT_ASSERT(opts.GetLongOption("database-path").IsRequired());
            UNIT_ASSERT(opts.GetLongOption("database-path").Completer_);
            UNIT_ASSERT(opts.HasLongOption("attribute"));
            UNIT_ASSERT(opts.HasLongOption("data-size-hard-quota"));
            UNIT_ASSERT(opts.HasLongOption("data-size-soft-quota"));
            UNIT_ASSERT_VALUES_EQUAL(opts.HasLongOption("no-tx"), type == "dedicated");
            UNIT_ASSERT_VALUES_EQUAL(opts.HasLongOption("storage-units"), !serverless);
            UNIT_ASSERT_VALUES_EQUAL(opts.HasLongOption("shared-database-path"), serverless);
            const auto& resource = opts.GetLongOption(serverless ? "shared-database-path" : "storage-units");
            UNIT_ASSERT(resource.IsRequired());
            UNIT_ASSERT(resource.Completer_);
            UNIT_ASSERT(!opts.HasLongOption("idempotency-key"));
            UNIT_ASSERT(!opts.HasLongOption("file"));
            UNIT_ASSERT(!opts.HasLongOption("shared"));
            UNIT_ASSERT(!opts.HasLongOption("serverless-from"));
        }
        UNIT_ASSERT_EXCEPTION(commands.FindNextCommand("alter"), yexception);
        UNIT_ASSERT_EXCEPTION(commands.FindNextCommand("units"), yexception);

        auto* quotas = commands.FindNextCommand("quotas")->FindNextCommand("get");
        quotas->PrepareOptions(config, false);
        const auto& quotaName = quotas->Opts.GetOpts().GetLongOption("name");
        UNIT_ASSERT(quotaName.Completer_);
        UNIT_ASSERT(quotaName.GetChoicesHelp().Contains("data-size-hard-quota"));
        UNIT_ASSERT(quotaName.GetChoicesHelp().Contains("data-size-soft-quota"));
        auto* set = commands.FindNextCommand("quotas")->FindNextCommand("set");
        set->PrepareOptions(config, false);
        UNIT_ASSERT(!set->Opts.GetOpts().HasLongOption("idempotency-key"));
        for (const TString& action : {TString("add"), TString("remove")}) {
            auto* command = commands.FindNextCommand("storage-units")->FindNextCommand(action);
            command->PrepareOptions(config, false);
            const auto& opts = command->Opts.GetOpts();
            UNIT_ASSERT(!opts.HasLongOption("idempotency-key"));
            UNIT_ASSERT(opts.GetFreeArgSpecs().at(0).Completer_);
            UNIT_ASSERT(opts.GetTrailingArgSpec().Completer_);
        }
    }

    Y_UNIT_TEST(CompleteAbsoluteDatabasePaths) {
        TDatabaseFixture f;
        UNIT_ASSERT_VALUES_EQUAL(f.Complete("DatabasePathCompleter", ""), "\n/\n/Root/orders\n/Root/sales\n");
        UNIT_ASSERT_VALUES_EQUAL(f.Complete("DatabasePathCompleter", "/Root/or"), "/Root/\n/\n/Root/orders\n");
        UNIT_ASSERT_VALUES_EQUAL(f.Complete("DatabaseParentCompleter", ""), "\n/\n/Root/\n");
    }

    Y_UNIT_TEST(ClusterCommands) {
        TDatabaseFixture f;
        UNIT_ASSERT_VALUES_EQUAL(f.Run({"list"}, ""), "Databases:\n  /Root/orders\n  /Root/sales\n");
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"list", "--format", "json"}, "/Root"), "/Root/sales");
        const auto options = f.Run({"options"}, "/Root");
        UNIT_ASSERT_STRING_CONTAINS(options, "Storage unit kinds:\n  ssd");
        UNIT_ASSERT_STRING_CONTAINS(options, "Availability zones:\n  zone-a");
        UNIT_ASSERT_STRING_CONTAINS(options, "small (zones: zone-a, zone-b)");
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"options", "--format", "json"}, ""), "zone-b");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"list"}), TMisuseException, "root domain");
    }

    Y_UNIT_TEST(StatusAndDatabasePath) {
        TDatabaseFixture f;
        auto& status = f.Service.Status;
        auto* unit = status.mutable_allocated_resources()->add_computational_units();
        unit->set_availability_zone("zone-a");
        unit->set_unit_kind("small");
        unit->set_count(3);
        auto* external = status.add_registered_resources();
        external->set_host("host");
        external->set_port(1234);
        external->set_unit_kind("large");
        status.add_issues()->set_message("Insufficient resources");
        const auto output = f.Run({"status", "--database-path", "/Root/orders"}, "/Root");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "/Root/orders");
        UNIT_ASSERT_STRING_CONTAINS(output, "Database: /Root/orders\nState: RUNNING\nGeneration: 5");
        UNIT_ASSERT_STRING_CONTAINS(output, "Storage ssd: 7");
        UNIT_ASSERT_STRING_CONTAINS(output, "Compute small (zone: zone-a): 3");
        UNIT_ASSERT_STRING_CONTAINS(output, "host:1234 (large)");
        UNIT_ASSERT_STRING_CONTAINS(output, "Insufficient resources");
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"status", "--format", "json"}), "/Root/orders");
        status.mutable_required_shared_resources();
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"status"}), "Required shared resources");
        status.mutable_serverless_resources()->set_shared_database_path("/Root/shared");
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"status"}), "Shared database: /Root/shared");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"status"}, ""), TMisuseException, "absolute database path");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"status", "--database-path", "orders"}), TMisuseException, "absolute database path");
    }

    Y_UNIT_TEST(CreateAndRemove) {
        TDatabaseFixture f;
        const auto& request = f.Service.Create;
        f.Run({"create", "dedicated", "--database-path", "/Root/new", "--storage-units", "ssd:8",
            "--storage-units", "rot:2", "--no-tx", "--attribute", "project=a=b",
            "--data-size-hard-quota", "18446744073709551615", "--data-size-soft-quota", "0"}, "");
        UNIT_ASSERT_VALUES_EQUAL(request.path(), "/Root/new");
        UNIT_ASSERT_VALUES_EQUAL(request.resources().storage_units_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.resources().storage_units(0).unit_kind(), "ssd");
        UNIT_ASSERT_VALUES_EQUAL(request.resources().storage_units(0).count(), 8);
        UNIT_ASSERT_VALUES_EQUAL(request.resources().storage_units(1).unit_kind(), "rot");
        UNIT_ASSERT_VALUES_EQUAL(request.resources().storage_units(1).count(), 2);
        UNIT_ASSERT(request.options().disable_tx_service());
        UNIT_ASSERT_VALUES_EQUAL(request.attributes().at("project"), "a=b");
        const auto key = request.idempotency_key();
        UNIT_ASSERT(!key.empty());
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_hard_quota(), std::numeric_limits<ui64>::max());

        f.Run({"create", "shared", "--database-path", "/Root/shared", "--storage-units", "ssd:3"});
        UNIT_ASSERT_VALUES_EQUAL(request.shared_resources().storage_units_size(), 1);
        UNIT_ASSERT(!request.idempotency_key().empty());
        UNIT_ASSERT(request.idempotency_key() != key);
        UNIT_ASSERT(!request.has_database_quotas());
        f.Run({"create", "serverless", "--database-path", "/Root/new", "--shared-database-path", "/Root/shared"});
        UNIT_ASSERT_VALUES_EQUAL(request.serverless_resources().shared_database_path(), "/Root/shared");
        f.Run({"remove", "--database-path", "/Root/new"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Remove.path(), "/Root/new");
    }

    Y_UNIT_TEST(RemoveWaitsOnServerWithoutChangingConnectionDatabase) {
        TDatabaseFixture f;
        f.Run({"remove", "--database-path", "/Root/orders", "--timeout", "30s"}, "/Root/orders");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.RemoveConnectionDatabase, "/Root/orders");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Remove.path(), "/Root/orders");
        const auto& params = f.Service.Remove.operation_params();
        UNIT_ASSERT_VALUES_EQUAL(params.operation_mode(), Ydb::Operations::OperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL(params.operation_timeout().seconds(), 30);
    }

    Y_UNIT_TEST(RemoveRequiresExplicitTargetAndConfirmation) {
        TDatabaseFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"remove"}), yexception, "database-path");
        TFile saved = Duplicate(stdin);
        TTempFileHandle answer;
        answer.Write("n\n", 2);
        answer.Seek(0, sSet);
        Y_DEFER { RedirectDescriptor(saved, 0); };
        RedirectDescriptor(answer, 0);
        f.Run({"remove", "--database-path", "/Root/orders"}, "/Root", false, EXIT_FAILURE);
        UNIT_ASSERT(f.Service.Remove.path().empty());
    }

    Y_UNIT_TEST(RejectInvalidCreateArguments) {
        TDatabaseFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"create", "serverless", "--database-path", "/Root/order",
            "--shared-database-path", "relative"}), TMisuseException, "absolute path");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"create", "shared", "--database-path", "/Root/share",
            "--storage-units", "ssd:1", "--attribute", "=bad"}), TMisuseException, "KEY=VALUE");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"create", "dedicated", "--database-path", "/Root/orders",
            "--storage-units", "ssd:1", "--attribute", "team=a", "--attribute", "team=b"}), TMisuseException, "more than once");
        UNIT_ASSERT(f.Service.Create.path().empty());
    }

    Y_UNIT_TEST(CheckQuotasBeforeSendingChanges) {
        TDatabaseFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"create", "serverless", "--database-path", "/Root/new",
            "--shared-database-path", "/Root/shared", "--data-size-hard-quota", "100", "--data-size-soft-quota", "200"}),
            TMisuseException, "soft quota");
        UNIT_ASSERT(f.Service.Create.path().empty());
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "set", "--data-size-soft-quota", "101"}), TMisuseException, "soft quota");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "set", "--data-size-hard-quota", "49"}), TMisuseException, "soft quota");
        UNIT_ASSERT(f.Service.Alter.path().empty());
        f.Run({"quotas", "set", "--data-size-hard-quota", "0"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.database_quotas().data_size_hard_quota(), 0);
        f.Run({"quotas", "set", "--data-size-hard-quota", "50"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.database_quotas().data_size_hard_quota(), 50);
    }

    Y_UNIT_TEST(Quotas) {
        TDatabaseFixture f;
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"quotas", "get"}), "Data size soft quota (bytes): 50");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "/Root/orders");
        UNIT_ASSERT_STRING_CONTAINS(f.Run({"quotas", "get", "--format", "json"}), "100");
        UNIT_ASSERT_VALUES_EQUAL(f.Run({"quotas", "get", "--name", "data-size-hard-quota"}), "100\n");
        UNIT_ASSERT_VALUES_EQUAL(f.Run({"quotas", "get", "--name", "data-size-soft-quota"}), "50\n");
        f.Run({"quotas", "set", "--data-size-soft-quota", "0", "--database-path", "/Root/sales"});
        const auto& request = f.Service.Alter;
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "/Root/sales");
        UNIT_ASSERT_VALUES_EQUAL(request.path(), "/Root/sales");
        UNIT_ASSERT(!request.idempotency_key().empty());
        UNIT_ASSERT_VALUES_EQUAL(request.generation(), 5);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_hard_quota(), 100);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_soft_quota(), 0);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_stream_shards_quota(), 10);
        f.Run({"quotas", "set", "--data-size-hard-quota", "200", "--expected-generation", "5"});
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_hard_quota(), 200);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_soft_quota(), 50);
    }

    Y_UNIT_TEST(RejectInvalidQuotaChanges) {
        TDatabaseFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "get", "--name", "unknown"}), yexception, "not allowed");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "set"}), TMisuseException, "at least one");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "set", "--data-size-soft-quota", "-1"}), TMisuseException, "nonnegative");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "set", "--data-size-hard-quota", "10",
            "--expected-generation", "6"}), yexception, "expected 6");
        f.Service.Status.clear_generation();
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"quotas", "set", "--data-size-hard-quota", "10"}), yexception, "generation");
        UNIT_ASSERT(f.Service.Alter.path().empty());
    }

    Y_UNIT_TEST(StorageChanges) {
        TDatabaseFixture f;
        const auto& request = f.Service.Alter;
        f.Run({"storage-units", "add", "--expected-generation", "5", "ssd:2", "rot:1"});
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_add_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_add(0).unit_kind(), "ssd");
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_add(1).count(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.generation(), 5);
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "/Root/orders");
        f.Run({"storage-units", "remove", "ssd:2"});
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_remove_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_remove(0).count(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.generation(), 5);
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "/Root/orders");
    }

    Y_UNIT_TEST(RejectInvalidStorageChanges) {
        TDatabaseFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "ssd"}), TMisuseException, "KIND:COUNT");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "ssd:0"}), TMisuseException, "positive");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "ssd:18446744073709551616"}), TMisuseException, "positive");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "--expected-generation", "4", "ssd:1"}), yexception, "expected 4");
        UNIT_ASSERT(f.Service.AlterAttempts.empty());
        UNIT_ASSERT(f.Service.Alter.path().empty());
    }

    Y_UNIT_TEST(RetryCreateAfterLostReply) {
        TDatabaseFixture f;
        f.Service.LostCreateReplies = 1;
        f.Run({"create", "dedicated", "--database-path", "/Root/new", "--storage-units", "ssd:2"});
        CheckReplay(f.Service.CreateAttempts);
    }

    Y_UNIT_TEST(BoundedCreateRetries) {
        TDatabaseFixture f;
        f.Service.LostCreateReplies = 4;
        UNIT_ASSERT_EXCEPTION(f.Run({"create", "shared", "--database-path", "/Root/new", "--storage-units", "ssd:1"}), std::exception);
        CheckReplay(f.Service.CreateAttempts, 3);
    }

    Y_UNIT_TEST(RetryAlterWithOriginalGenerationAndPayload) {
        const TVector<TString> commands[] = {
            {"storage-units", "add", "ssd:2"},
            {"storage-units", "remove", "ssd:2"},
            {"quotas", "set", "--data-size-hard-quota", "200"},
        };
        for (const auto& args : commands) {
            TDatabaseFixture f;
            f.Service.LoseFirstAlterReply = true;
            f.Run(args);
            CheckReplay(f.Service.AlterAttempts);
            UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.generation(), 5);
            // Only removal needs a second read, to verify the result.
            UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusCalls, args[1] == "remove" ? 2 : 1);
        }
    }

    Y_UNIT_TEST(InterveningAlterStopsRetries) {
        TDatabaseFixture f;
        f.Service.LoseFirstAlterReply = true;
        f.Service.InterveningAlter = true;
        UNIT_ASSERT_EXCEPTION(f.Run({"storage-units", "add", "ssd:2"}), std::exception);
        CheckReplay(f.Service.AlterAttempts);
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.generation(), 5);
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusCalls, 1);
    }

    Y_UNIT_TEST(StorageGroupCountLimitPerKind) {
        TDatabaseFixture f;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"create", "dedicated", "--database-path", "/Root/new",
            "--storage-units", "ssd:4294967296"}), TMisuseException, "cannot exceed");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"create", "shared", "--database-path", "/Root/shared",
            "--storage-units", "ssd:4294967295", "--storage-units", "ssd:1"}), TMisuseException, "cannot exceed");
        UNIT_ASSERT(f.Service.Create.path().empty());
        f.Run({"create", "dedicated", "--database-path", "/Root/new",
            "--storage-units", "ssd:4294967295", "--storage-units", "rot:1"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Create.resources().storage_units(0).count(), std::numeric_limits<ui32>::max());

        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "ssd:4294967295"}), TMisuseException, "cannot exceed");
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "ssd:4294967288", "ssd:1"}), TMisuseException, "cannot exceed");
        auto* shared = f.Service.Status.mutable_required_shared_resources()->add_storage_units();
        shared->set_unit_kind("ssd");
        shared->set_count(7);
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "add", "ssd:4294967289"}), TMisuseException, "cannot exceed");
        UNIT_ASSERT(f.Service.Alter.path().empty());
        f.Run({"storage-units", "add", "ssd:4294967288"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.generation(), 5);
    }

    Y_UNIT_TEST(VerifyStorageReduction) {
        TDatabaseFixture f;
        const auto check = [&](TString units, ui64 generation, TStringBuf message) {
            f.Service.Alter.Clear();
            f.Service.AfterRemoval.set_generation(generation);
            UNIT_ASSERT_EXCEPTION_CONTAINS(f.Run({"storage-units", "remove", units}), yexception, message);
        };
        check("ssd:2", 5, "replay");
        check("ssd:2", 7, "concurrently");
        check("ssd:8", 6, "requested storage reduction");
        check("ssd:1", 6, "counts do not match");
        f.Service.Alter.Clear();
        f.Service.FailVerification = true;
        f.Service.AlterAttempts.clear();
        UNIT_ASSERT_EXCEPTION(f.Run({"storage-units", "remove", "ssd:2"}), std::exception);
        UNIT_ASSERT_VALUES_EQUAL(f.Service.AlterAttempts.size(), 1);
    }

    Y_UNIT_TEST(AttributeTargetFromRelativeConnectionDatabase) {
        TDatabaseFixture f;
        f.Run({"attribute", "get"}, "orders");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "orders");
        f.Run({"attribute", "set", "team=a"}, "orders");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.path(), "orders");
        f.Run({"attribute", "delete", "team"}, "sales");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.path(), "sales");
    }

    Y_UNIT_TEST(AttributeTarget) {
        TDatabaseFixture f;
        (*f.Service.Status.mutable_attributes())["team"] = "sales";
        UNIT_ASSERT_VALUES_EQUAL(f.Run({"attribute", "get"}), "team: sales\n");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.StatusPath, "/Root/orders");
        f.Run({"attribute", "set", "--database-path", "/Root/sales", "team=a"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.path(), "/Root/sales");
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.alter_attributes().at("team"), "a");
        f.Run({"attribute", "delete", "team"});
        UNIT_ASSERT_VALUES_EQUAL(f.Service.Alter.path(), "/Root/orders");
        UNIT_ASSERT(f.Service.Alter.alter_attributes().at("team").empty());
    }
}

} // namespace NYdb::NConsoleClient
