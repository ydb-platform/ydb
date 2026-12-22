#include <ydb/public/lib/ydb_cli/commands/ydb_service_export.h>
#include <ydb/public/lib/ydb_cli/commands/ydb_service_table.h>
#include <ydb/public/lib/ydb_cli/common/describe.h>

#include <ydb/public/api/grpc/ydb_export_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_scheme_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/future.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <util/stream/str.h>
#include <util/string/builder.h>

namespace NYdb::NConsoleClient {
namespace {

using TTableService = Ydb::Table::V1::TableService::Service;
using TSchemeService = Ydb::Scheme::V1::SchemeService::Service;
using TExportService = Ydb::Export::V1::ExportService::Service;

// Exercise the commands directly without registering them in the standalone CLI.
class TTableRpcServer final : public TTableService, public TSchemeService, public TExportService {
public:
    NThreading::TPromise<Ydb::Table::CreateTableRequest> CreateRequest =
        NThreading::NewPromise<Ydb::Table::CreateTableRequest>();
    NThreading::TPromise<Ydb::Export::ExportToYtSettings> ExportSettings =
        NThreading::NewPromise<Ydb::Export::ExportToYtSettings>();

    TTableRpcServer() {
        grpc::ServerBuilder builder;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &Port);
        builder.RegisterService(static_cast<TTableService*>(this));
        builder.RegisterService(static_cast<TSchemeService*>(this));
        builder.RegisterService(static_cast<TExportService*>(this));
        Server = builder.BuildAndStart();
        UNIT_ASSERT(Server);
    }

    ~TTableRpcServer() override {
        Server->Shutdown();
    }

    TDriver MakeDriver() const {
        return TDriver(TDriverConfig().SetEndpoint("127.0.0.1:" + std::to_string(Port))
            .SetDatabase("/Root").SetDiscoveryMode(EDiscoveryMode::Off));
    }

    int Run(TClientCommand&& command, TVector<TString> args) {
        TVector<char*> argv;
        for (auto& arg : args) {
            argv.push_back(arg.Detach());
        }
        TClientCommand::TConfig config(argv.size(), argv.data());
        config.Address = TStringBuilder() << "127.0.0.1:" << Port;
        config.Database = "/Root";
        config.SkipDiscovery = true;
        command.Prepare(config);
        return command.ValidateAndRun(config);
    }

private:
    int Port = 0;
    std::unique_ptr<grpc::Server> Server;

    static grpc::Status Success(auto* response) {
        response->mutable_operation()->set_ready(true);
        response->mutable_operation()->set_status(Ydb::StatusIds::SUCCESS);
        return grpc::Status::OK;
    }

    grpc::Status CreateSession(grpc::ServerContext*, const Ydb::Table::CreateSessionRequest*,
        Ydb::Table::CreateSessionResponse* response) override
    {
        Ydb::Table::CreateSessionResult result;
        result.set_session_id("table-session");
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Success(response);
    }

    grpc::Status CreateTable(grpc::ServerContext*, const Ydb::Table::CreateTableRequest* request,
        Ydb::Table::CreateTableResponse* response) override
    {
        if (!CreateRequest.TrySetValue(*request)) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Duplicate CreateTable");
        }
        return Success(response);
    }

    grpc::Status ListDirectory(grpc::ServerContext*, const Ydb::Scheme::ListDirectoryRequest* request,
        Ydb::Scheme::ListDirectoryResponse* response) override
    {
        Ydb::Scheme::ListDirectoryResult result;
        if (request->path() == "/Root/sales") {
            result.mutable_self()->set_type(Ydb::Scheme::Entry::DIRECTORY);
            for (const auto* name : {"orders", "drafts", "replica"}) {
                auto* child = result.add_children();
                child->set_name(name);
                child->set_type(Ydb::Scheme::Entry::TABLE);
            }
        } else if (request->path() == "/Root/products") {
            result.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        } else {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Unexpected source path");
        }
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Success(response);
    }

    grpc::Status DescribePath(grpc::ServerContext*, const Ydb::Scheme::DescribePathRequest* request,
        Ydb::Scheme::DescribePathResponse* response) override
    {
        if (request->path() != "/Root/events") {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Unexpected table path");
        }
        Ydb::Scheme::DescribePathResult result;
        result.mutable_self()->set_type(Ydb::Scheme::Entry::TABLE);
        result.mutable_self()->set_name("events");
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Success(response);
    }

    grpc::Status DescribeTable(grpc::ServerContext*, const Ydb::Table::DescribeTableRequest* request,
        Ydb::Table::DescribeTableResponse* response) override
    {
        Ydb::Table::DescribeTableResult result;
        if (request->path() == "/Root/sales/replica") {
            (*result.mutable_attributes())["__async_replica"] = "true";
        } else if (request->path() == "/Root/events") {
            if (!request->include_shard_key_bounds() || !request->include_table_stats() || !request->include_partition_stats()) {
                return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Missing partition details");
            }
            auto* storage = result.mutable_storage_settings();
            storage->mutable_tablet_commit_log0()->set_media("fast");
            storage->mutable_tablet_commit_log1()->set_media("ssd");
            storage->set_store_external_blobs(Ydb::FeatureFlag::DISABLED);
            result.mutable_metrics_settings()->set_metrics_level(Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION);
            // After a merge the table has one key range, but two partitions still report statistics.
            auto* stats = result.mutable_table_stats();
            stats->set_partitions(1);
            stats->add_partition_stats()->set_rows_estimate(123);
            stats->add_partition_stats()->set_rows_estimate(9999);
        }
        response->mutable_operation()->mutable_result()->PackFrom(result);
        return Success(response);
    }

    grpc::Status ExportToYt(grpc::ServerContext*, const Ydb::Export::ExportToYtRequest* request,
        Ydb::Export::ExportToYtResponse* response) override
    {
        if (!ExportSettings.TrySetValue(request->settings())) {
            return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Duplicate ExportToYt");
        }
        Ydb::Export::ExportToYtMetadata metadata;
        *metadata.mutable_settings() = request->settings();
        metadata.mutable_settings()->clear_token();
        metadata.set_progress(Ydb::Export::ExportProgress::PROGRESS_DONE);
        response->mutable_operation()->mutable_metadata()->PackFrom(metadata);
        return Success(response);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(TableRpcCommands) {
    Y_UNIT_TEST(CreatePartitionedTableWithSecondaryIndex) {
        TTableRpcServer server;
        UNIT_ASSERT_VALUES_EQUAL(server.Run(TCommandCreateTable(), {
            "create", "sales/orders", "-c", "id:Uint64", "-c", "buyer:Utf8", "-c", "created:Timestamp",
            "-c", "total:Decimal:18:2:default", "-p", "id", "-i", "by_buyer:buyer,created",
            "--preset-name", "orders", "--execution-policy", "online", "--compaction-policy", "frequent",
            "--partitioning-policy", "daily", "--auto-partitioning", "AutoSplitMerge", "--uniform-partitions", "8",
        }), EXIT_SUCCESS);

        UNIT_ASSERT(server.CreateRequest.HasValue());
        const auto& request = server.CreateRequest.GetFuture().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(request.path(), "/Root/sales/orders");
        UNIT_ASSERT_VALUES_EQUAL(request.columns_size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(request.columns(0).name(), "id");
        UNIT_ASSERT(request.columns(0).type().optional_type().item().type_id() == Ydb::Type::UINT64);
        UNIT_ASSERT_VALUES_EQUAL(request.columns(3).name(), "total");
        UNIT_ASSERT_VALUES_EQUAL(request.columns(3).family(), "default");
        const auto& decimal = request.columns(3).type().optional_type().item().decimal_type();
        UNIT_ASSERT_VALUES_EQUAL(decimal.precision(), 18);
        UNIT_ASSERT_VALUES_EQUAL(decimal.scale(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.primary_key_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.primary_key(0), "id");
        UNIT_ASSERT_VALUES_EQUAL(request.indexes_size(), 1);
        const auto& index = request.indexes(0);
        UNIT_ASSERT_VALUES_EQUAL(index.name(), "by_buyer");
        UNIT_ASSERT_VALUES_EQUAL(index.index_columns_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(index.index_columns(0), "buyer");
        UNIT_ASSERT_VALUES_EQUAL(index.index_columns(1), "created");
        const auto& profile = request.profile();
        UNIT_ASSERT_VALUES_EQUAL(profile.preset_name(), "orders");
        UNIT_ASSERT_VALUES_EQUAL(profile.execution_policy().preset_name(), "online");
        UNIT_ASSERT_VALUES_EQUAL(profile.compaction_policy().preset_name(), "frequent");
        UNIT_ASSERT_VALUES_EQUAL(profile.partitioning_policy().preset_name(), "daily");
        UNIT_ASSERT(profile.partitioning_policy().auto_partitioning() == Ydb::Table::PartitioningPolicy::AUTO_SPLIT_MERGE);
        UNIT_ASSERT_VALUES_EQUAL(profile.partitioning_policy().uniform_partitions(), 8);
    }

    Y_UNIT_TEST(RejectIncompleteTableDefinitionBeforeCreate) {
        TTableRpcServer server;
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run(TCommandCreateTable(), {"create", "orders", "-c", "id:Uint64"}),
            yexception, "At least one primary key");
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run(TCommandCreateTable(), {
            "create", "orders", "-c", "id:Uint64", "-p", "id", "-c", "total:Decimal:18",
        }), yexception, "Expected decimal format");
        UNIT_ASSERT_EXCEPTION_CONTAINS(server.Run(TCommandCreateTable(), {
            "create", "orders", "-c", "id:Uint64", "-p", "id", "-c", "buyer:Utf8", "-i", "by_buyer:buyer,",
        }), yexception, "Empty column names");
        UNIT_ASSERT(!server.CreateRequest.HasValue());
    }

    Y_UNIT_TEST(DescribeWarnsAboutStalePartitionStatsAfterMerge) {
        TTableRpcServer server;
        TStringStream out;
        TDescribeLogic describe(server.MakeDriver(), out);
        TDescribeOptions options;
        options.ShowKeyShardBoundaries = true;
        options.ShowPartitionStats = true;
        UNIT_ASSERT_VALUES_EQUAL(describe.Describe("/Root/events", options), EXIT_SUCCESS);

        const auto& text = out.Str();
        UNIT_ASSERT_STRING_CONTAINS(text, "Internal channel 0 commit log storage pool: fast");
        UNIT_ASSERT_STRING_CONTAINS(text, "Internal channel 1 commit log storage pool: ssd");
        UNIT_ASSERT_STRING_CONTAINS(text, "Store large values in \"external blobs\": false");
        UNIT_ASSERT_STRING_CONTAINS(text, "Metrics level: PARTITION");
        UNIT_ASSERT_STRING_CONTAINS(text, "partitions key boundaries size (1) mismatches partitions stats size (2)");
        UNIT_ASSERT_C(text.Contains("-Inf") && text.Contains("+Inf") && text.Contains("123"), text);
        UNIT_ASSERT_C(!text.Contains("9999"), text);
    }

    Y_UNIT_TEST(ExportToYtAppendsOrdersAndReplacesProductSnapshot) {
        TTableRpcServer server;
        UNIT_ASSERT_VALUES_EQUAL(server.Run(TCommandExport(true), {
            "export", "yt", "--proxy", "https://yt.example.test:8443", "--token", "test-token",
            "--item", "source=sales/,destination=//sales/", "--exclude", "/drafts$",
            "--item", "source=products,destination=//catalog,append=false",
            "--use-type-v3", "--description", "Daily sales", "--retries", "3",
        }), EXIT_SUCCESS);

        UNIT_ASSERT(server.ExportSettings.HasValue());
        const auto& settings = server.ExportSettings.GetFuture().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL(settings.host(), "https://yt.example.test");
        UNIT_ASSERT_VALUES_EQUAL(settings.port(), 8443);
        UNIT_ASSERT_VALUES_EQUAL(settings.token(), "test-token");
        UNIT_ASSERT(settings.use_type_v3());
        UNIT_ASSERT_VALUES_EQUAL(settings.description(), "Daily sales");
        UNIT_ASSERT_VALUES_EQUAL(settings.number_of_retries(), 3);
        UNIT_ASSERT_VALUES_EQUAL(settings.items_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(settings.items(0).source_path(), "/Root/sales/orders");
        UNIT_ASSERT_VALUES_EQUAL(settings.items(0).destination_path(), "<append=true>//sales/orders");
        UNIT_ASSERT_VALUES_EQUAL(settings.items(1).source_path(), "/Root/products");
        UNIT_ASSERT_VALUES_EQUAL(settings.items(1).destination_path(), "//catalog");
    }
}

} // namespace NYdb::NConsoleClient
