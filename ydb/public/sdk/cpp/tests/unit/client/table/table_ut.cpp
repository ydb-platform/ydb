#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/common/network.h>

#include <util/string/builder.h>
#include <util/string/cast.h>

#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_table.pb.h>

#include <google/protobuf/arena.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <future>
#include <limits>
#include <new>
#include <thread>
#include <tuple>
#include <utility>

using namespace NYdb;

namespace {
    /**
     * The mock for the table service in the YDB public API.
     */
    class TMockTableService : public Ydb::Table::V1::TableService::Service {
    public:
        virtual grpc::Status CreateSession(
            grpc::ServerContext* /* context */,
            const Ydb::Table::CreateSessionRequest* request,
            Ydb::Table::CreateSessionResponse* response
        ) override {
            std::cerr << "CreateSession():" << std::endl
                << request->DebugString()
                << std::endl;

            // Complete the request successfully with a fake session ID
            //
            // NOTE: This method needs to be mocked to allow the test code to create
            //       a new API session. The test code must call CreateSession()
            //       before calling any other methods, like CreateTable() or AlterTable().
            //       And CreateSession() must see a successful response from the server
            //       in order to create a valid session.
            ++CreateSessionRequests;
            Ydb::Table::CreateSessionResult result;
            result.set_session_id("fake-session-id");

            auto op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);
            op->mutable_result()->PackFrom(result);

            return grpc::Status::OK;
        }

        virtual grpc::Status CreateTable(
            grpc::ServerContext* /* context */,
            const Ydb::Table::CreateTableRequest* request,
            Ydb::Table::CreateTableResponse* response
        ) override {
            std::cerr << "CreateTable():" << std::endl
                << request->DebugString()
                << std::endl;

            //

            if (CreateTableStarted) {
                CreateTableStarted->set_value();
                ContinueCreateTable.wait();
            }

            auto op = response->mutable_operation();

            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);

            // Save the CreateTable request to allow the test to verify it
            LastCreateTableRequest = Ydb::Table::CreateTableRequest(*request);
            return grpc::Status::OK;
        }

        virtual grpc::Status DeleteSession(
            grpc::ServerContext* /* context */,
            const Ydb::Table::DeleteSessionRequest* request,
            Ydb::Table::DeleteSessionResponse* response
        ) override {
            std::cerr << "DeleteSession():" << std::endl
                << request->DebugString()
                << std::endl;

            ++DeleteSessionRequests;

            auto op = response->mutable_operation();
            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);

            return grpc::Status::OK;
        }

        virtual grpc::Status AlterTable(
            grpc::ServerContext* /* context */,
            const Ydb::Table::AlterTableRequest* request,
            Ydb::Table::AlterTableResponse* response
        ) override {
            std::cerr << "AlterTable():" << std::endl
                << request->DebugString()
                << std::endl;

            //

            auto op = response->mutable_operation();

            op->set_ready(true);
            op->set_status(Ydb::StatusIds::SUCCESS);

            // Save the AlterTable request to allow the test to verify it
            LastAlterTableRequest = Ydb::Table::AlterTableRequest(*request);
            return grpc::Status::OK;
        }

        grpc::Status BeginTransaction(grpc::ServerContext*, const Ydb::Table::BeginTransactionRequest*,
                                      Ydb::Table::BeginTransactionResponse* response) override {
            Ydb::Table::BeginTransactionResult result;
            result.mutable_tx_meta()->set_id("fake-transaction-id");
            auto* operation = response->mutable_operation();
            operation->set_ready(true);
            operation->set_status(Ydb::StatusIds::SUCCESS);
            operation->mutable_result()->PackFrom(result);
            return grpc::Status::OK;
        }

        template <class TResponse>
        grpc::Status FinishTransaction(TResponse* response) {
            response->mutable_operation()->set_ready(true);
            response->mutable_operation()->set_status(TransactionStatus);
            return grpc::Status(TransactionGrpcStatus, "transaction response");
        }

        grpc::Status CommitTransaction(grpc::ServerContext*, const Ydb::Table::CommitTransactionRequest*,
                                       Ydb::Table::CommitTransactionResponse* response) override {
            return FinishTransaction(response);
        }

        grpc::Status RollbackTransaction(grpc::ServerContext*, const Ydb::Table::RollbackTransactionRequest*,
                                         Ydb::Table::RollbackTransactionResponse* response) override {
            return FinishTransaction(response);
        }
        Ydb::StatusIds::StatusCode TransactionStatus = Ydb::StatusIds::SUCCESS;
        grpc::StatusCode TransactionGrpcStatus = grpc::StatusCode::OK;
        std::atomic_uint CreateSessionRequests = 0;
        std::optional<Ydb::Table::CreateTableRequest> LastCreateTableRequest;
        std::optional<Ydb::Table::AlterTableRequest> LastAlterTableRequest;
        std::atomic_uint DeleteSessionRequests = 0;
        std::promise<void>* CreateTableStarted = nullptr;
        std::shared_future<void> ContinueCreateTable;
    };

    /**
     * Start the local GRPC server for the given API service.
     *
     * @tparam TService The type of the API service
     *
     * @param[in] address The address/port to listen to
     * @param[in] service The API service to start
     *
     * @return The corresponding GRPC server
     */
    template<class TService>
    std::unique_ptr<grpc::Server> StartGrpcServer(const std::string& address, TService& service) {
        return grpc::ServerBuilder()
            .AddListeningPort(TString{address}, grpc::InsecureServerCredentials())
            .RegisterService(&service)
            .BuildAndStart();
    }

    template<class TPredicate>
    bool WaitUntil(TPredicate&& predicate, std::chrono::milliseconds timeout = std::chrono::seconds(10)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            if (predicate()) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return predicate();
    }

    /**
     * Configure and start a local GRPC server with the mocked table API service.
     *
     * @param[in] tableService The table service to start
     * @param[out] grpcServer Receives the corresponding GRPC server
     * @param[out] driver Receives the connection pool to the server
     * @param[out] tableClient Receives the API client for the table API service
     * @param[out] tableSession Receives the client session for the table API service
     */
    void StartServerWithTableService(
        TMockTableService& tableService,
        std::unique_ptr<grpc::Server>& grpcServer,
        std::unique_ptr<TDriver>& driver,
        std::unique_ptr<NTable::TTableClient>& tableClient,
        std::unique_ptr<NTable::TSession>& tableSession
    ) {
        // Start the local GRPC service for the given table API service
        NTesting::InitPortManagerFromEnv();
        const auto tablePortHolder = NTesting::GetFreePort();
        const ui16 tablePort = static_cast<ui16>(tablePortHolder);

        grpcServer = StartGrpcServer(
            TStringBuilder() << "127.0.0.1:" << tablePort,
            tableService
        );

        // Start the connection pool and create the API client for the table API service
        driver = std::make_unique<TDriver>(
            TDriverConfig()
                .SetEndpoint(TStringBuilder() << "localhost:" << tablePort)
                .SetDiscoveryMode(EDiscoveryMode::Off)
                .SetDatabase("/Root/My/DB")
        );

        // Create a new session
        tableClient = std::make_unique<NTable::TTableClient>(*driver);

        auto sessionFuture = tableClient->CreateSession();
        ASSERT_TRUE(sessionFuture.Wait(TDuration::Seconds(10)));

        auto sessionResult = sessionFuture.ExtractValueSync();
        ASSERT_TRUE(sessionResult.IsSuccess());

        tableSession = std::make_unique<NTable::TSession>(sessionResult.GetSession());
    }

} // namespace <anonymous>

TEST(TableTest, ColumnFamilyCompressionRoundTrip) {
    using NTable::EColumnFamilyCompression;
    const std::pair<EColumnFamilyCompression, Ydb::Table::ColumnFamily::Compression> codecs[] = {
        {EColumnFamilyCompression::None, Ydb::Table::ColumnFamily::COMPRESSION_NONE},
        {EColumnFamilyCompression::LZ4, Ydb::Table::ColumnFamily::COMPRESSION_LZ4},
        {EColumnFamilyCompression::ZSTD, Ydb::Table::ColumnFamily::COMPRESSION_ZSTD},
    };
    for (const auto& [codec, protoCodec] : codecs) {
        const auto family = NTable::TColumnFamilyBuilder("compressed")
                                .SetCompression(codec)
                                .Build();
        EXPECT_EQ(family.GetProto().compression(), protoCodec);
        EXPECT_EQ(family.GetCompression(), codec);
        EXPECT_FALSE(family.GetCompressionLevel().has_value());

        Ydb::Table::ColumnFamily proto;
        proto.set_compression(protoCodec);
        EXPECT_EQ(NTable::TColumnFamilyDescription(proto).GetCompression(), codec);
    }

    Ydb::Table::ColumnFamily proto;
    EXPECT_FALSE(NTable::TColumnFamilyDescription(proto).GetCompression().has_value());
    proto.set_compression(static_cast<Ydb::Table::ColumnFamily::Compression>(999));
    EXPECT_FALSE(NTable::TColumnFamilyDescription(proto).GetCompression().has_value());
}

TEST(TableTest, ColumnFamilyCompressionLevelRoundTrip) {
    for (const std::int32_t level : {0, 1, 7, 22}) {
        const auto family = NTable::TColumnFamilyBuilder("compressed")
                                .SetCompression(NTable::EColumnFamilyCompression::ZSTD)
                                .SetCompressionLevel(level)
                                .Build();
        ASSERT_TRUE(family.GetProto().has_compression_level());
        EXPECT_EQ(family.GetProto().compression_level(), level);
        EXPECT_EQ(family.GetCompressionLevel(), level);
    }
}

TEST(TableTest, ChangefeedCompressionRoundTripAndOverwrite) {
    using namespace NTable;

    Ydb::Table::Changefeed proto;
    proto.mutable_compression()->mutable_zstd()->set_level(22);

    TChangefeedDescription("feed", EChangefeedMode::Updates, EChangefeedFormat::Json)
        .WithCompression(TChangefeedCompressionZstd{7})
        .SerializeTo(proto);
    ASSERT_TRUE(proto.has_compression());
    ASSERT_TRUE(proto.compression().has_zstd());
    ASSERT_TRUE(proto.compression().zstd().has_level());
    EXPECT_EQ(proto.compression().zstd().level(), 7);

    auto roundTrip = TProtoAccessor::FromProto(proto);
    const auto* roundTripZstd = std::get_if<TChangefeedCompressionZstd>(&roundTrip.GetCompression());
    ASSERT_NE(roundTripZstd, nullptr);
    ASSERT_TRUE(roundTripZstd->Level);
    EXPECT_EQ(*roundTripZstd->Level, 7);
    EXPECT_NE(ToString(roundTrip).find("compression: zstd, compression_level: 7"), std::string::npos);

    const auto sameCompression = TChangefeedDescription("feed", EChangefeedMode::Updates, EChangefeedFormat::Json)
        .WithCompression(TChangefeedCompressionZstd{7});
    const auto differentCompression = TChangefeedDescription("feed", EChangefeedMode::Updates, EChangefeedFormat::Json)
        .WithCompression(TChangefeedCompressionZstd{8});
    EXPECT_EQ(roundTrip, sameCompression);
    EXPECT_NE(roundTrip, differentCompression);

    TChangefeedDescription("feed", EChangefeedMode::Updates, EChangefeedFormat::Json)
        .WithCompression(TChangefeedCompressionZstd{})
        .SerializeTo(proto);
    ASSERT_TRUE(proto.compression().has_zstd());
    EXPECT_FALSE(proto.compression().zstd().has_level());
    roundTrip = TProtoAccessor::FromProto(proto);
    roundTripZstd = std::get_if<TChangefeedCompressionZstd>(&roundTrip.GetCompression());
    ASSERT_NE(roundTripZstd, nullptr);
    EXPECT_FALSE(roundTripZstd->Level);
    EXPECT_NE(ToString(roundTrip).find("compression: zstd"), std::string::npos);
    EXPECT_EQ(ToString(roundTrip).find("compression_level"), std::string::npos);

    TChangefeedDescription("feed", EChangefeedMode::Updates, EChangefeedFormat::Json)
        .WithCompression(TChangefeedCompressionNone{})
        .SerializeTo(proto);
    EXPECT_FALSE(proto.has_compression());

    proto.mutable_compression()->mutable_none();
    roundTrip = TProtoAccessor::FromProto(proto);
    EXPECT_TRUE(std::holds_alternative<TChangefeedCompressionNone>(roundTrip.GetCompression()));
    Ydb::Table::Changefeed uncompressedProto;
    roundTrip.SerializeTo(uncompressedProto);
    EXPECT_FALSE(uncompressedProto.has_compression());

    proto.mutable_compression()->clear_codec();
    roundTrip = TProtoAccessor::FromProto(proto);
    Ydb::Table::Changefeed invalidProto;
    roundTrip.SerializeTo(invalidProto);
    ASSERT_TRUE(invalidProto.has_compression());
    EXPECT_EQ(invalidProto.compression().codec_case(), Ydb::Table::ChangefeedCompression::CODEC_NOT_SET);

    proto.clear_compression();
    const auto uncompressed = TChangefeedDescription("feed", EChangefeedMode::Updates, EChangefeedFormat::Json);
    EXPECT_NE(roundTrip, uncompressed);
    EXPECT_EQ(TProtoAccessor::FromProto(proto), uncompressed);
}

TEST(TableTest, ChangefeedTopicPartitioningModeRoundTrip) {
    using namespace NTable;

    const auto unspecified = TChangefeedDescription("feed", EChangefeedMode::NewAndOldImages, EChangefeedFormat::Json);
    EXPECT_FALSE(unspecified.GetTopicPartitioningMode());

    for (const auto mode : {EChangefeedTopicPartitioningMode::KeyHash, EChangefeedTopicPartitioningMode::KeyRange}) {
        const auto changefeed = TChangefeedDescription(unspecified).WithTopicPartitioningMode(mode);

        Ydb::Table::Changefeed proto;
        changefeed.SerializeTo(proto);
        EXPECT_EQ(TProtoAccessor::FromProto(proto).GetTopicPartitioningMode(), mode);
        EXPECT_EQ(TProtoAccessor::FromProto(proto), changefeed);
        EXPECT_NE(TProtoAccessor::FromProto(proto), unspecified);
        EXPECT_NE(changefeed.ToString(), unspecified.ToString());

        Ydb::Table::ChangefeedDescription description;
        changefeed.SerializeTo(description);
        EXPECT_EQ(TProtoAccessor::FromProto(description).GetTopicPartitioningMode(), mode);

        unspecified.SerializeTo(proto);
        EXPECT_EQ(proto.topic_partitioning_mode(), Ydb::Table::ChangefeedTopicPartitioningMode::MODE_UNSPECIFIED);
    }

    Ydb::Table::Changefeed unknownProto;
    unspecified.SerializeTo(unknownProto);
    unknownProto.set_topic_partitioning_mode(static_cast<Ydb::Table::ChangefeedTopicPartitioningMode::Mode>(100));
    const auto unknown = TProtoAccessor::FromProto(unknownProto);
    EXPECT_EQ(unknown.GetTopicPartitioningMode(), EChangefeedTopicPartitioningMode::Unknown);
    unknown.SerializeTo(unknownProto);
    EXPECT_EQ(unknownProto.topic_partitioning_mode(), Ydb::Table::ChangefeedTopicPartitioningMode::MODE_UNSPECIFIED);
}

TEST(TableTest, ZstdColumnFamilyRequests) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;
    StartServerWithTableService(tableService, grpcServer, driver, tableClient, tableSession);

    auto createFuture = tableSession->CreateTable(
        "/Root/My/DB/test_table",
        NTable::TTableBuilder()
            .AddNullableColumn("Key", EPrimitiveType::Uint64)
            .SetPrimaryKeyColumn("Key")
            .BeginColumnFamily("default")
            .SetCompression(NTable::EColumnFamilyCompression::ZSTD)
            .SetCompressionLevel(7)
            .EndColumnFamily()
            .Build());
    ASSERT_TRUE(createFuture.Wait(TDuration::Seconds(10)));
    ASSERT_TRUE(createFuture.ExtractValueSync().IsSuccess());
    ASSERT_TRUE(tableService.LastCreateTableRequest.has_value());
    ASSERT_EQ(tableService.LastCreateTableRequest->column_families_size(), 1);
    const auto& createdFamily = tableService.LastCreateTableRequest->column_families(0);
    EXPECT_EQ(createdFamily.compression(), Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
    EXPECT_EQ(createdFamily.compression_level(), 7);

    auto alterFuture = tableSession->AlterTable(
        "/Root/My/DB/test_table",
        NTable::TAlterTableSettings()
            .BeginAddColumnFamily("cold")
            .SetCompression(NTable::EColumnFamilyCompression::ZSTD)
            .SetCompressionLevel(22)
            .EndAddColumnFamily()
            .BeginAlterColumnFamily("default")
            .SetCompressionLevel(0)
            .EndAlterColumnFamily());
    ASSERT_TRUE(alterFuture.Wait(TDuration::Seconds(10)));
    ASSERT_TRUE(alterFuture.ExtractValueSync().IsSuccess());
    ASSERT_TRUE(tableService.LastAlterTableRequest.has_value());
    ASSERT_EQ(tableService.LastAlterTableRequest->add_column_families_size(), 1);
    const auto& addedFamily = tableService.LastAlterTableRequest->add_column_families(0);
    EXPECT_EQ(addedFamily.compression(), Ydb::Table::ColumnFamily::COMPRESSION_ZSTD);
    EXPECT_EQ(addedFamily.compression_level(), 22);
    ASSERT_EQ(tableService.LastAlterTableRequest->alter_column_families_size(), 1);
    const auto& alteredFamily = tableService.LastAlterTableRequest->alter_column_families(0);
    EXPECT_EQ(alteredFamily.compression(), Ydb::Table::ColumnFamily::COMPRESSION_UNSPECIFIED);
    ASSERT_TRUE(alteredFamily.has_compression_level());
    EXPECT_EQ(alteredFamily.compression_level(), 0);
}

TEST(TableTest, FulltextSuperLemmerAnalyzerRoundTrip) {
    NTable::TFulltextIndexSettings settings;
    NTable::TFulltextIndexSettings::TColumnAnalyzers column;
    column.Column = "Text";
    column.Analyzers = NTable::TFulltextIndexSettings::TAnalyzers::SuperLemmer("russian");
    settings.Columns.push_back(column);

    Ydb::Table::FulltextIndexSettings proto;
    settings.SerializeTo(proto);
    ASSERT_EQ(proto.columns_size(), 1);
    ASSERT_TRUE(proto.columns(0).has_analyzers());
    ASSERT_TRUE(proto.columns(0).analyzers().use_filter_superlemmer());

    const auto restored = NTable::TFulltextIndexSettings::FromProto(proto);
    ASSERT_EQ(restored.Columns.size(), 1);
    ASSERT_TRUE(restored.Columns[0].Analyzers.has_value());
    const auto& analyzers = *restored.Columns[0].Analyzers;
    ASSERT_EQ(analyzers.Language.value_or(""), "russian");
    ASSERT_TRUE(analyzers.UseFilterLowercase.value_or(false));
    ASSERT_TRUE(analyzers.UseFilterStopwords.value_or(false));
    ASSERT_TRUE(analyzers.UseFilterSuperLemmer.value_or(false));
    ASSERT_NE(ToString(restored).find("use_filter_superlemmer: true"), TString::npos);
}

namespace {
    class TBulkUpsertService final : public TMockTableService {
    public:
        grpc::Status BulkUpsert(
            grpc::ServerContext*,
            const Ydb::Table::BulkUpsertRequest* request,
            Ydb::Table::BulkUpsertResponse* response
        ) override {
            const auto attempt = ++Attempts;
            auto* operation = response->mutable_operation();
            operation->set_ready(true);
            if (request->rows().SerializeAsString() != Expected.SerializeAsString()) {
                operation->set_status(Ydb::StatusIds::BAD_REQUEST);
            } else {
                operation->set_status(attempt <= Failures.load() ? FailureStatus.load() : Ydb::StatusIds::SUCCESS);
            }
            return grpc::Status::OK;
        }

        Ydb::TypedValue Expected;
        std::atomic_uint Attempts = 0;
        std::atomic_uint Failures = 0;
        std::atomic<Ydb::StatusIds::StatusCode> FailureStatus{Ydb::StatusIds::ABORTED};
    };
} // namespace

TEST(TableTest, BulkUpsertWithArenaAndRetries) {
    TBulkUpsertService service;

    const auto type = TTypeBuilder().BeginList().BeginStruct()
        .AddMember("Key").Primitive(EPrimitiveType::Uint64)
        .EndStruct().EndList().Build();
    *service.Expected.mutable_type() = type.GetProto();
    for (unsigned i = 0; i < 64; ++i) {
        service.Expected.mutable_value()->add_items()->add_items()->set_uint64_value(i);
    }

    NTesting::InitPortManagerFromEnv();
    const auto port = NTesting::GetFreePort();
    const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;
    auto server = StartGrpcServer(endpoint, service);
    ASSERT_TRUE(server);
    TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDiscoveryMode(EDiscoveryMode::Off).SetDatabase("/Root/My/DB"));
    NTable::TTableClient client(driver);

    // Small blocks make request allocations visible. Compare identical inputs
    // against the single-attempt path without assuming a protobuf object size.
    static std::atomic_size_t allocated = 0;
    google::protobuf::ArenaOptions options;
    options.start_block_size = options.max_block_size = 128;
    options.block_alloc = [](std::size_t size) {
        allocated += size;
        return ::operator new(size);
    };
    options.block_dealloc = [](void* block, std::size_t) { ::operator delete(block); };

    const auto send = [&](unsigned maxRetries, unsigned failures) {
        service.Attempts = 0;
        service.Failures = failures;
        google::protobuf::Arena arena(options);
        auto* rows = google::protobuf::Arena::CreateMessage<Ydb::Value>(&arena);
        rows->CopyFrom(service.Expected.value());
        const auto settings = NTable::TBulkUpsertSettings()
            .Arena(&arena)
            .ClientTimeout(TDuration::Seconds(10))
            .OperationTimeout(TDuration::Seconds(5))
            .RetrySettings(NTable::TRetryOperationSettings().MaxRetries(maxRetries));
        const auto before = allocated.load();
        const auto result = client.BulkUpsert("/Root/My/DB/items", TValue(type, rows), settings).ExtractValueSync();
        EXPECT_EQ(result.GetStatus(), EStatus::SUCCESS);
        EXPECT_EQ(service.Attempts.load(), failures + 1);
        return allocated.load() - before;
    };
    const auto direct = send(0, 0);
    EXPECT_GT(direct, 0u);
    EXPECT_EQ(send(2, 0), direct);
    EXPECT_EQ(send(2, 2), direct);
}

TEST(TableTest, BulkUpsertRetriesWithoutArena) {
    TBulkUpsertService service;
    const auto rows = TValueBuilder().BeginList()
        .AddListItem().BeginStruct()
            .AddMember("Key").Uint64(42)
            .AddMember("Payload").Utf8("The same payload must reach the server on every attempt")
        .EndStruct()
        .EndList().Build();
    *service.Expected.mutable_type() = rows.GetType().GetProto();
    *service.Expected.mutable_value() = rows.GetProto();

    NTesting::InitPortManagerFromEnv();
    const auto port = NTesting::GetFreePort();
    const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;
    auto server = StartGrpcServer(endpoint, service);
    ASSERT_TRUE(server);
    TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDiscoveryMode(EDiscoveryMode::Off).SetDatabase("/Root/My/DB"));
    NTable::TTableClient client(driver);

    const auto settings = NTable::TBulkUpsertSettings()
        .ClientTimeout(TDuration::Seconds(10))
        .RetrySettings(NTable::TRetryOperationSettings().MaxRetries(2));
    const auto send = [&](Ydb::StatusIds::StatusCode status, unsigned failures) {
        service.Attempts = 0;
        service.Failures = failures;
        service.FailureStatus = status;
        // Transfer unique ownership of the rows and their type to the SDK.
        TValue input(TType(service.Expected.type()), service.Expected.value());
        auto result = client.BulkUpsert("/Root/My/DB/items", std::move(input), settings);
        return result.ExtractValueSync().GetStatus();
    };

    EXPECT_EQ(send(Ydb::StatusIds::ABORTED, 2), EStatus::SUCCESS);
    EXPECT_EQ(service.Attempts.load(), 3u);
    EXPECT_EQ(send(Ydb::StatusIds::ABORTED, 3), EStatus::ABORTED);
    EXPECT_EQ(service.Attempts.load(), 3u);
    EXPECT_EQ(send(Ydb::StatusIds::SCHEME_ERROR, 1), EStatus::SCHEME_ERROR);
    EXPECT_EQ(service.Attempts.load(), 1u);
}

TEST(TableTest, TransactionSessionStatus) {
    NTesting::InitPortManagerFromEnv();
    for (const bool commit : {false, true}) {
        for (const auto status : {EStatus::SUCCESS, EStatus::ABORTED, EStatus::BAD_SESSION, EStatus::CLIENT_DEADLINE_EXCEEDED}) {
            SCOPED_TRACE(::testing::Message() << "commit=" << commit << ", status=" << static_cast<int>(status));
            TMockTableService service;
            service.TransactionStatus = status == EStatus::CLIENT_DEADLINE_EXCEEDED
                                            ? Ydb::StatusIds::SUCCESS
                                            : static_cast<Ydb::StatusIds::StatusCode>(status);
            service.TransactionGrpcStatus = status == EStatus::CLIENT_DEADLINE_EXCEEDED
                                                ? grpc::StatusCode::DEADLINE_EXCEEDED
                                                : grpc::StatusCode::OK;
            const auto port = NTesting::GetFreePort();
            const auto endpoint = TStringBuilder() << "127.0.0.1:" << port;
            auto server = StartGrpcServer(endpoint, service);
            ASSERT_TRUE(server);
            TDriver driver(TDriverConfig().SetEndpoint(endpoint).SetDiscoveryMode(EDiscoveryMode::Off).SetDatabase("/Root/My/DB"));
            NTable::TTableClient client(driver, NTable::TClientSettings().SessionPoolSettings(
                                                    NTable::TSessionPoolSettings().MaxActiveSessions(1).MinPoolSize(1)));
            NTable::TAsyncCreateSessionResult nextSession;
            {
                auto sessionFuture = client.GetSession();
                ASSERT_TRUE(sessionFuture.Wait(TDuration::Seconds(10)));
                auto sessionResult = sessionFuture.ExtractValueSync();
                ASSERT_TRUE(sessionResult.IsSuccess());
                auto session = sessionResult.GetSession();
                auto beginFuture = session.BeginTransaction(NTable::TTxSettings::SerializableRW());
                ASSERT_TRUE(beginFuture.Wait(TDuration::Seconds(10)));
                auto beginResult = beginFuture.ExtractValueSync();
                ASSERT_TRUE(beginResult.IsSuccess());
                auto transaction = beginResult.GetTransaction();
                auto result = commit ? transaction.Commit().Apply([](auto future) {
                    return TStatus(future.ExtractValue());
                })
                                     : transaction.Rollback();
                ASSERT_TRUE(result.Wait(TDuration::Seconds(10)));
                ASSERT_EQ(result.ExtractValueSync().GetStatus(), status);
                ASSERT_EQ(client.GetActiveSessionCount(), 1);
                nextSession = client.GetSession();
                ASSERT_FALSE(nextSession.IsReady());
            }
            ASSERT_TRUE(nextSession.Wait(TDuration::Seconds(10)));
            auto nextResult = nextSession.ExtractValueSync();
            ASSERT_TRUE(nextResult.IsSuccess());
            ASSERT_EQ(client.GetActiveSessionCount(), 1);
            ASSERT_EQ(service.CreateSessionRequests.load(), status == EStatus::SUCCESS || status == EStatus::ABORTED ? 1u : 2u);
        }
    }
}

TEST(TableTest, SessionHandleDestructionSendsDeleteSession) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    tableSession.reset();
    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() == 1u;
    }));

    tableClient.reset();
    driver.reset();
}

TEST(TableTest, ClientDestructorSendsDeleteSessionForPooledSessions) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    tableSession.reset();
    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() == 1u;
    }));
    tableService.DeleteSessionRequests.store(0);

    {
        auto pooledSessionResult = tableClient->GetSession().ExtractValueSync();
        ASSERT_TRUE(pooledSessionResult.IsSuccess());
        auto pooledSession = pooledSessionResult.GetSession();
    }

    tableClient.reset();
    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() == 1u;
    }));

    driver.reset();
}

TEST(TableTest, ExplicitStopClosesPooledSessions) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    tableSession.reset();
    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() == 1u;
    }));
    tableService.DeleteSessionRequests.store(0);

    {
        auto pooledSessionResult = tableClient->GetSession().ExtractValueSync();
        ASSERT_TRUE(pooledSessionResult.IsSuccess());
        auto pooledSession = pooledSessionResult.GetSession();
    }

    ASSERT_EQ(tableService.DeleteSessionRequests.load(), 0u);

    ASSERT_TRUE(tableClient->Stop().Wait(TDuration::Seconds(10)));
    ASSERT_EQ(tableService.DeleteSessionRequests.load(), 1u);
}

TEST(TableTest, CheckedOutPooledSessionClosesRemotelyAfterExplicitStop) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    tableSession.reset();
    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() == 1u;
    }));
    tableService.DeleteSessionRequests.store(0);

    {
        auto pooledSessionResult = tableClient->GetSession().ExtractValueSync();
        ASSERT_TRUE(pooledSessionResult.IsSuccess());
        auto pooledSession = pooledSessionResult.GetSession();

        ASSERT_TRUE(tableClient->Stop().Wait(TDuration::Seconds(10)));
        ASSERT_EQ(tableService.DeleteSessionRequests.load(), 0u);
    }

    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() == 1u;
    }));
}

TEST(TableTest, DriverStopFromResponseCallbackRunsStopNotifications) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    {
        auto pooledSessionResult = tableClient->GetSession().ExtractValueSync();
        ASSERT_TRUE(pooledSessionResult.IsSuccess());
        auto pooledSession = pooledSessionResult.GetSession();
    }

    std::promise<void> createTableStarted;
    auto createTableStartedFuture = createTableStarted.get_future();
    std::promise<void> continueCreateTable;
    tableService.CreateTableStarted = &createTableStarted;
    tableService.ContinueCreateTable = continueCreateTable.get_future().share();

    std::promise<void> callbackDone;
    auto callbackDoneFuture = callbackDone.get_future();
    std::atomic_bool success = false;

    auto requestFuture = tableSession->CreateTable(
        "/Root/My/DB/driver_stop_from_callback",
        NTable::TTableBuilder().Build()
    );

    ASSERT_EQ(createTableStartedFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    requestFuture.Subscribe([&](const NThreading::TFuture<TStatus>& future) mutable {
        success.store(future.GetValue().IsSuccess());
        driver->Stop(true);
        callbackDone.set_value();
    });

    continueCreateTable.set_value();

    ASSERT_EQ(callbackDoneFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    ASSERT_TRUE(success.load());

    ASSERT_TRUE(WaitUntil([&] {
        return tableService.DeleteSessionRequests.load() >= 1u;
    }));
    ASSERT_TRUE(WaitUntil([&] {
        auto stoppedSessionResult = tableClient->CreateSession().ExtractValueSync();
        return stoppedSessionResult.GetStatus() == EStatus::CLIENT_CANCELLED;
    }));
}

TEST(TableTest, DriverStopDoesNotAffectOtherDriver) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driverB;
    std::unique_ptr<NTable::TTableClient> tableClientB;
    std::unique_ptr<NTable::TSession> tableSessionB;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driverB,
        tableClientB,
        tableSessionB
    );

    TDriver driverA(driverB->GetConfig());
    NTable::TTableClient tableClientA(driverA);

    std::promise<void> createTableStarted;
    auto createTableStartedFuture = createTableStarted.get_future();
    std::promise<void> continueCreateTable;
    tableService.CreateTableStarted = &createTableStarted;
    tableService.ContinueCreateTable = continueCreateTable.get_future().share();

    auto requestB = tableSessionB->CreateTable(
        "/Root/My/DB/driver_scope_isolation",
        NTable::TTableBuilder().Build()
    );
    ASSERT_EQ(createTableStartedFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    driverA.Stop(true);

    auto stoppedResult = tableClientA.CreateSession().ExtractValueSync();
    ASSERT_EQ(stoppedResult.GetStatus(), EStatus::CLIENT_CANCELLED);
    ASSERT_FALSE(requestB.Wait(TDuration::MilliSeconds(100)));

    continueCreateTable.set_value();
    ASSERT_TRUE(requestB.Wait(TDuration::Seconds(10)));
    ASSERT_TRUE(requestB.ExtractValueSync().IsSuccess());

    auto secondResultB = tableClientB->CreateSession().ExtractValueSync();
    ASSERT_TRUE(secondResultB.IsSuccess());
}

TEST(TableTest, DropLastOwnersFromResponseCallbackDoesNotDeadlock) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    std::weak_ptr<TGRpcConnectionsImpl> connections = CreateInternalInterface(*driver);

    {
        auto pooledSessionResult = tableClient->GetSession().ExtractValueSync();
        ASSERT_TRUE(pooledSessionResult.IsSuccess());
        auto pooledSession = pooledSessionResult.GetSession();
    }

    std::promise<void> createTableStarted;
    auto createTableStartedFuture = createTableStarted.get_future();
    std::promise<void> continueCreateTable;
    tableService.CreateTableStarted = &createTableStarted;
    tableService.ContinueCreateTable = continueCreateTable.get_future().share();

    std::promise<void> callbackDone;
    auto callbackDoneFuture = callbackDone.get_future();
    std::atomic_bool success = false;

    auto requestFuture = tableSession->CreateTable(
        "/Root/My/DB/drop_owners",
        NTable::TTableBuilder().Build()
    );

    ASSERT_EQ(createTableStartedFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    requestFuture.Subscribe([&](const NThreading::TFuture<TStatus>& future) mutable {
        success.store(future.GetValue().IsSuccess());
        tableSession.reset();
        tableClient.reset();
        driver.reset();
        callbackDone.set_value();
    });

    continueCreateTable.set_value();

    ASSERT_EQ(callbackDoneFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    ASSERT_TRUE(success.load());
    ASSERT_TRUE(WaitUntil([&] {
        return connections.expired();
    }));
    ASSERT_EQ(tableService.DeleteSessionRequests.load(), 2u);
}

TEST(TableTest, DriverStopFromResponseCallbackThenDropOwnersDoesNotDeadlock) {
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    std::weak_ptr<TGRpcConnectionsImpl> connections = CreateInternalInterface(*driver);

    {
        auto pooledSessionResult = tableClient->GetSession().ExtractValueSync();
        ASSERT_TRUE(pooledSessionResult.IsSuccess());
        auto pooledSession = pooledSessionResult.GetSession();
    }

    std::promise<void> createTableStarted;
    auto createTableStartedFuture = createTableStarted.get_future();
    std::promise<void> continueCreateTable;
    tableService.CreateTableStarted = &createTableStarted;
    tableService.ContinueCreateTable = continueCreateTable.get_future().share();

    std::promise<void> callbackDone;
    auto callbackDoneFuture = callbackDone.get_future();
    std::atomic_bool success = false;

    auto requestFuture = tableSession->CreateTable(
        "/Root/My/DB/driver_stop_drop_owners",
        NTable::TTableBuilder().Build()
    );

    ASSERT_EQ(createTableStartedFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);

    requestFuture.Subscribe([&](const NThreading::TFuture<TStatus>& future) mutable {
        success.store(future.GetValue().IsSuccess());
        driver->Stop(true);
        tableSession.reset();
        tableClient.reset();
        driver.reset();
        callbackDone.set_value();
    });

    continueCreateTable.set_value();

    ASSERT_EQ(callbackDoneFuture.wait_for(std::chrono::seconds(10)), std::future_status::ready);
    ASSERT_TRUE(success.load());
    ASSERT_TRUE(WaitUntil([&] {
        return connections.expired();
    }));
}

/**
 * Verify that the SDK creates the CREATE TABLE request correctly,
 * when no metrics configuration is provided.
 */
TEST(TableTest, CreateTableNoMetricsSettings) {
    // Start the mocked table API service
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    // Call the CreateTable() API without any metrics configuration
    auto requestFuture = tableSession->CreateTable(
        "/Root/My/DB/test_table",
        NTable::TTableBuilder()
            .Build()
    );

    ASSERT_TRUE(requestFuture.Wait(TDuration::Seconds(10)));

    auto result = requestFuture.ExtractValueSync();
    ASSERT_TRUE(result.IsSuccess());

    // Make sure the metrics configuration was not set in the CreateTable request
    ASSERT_TRUE(tableService.LastCreateTableRequest.has_value());
    ASSERT_TRUE(!tableService.LastCreateTableRequest->has_metrics_settings());
}

/**
 * Verify that the SDK creates the CREATE TABLE request correctly,
 * when the metrics configuration is provided.
 */
TEST(TableTest, CreateTableWithMetricsSettings) {
    // Start the mocked table API service
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    // Call the CreateTable() API with the metrics configuration configured
    // to every allowed metrics level
    const auto verifyMetricsLevelFunc = [&](
        const TString& metricsLevelName,
        NTable::TMetricsSettings::EMetricsLevel metricsLevel,
        Ydb::Table::MetricsSettings::MetricsLevel protoMetricsLevel
    ) {
        SCOPED_TRACE(testing::Message() << "Metrics level: " << metricsLevelName);

        auto requestFuture = tableSession->CreateTable(
            "/Root/My/DB/test_table",
            NTable::TTableBuilder()
                .SetMetricsSettings(metricsLevel)
                .Build()
        );

        ASSERT_TRUE(requestFuture.Wait(TDuration::Seconds(10)));

        auto result = requestFuture.ExtractValueSync();
        ASSERT_TRUE(result.IsSuccess());

        // Make sure the metrics configuration is set in the CreateTable request
        ASSERT_TRUE(tableService.LastCreateTableRequest.has_value());
        ASSERT_TRUE(tableService.LastCreateTableRequest->has_metrics_settings());

        ASSERT_EQ(
            tableService.LastCreateTableRequest->metrics_settings().metrics_level(),
            protoMetricsLevel
        );
    };

    verifyMetricsLevelFunc(
        "UNSPECIFIED",
        NTable::TMetricsSettings::EMetricsLevel::Unspecified,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_UNSPECIFIED
    );

    verifyMetricsLevelFunc(
        "DISABLED",
        NTable::TMetricsSettings::EMetricsLevel::Disabled,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_DISABLED
    );

    verifyMetricsLevelFunc(
        "DATABASE",
        NTable::TMetricsSettings::EMetricsLevel::Database,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE
    );

    verifyMetricsLevelFunc(
        "TABLE",
        NTable::TMetricsSettings::EMetricsLevel::Table,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE
    );

    verifyMetricsLevelFunc(
        "PARTITION",
        NTable::TMetricsSettings::EMetricsLevel::Partition,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION
    );
}

/**
 * Verify that the SDK creates the ALTER TABLE request correctly,
 * when no metrics configuration is provided.
 */
TEST(TableTest, AlterTableNoMetricsSettings) {
    // Start the mocked table API service
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    // Call the AlterTable() API without any metrics configuration
    auto requestFuture = tableSession->AlterTable(
        "/Root/My/DB/test_table",
        NTable::TAlterTableSettings()
    );

    ASSERT_TRUE(requestFuture.Wait(TDuration::Seconds(10)));

    auto result = requestFuture.ExtractValueSync();
    ASSERT_TRUE(result.IsSuccess());

    // Make sure the metrics configuration was not set in the AlterTable request
    ASSERT_TRUE(tableService.LastAlterTableRequest.has_value());

    ASSERT_EQ(
        tableService.LastAlterTableRequest->metrics_settings_action_case(),
        Ydb::Table::AlterTableRequest::METRICS_SETTINGS_ACTION_NOT_SET
    );

    ASSERT_TRUE(!tableService.LastAlterTableRequest->has_set_metrics_settings());
    ASSERT_TRUE(!tableService.LastAlterTableRequest->has_drop_metrics_settings());
}

/**
 * Verify that the SDK creates the ALTER TABLE request correctly,
 * when the metrics configuration is explicitly dropped.
 */
TEST(TableTest, AlterTableDroppedMetricsSettings) {
    // Start the mocked table API service
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    // Call the AlterTable() API with the metrics configuration dropped
    auto requestFuture = tableSession->AlterTable(
        "/Root/My/DB/test_table",
        NTable::TAlterTableSettings()
            .BeginAlterMetricsSettings()
            .Drop()
            .EndAlterMetricsSettings()
    );

    ASSERT_TRUE(requestFuture.Wait(TDuration::Seconds(10)));

    auto result = requestFuture.ExtractValueSync();
    ASSERT_TRUE(result.IsSuccess());

    // Make sure the metrics configuration was not set in the AlterTable request
    ASSERT_TRUE(tableService.LastAlterTableRequest.has_value());

    ASSERT_EQ(
        tableService.LastAlterTableRequest->metrics_settings_action_case(),
        Ydb::Table::AlterTableRequest::kDropMetricsSettings
    );

    ASSERT_TRUE(!tableService.LastAlterTableRequest->has_set_metrics_settings());
    ASSERT_TRUE(tableService.LastAlterTableRequest->has_drop_metrics_settings());
}

/**
 * Verify proto round-trip for equi-height histogram multi-column statistics.
 */
TEST(TableTest, MultiColumnStatisticsEqHeightHistogramRoundTrip) {
    NTable::TMultiColumnStatisticsDescription desc(
        "h1",
        {"a", "b"},
        {NTable::EMultiColumnStatisticsType::EqHeightHistogram});

    Ydb::Table::TableMultiColumnStatistics proto;
    desc.SerializeTo(proto);
    ASSERT_EQ(proto.name(), "h1");
    ASSERT_EQ(proto.columns_size(), 2);
    ASSERT_EQ(proto.types_size(), 1);
    ASSERT_EQ(proto.types(0), Ydb::Table::TableMultiColumnStatistics::EQ_HEIGHT_HISTOGRAM);

    auto roundTrip = TProtoAccessor::FromProto(proto);
    ASSERT_EQ(roundTrip.GetName(), "h1");
    ASSERT_EQ(roundTrip.GetColumns().size(), 2u);
    ASSERT_EQ(roundTrip.GetTypes().size(), 1u);
    ASSERT_EQ(roundTrip.GetTypes()[0], NTable::EMultiColumnStatisticsType::EqHeightHistogram);
}

/**
 * Verify that the SDK creates the ALTER TABLE request correctly,
 * when the metrics configuration is explicitly set.
 */
TEST(TableTest, AlterTableSetMetricsSettings) {
    // Start the mocked table API service
    TMockTableService tableService;
    std::unique_ptr<grpc::Server> grpcServer;
    std::unique_ptr<TDriver> driver;
    std::unique_ptr<NTable::TTableClient> tableClient;
    std::unique_ptr<NTable::TSession> tableSession;

    StartServerWithTableService(
        tableService,
        grpcServer,
        driver,
        tableClient,
        tableSession
    );

    // Call the AlterTable() API with the metrics configuration set explicitly
    // to every allowed metrics level
    const auto verifyMetricsLevelFunc = [&](
        const TString& metricsLevelName,
        NTable::TMetricsSettings::EMetricsLevel metricsLevel,
        Ydb::Table::MetricsSettings::MetricsLevel protoMetricsLevel
    ) {
        SCOPED_TRACE(testing::Message() << "Metrics level: " << metricsLevelName);

        auto requestFuture = tableSession->AlterTable(
            "/Root/My/DB/test_table",
            NTable::TAlterTableSettings()
                .BeginAlterMetricsSettings()
                .Set(metricsLevel)
                .EndAlterMetricsSettings()
        );

        ASSERT_TRUE(requestFuture.Wait(TDuration::Seconds(10)));

        auto result = requestFuture.ExtractValueSync();
        ASSERT_TRUE(result.IsSuccess());

        // Make sure the metrics configuration was set in the AlterTable request
        ASSERT_TRUE(tableService.LastAlterTableRequest.has_value());

        ASSERT_EQ(
            tableService.LastAlterTableRequest->metrics_settings_action_case(),
            Ydb::Table::AlterTableRequest::kSetMetricsSettings
        );

        ASSERT_EQ(
            tableService.LastAlterTableRequest->set_metrics_settings().metrics_level(),
            protoMetricsLevel
        );

        ASSERT_TRUE(tableService.LastAlterTableRequest->has_set_metrics_settings());
        ASSERT_TRUE(!tableService.LastAlterTableRequest->has_drop_metrics_settings());
    };

    verifyMetricsLevelFunc(
        "UNSPECIFIED",
        NTable::TMetricsSettings::EMetricsLevel::Unspecified,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_UNSPECIFIED
    );

    verifyMetricsLevelFunc(
        "DISABLED",
        NTable::TMetricsSettings::EMetricsLevel::Disabled,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_DISABLED
    );

    verifyMetricsLevelFunc(
        "DATABASE",
        NTable::TMetricsSettings::EMetricsLevel::Database,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_DATABASE
    );

    verifyMetricsLevelFunc(
        "TABLE",
        NTable::TMetricsSettings::EMetricsLevel::Table,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_TABLE
    );

    verifyMetricsLevelFunc(
        "PARTITION",
        NTable::TMetricsSettings::EMetricsLevel::Partition,
        Ydb::Table::MetricsSettings::METRICS_LEVEL_PARTITION
    );
}

TEST(KMeansTreeSettings, AutoUpdateDefaultsInAggregate) {
    const NYdb::NTable::TKMeansTreeSettings settings{
        {NYdb::NTable::TVectorIndexSettings::EMetric::CosineDistance,
         NYdb::NTable::TVectorIndexSettings::EVectorType::Float, 1024},
        10,
        3};
    EXPECT_FALSE(settings.AutoUpdate.has_value());

    Ydb::Table::KMeansTreeSettings proto;
    settings.SerializeTo(proto);
    EXPECT_FALSE(proto.has_autoupdate());
}

TEST(KMeansTreeSettings, AutoUpdateRoundTrip) {
    for (const auto autoUpdate : {std::optional<bool>(), std::make_optional(true), std::make_optional(false)}) {
        NYdb::NTable::TKMeansTreeSettings original;
        original.AutoUpdate = autoUpdate;
        Ydb::Table::KMeansTreeSettings proto;
        original.SerializeTo(proto);
        EXPECT_EQ(proto.has_autoupdate(), autoUpdate.has_value());
        if (autoUpdate.has_value()) {
            EXPECT_EQ(proto.autoupdate(), *autoUpdate);
        }
        const auto restored = NYdb::NTable::TKMeansTreeSettings::FromProto(proto);
        EXPECT_EQ(restored.AutoUpdate, autoUpdate);
    }

    Ydb::Table::KMeansTreeSettings proto;
    proto.set_autoupdate(false);
    NYdb::NTable::TKMeansTreeSettings().SerializeTo(proto);
    EXPECT_FALSE(proto.has_autoupdate());
}

TEST(TtlTierSettings, ObjectKeyPrefixRoundTrip) {
    using namespace NYdb::NTable;
    for (auto&& prefix : {std::optional<std::string>(), std::make_optional(std::string()),
                          std::make_optional(std::string("archive//2026:09/"))}) {
        const TTtlTierSettings original(TDateTypeColumnModeSettings("ts", TDuration::Days(1)),
                                        TTtlEvictToExternalStorageAction("/Root/eds", prefix));
        Ydb::Table::TtlTier proto;
        original.SerializeTo(proto);
        ASSERT_EQ(proto.evict_to_external_storage().has_object_key_prefix(), prefix.has_value());
        const auto restored = TTtlTierSettings::FromProto(proto);
        ASSERT_TRUE(restored);
        const auto& action = std::get<TTtlEvictToExternalStorageAction>(restored->GetAction());
        EXPECT_EQ(action.GetStorage(), "/Root/eds");
        EXPECT_EQ(action.GetObjectKeyPrefix(), prefix);
    }

    Ydb::Table::EvictionToExternalStorageSettings proto;
    proto.set_object_key_prefix("previous");
    TTtlEvictToExternalStorageAction("/Root/eds").SerializeTo(proto);
    EXPECT_FALSE(proto.has_object_key_prefix());
}

TEST(VectorIndexSettings, ReducedPrecisionRoundTrip) {
    using TSettings = NYdb::NTable::TVectorIndexSettings;
    for (const auto& [type, protoType, name] : {
             std::tuple{TSettings::EVectorType::Uint4, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_UINT4, "uint4"},
             std::tuple{TSettings::EVectorType::Int4, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_INT4, "int4"}}) {
        const TSettings original{TSettings::EMetric::Euclidean, type, 1536};
        Ydb::Table::VectorIndexSettings proto;
        original.SerializeTo(proto);
        EXPECT_EQ(proto.vector_type(), protoType);
        EXPECT_EQ(proto.vector_dimension(), 1536);
        EXPECT_EQ(proto.metric(), Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN);
        const auto restored = TSettings::FromProto(proto);
        EXPECT_EQ(restored.VectorType, type);
        EXPECT_EQ(restored.VectorDimension, original.VectorDimension);
        EXPECT_EQ(restored.Metric, original.Metric);
        EXPECT_EQ(ToString(type), name);

        NYdb::NTable::TKMeansTreeSettings tree{original, 8, 3};
        Ydb::Table::KMeansTreeSettings treeProto;
        tree.SerializeTo(treeProto);
        const auto restoredTree = NYdb::NTable::TKMeansTreeSettings::FromProto(treeProto);
        EXPECT_EQ(restoredTree.Settings.VectorType, type);
        EXPECT_EQ(restoredTree.Settings.VectorDimension, 1536);
        EXPECT_EQ(restoredTree.Clusters, 8);
        EXPECT_EQ(restoredTree.Levels, 3);
    }
}

TEST(VectorIndexSettings, Float8RoundTrip) {
    using TSettings = NYdb::NTable::TVectorIndexSettings;
    for (const auto& [type, protoType, name] : {
             std::tuple{TSettings::EVectorType::Float8E4M3, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E4M3, "float8_e4m3"},
             std::tuple{TSettings::EVectorType::Float8E5M2, Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT8_E5M2, "float8_e5m2"}}) {
        const TSettings original{TSettings::EMetric::Euclidean, type, 1536};
        Ydb::Table::VectorIndexSettings proto;
        original.SerializeTo(proto);
        EXPECT_EQ(proto.vector_type(), protoType);
        EXPECT_EQ(proto.vector_dimension(), 1536);
        EXPECT_EQ(proto.metric(), Ydb::Table::VectorIndexSettings::DISTANCE_EUCLIDEAN);
        const auto restored = TSettings::FromProto(proto);
        EXPECT_EQ(restored.VectorType, type);
        EXPECT_EQ(restored.VectorDimension, original.VectorDimension);
        EXPECT_EQ(restored.Metric, original.Metric);
        EXPECT_EQ(ToString(type), name);

        NYdb::NTable::TKMeansTreeSettings tree{original, 8, 3};
        Ydb::Table::KMeansTreeSettings treeProto;
        tree.SerializeTo(treeProto);
        const auto restoredTree = NYdb::NTable::TKMeansTreeSettings::FromProto(treeProto);
        EXPECT_EQ(restoredTree.Settings.VectorType, type);
        EXPECT_EQ(restoredTree.Settings.VectorDimension, 1536);
        EXPECT_EQ(restoredTree.Clusters, 8);
        EXPECT_EQ(restoredTree.Levels, 3);
    }
}

TEST(VectorIndexSettings, IndexTypeNumericCompatibility) {
    using NTable::EIndexType;
    // Index types are public API: adding HNSW must preserve existing values.
    const std::pair<EIndexType, int> existing[] = {
        {EIndexType::GlobalSync, 0},
        {EIndexType::GlobalAsync, 1},
        {EIndexType::GlobalUnique, 2},
        {EIndexType::GlobalVectorKMeansTree, 3},
        {EIndexType::GlobalFulltextPlain, 4},
        {EIndexType::GlobalFulltextRelevance, 5},
        {EIndexType::GlobalJson, 6},
        {EIndexType::LocalBloomFilter, 7},
        {EIndexType::LocalBloomNgramFilter, 8},
        {EIndexType::LocalMinMax, 9},
    };
    for (const auto& [type, value] : existing) {
        EXPECT_EQ(static_cast<int>(type), value);
    }
    EXPECT_EQ(static_cast<int>(EIndexType::GlobalHnsw), 10);
    EXPECT_EQ(static_cast<int>(EIndexType::Unknown), std::numeric_limits<int>::max());
}

TEST(VectorIndexSettings, HnswDefaultsAndAbsoluteDeltaRows) {
    Ydb::Table::VectorIndexSettings proto;
    const auto defaults = NTable::TVectorIndexSettings::FromProto(proto);
    EXPECT_EQ(defaults.MinRows, 10000u);
    EXPECT_EQ(defaults.M, 16u);
    EXPECT_EQ(defaults.EfConstruction, 200u);
    EXPECT_EQ(defaults.DeltaRows, 10000u);
    auto settings = defaults;
    settings.MinRows = 0;
    settings.M = 24;
    settings.EfConstruction = 400;
    settings.DeltaRows = 1ULL << 40;
    settings.SerializeTo(proto);
    EXPECT_TRUE(proto.has_min_rows());
    EXPECT_EQ(proto.min_rows(), 0u);
    EXPECT_EQ(proto.m(), 24u);
    EXPECT_EQ(proto.ef_construction(), 400u);
    EXPECT_EQ(proto.delta_rows(), 1ULL << 40);
    const auto restored = NTable::TVectorIndexSettings::FromProto(proto);
    EXPECT_EQ(restored.MinRows, settings.MinRows);
    EXPECT_EQ(restored.M, settings.M);
    EXPECT_EQ(restored.EfConstruction, settings.EfConstruction);
    EXPECT_EQ(restored.DeltaRows, settings.DeltaRows);
    settings.DeltaRows = 0;
    proto.Clear();
    settings.SerializeTo(proto);
    EXPECT_TRUE(proto.has_delta_rows());
    EXPECT_EQ(NTable::TVectorIndexSettings::FromProto(proto).DeltaRows, 0u);
}

TEST(VectorIndexSettings, HnswWireFieldNumbers) {
    Ydb::Table::VectorIndexSettings proto;
    // min_rows/M/ef_construction/delta_rows use tags 4/5/6/7.
    // Unknown tag 8 does not affect the supported settings.
    ASSERT_TRUE(proto.ParseFromString(std::string("\x20\x01\x28\x18\x30\xc8\x01\x38\x32\x40\x05", 11)));
    const auto settings = NTable::TVectorIndexSettings::FromProto(proto);
    EXPECT_EQ(settings.MinRows, 1u);
    EXPECT_EQ(settings.M, 24u);
    EXPECT_EQ(settings.EfConstruction, 200u);
    EXPECT_EQ(settings.DeltaRows, 50u);
    EXPECT_TRUE(proto.has_delta_rows());
}

TEST(VectorIndexSettings, HnswIndexFactoriesAndProtoRoundTrip) {
    for (const bool prefixed : {false, true}) {
        Ydb::Table::KMeansTreeSettings tree;
        tree.set_levels(1);
        tree.set_clusters(1);
        auto* vector = tree.mutable_settings();
        vector->set_metric(Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT);
        vector->set_vector_type(Ydb::Table::VectorIndexSettings::VECTOR_TYPE_FLOAT);
        vector->set_vector_dimension(200);
        vector->set_min_rows(0);
        vector->set_m(24);
        vector->set_ef_construction(300);
        vector->set_delta_rows(1ULL << 40);
        NTable::THnswIndexSettings settings;
        settings.VectorSettings = NTable::TKMeansTreeSettings::FromProto(tree);
        settings.DataColumns = {"payload"};
        settings.LevelTableSettings.Partitions = uint64_t{2};
        settings.PostingTableSettings.Partitions = uint64_t{3};
        settings.PrefixTableSettings.Partitions = uint64_t{4};
        const std::vector<std::string> indexColumns = prefixed
            ? std::vector<std::string>{"scope", "emb"}
            : std::vector<std::string>{"emb"};
        const auto factory = prefixed
            ? NTable::TIndexDescription::CreatePrefixedHnswIndex("vidx", {"scope", "emb"}, settings)
            : NTable::TIndexDescription::CreateHnswIndex("vidx", "emb", settings);
        Ydb::Table::TableIndex request;
        factory.SerializeTo(request);
        ASSERT_EQ(request.type_case(), Ydb::Table::TableIndex::kGlobalHnswIndex);
        EXPECT_EQ(request.index_columns_size(), prefixed ? 2 : 1);

        auto check = [&](const NTable::TIndexDescription& index) {
            EXPECT_EQ(index.GetIndexName(), "vidx");
            EXPECT_EQ(index.GetIndexType(), NTable::EIndexType::GlobalHnsw);
            EXPECT_EQ(index.GetIndexColumns(), indexColumns);
            EXPECT_EQ(index.GetDataColumns(), settings.DataColumns);
            Ydb::Table::TableIndex serialized;
            index.SerializeTo(serialized);
            ASSERT_EQ(serialized.type_case(), Ydb::Table::TableIndex::kGlobalHnswIndex);
            const auto& hnsw = serialized.global_hnsw_index();
            EXPECT_EQ(hnsw.level_table_settings().uniform_partitions(), 2u);
            EXPECT_EQ(hnsw.posting_table_settings().uniform_partitions(), 3u);
            EXPECT_EQ(hnsw.has_prefix_table_settings(), prefixed);
            if (prefixed) {
                EXPECT_EQ(hnsw.prefix_table_settings().uniform_partitions(), 4u);
            }
            const auto& actual = hnsw.vector_settings();
            EXPECT_EQ(actual.levels(), 1u);
            EXPECT_EQ(actual.clusters(), 1u);
            EXPECT_EQ(actual.settings().SerializeAsString(), vector->SerializeAsString());
        };
        check(factory);
        check(TProtoAccessor::FromProto(request));
        Ydb::Table::TableIndexDescription description;
        description.set_name(request.name());
        *description.mutable_index_columns() = request.index_columns();
        *description.mutable_data_columns() = request.data_columns();
        *description.mutable_global_hnsw_index() = request.global_hnsw_index();
        check(TProtoAccessor::FromProto(description));
    }
}

TEST(VectorIndexSettings, LegacyMissingIndexKindIsPreserved) {
    Ydb::Table::TableIndexDescription description;
    description.set_name("legacy_index");
    EXPECT_EQ(TProtoAccessor::FromProto(description).GetIndexType(), NTable::EIndexType::GlobalSync);
}

TEST(VectorIndexSettings, KMeansIndexKeepsLegacyWireSettings) {
    NTable::TKMeansTreeSettings settings;
    settings.Settings.Metric = NTable::TVectorIndexSettings::EMetric::InnerProduct;
    settings.Settings.VectorType = NTable::TVectorIndexSettings::EVectorType::Float;
    settings.Settings.VectorDimension = 200;
    settings.Settings.MinRows = 0;
    settings.Settings.M = 24;
    settings.Settings.EfConstruction = 300;
    settings.Settings.DeltaRows = 0;
    settings.Levels = 1;
    settings.Clusters = 2;
    const auto index = NTable::TIndexDescription::CreateVectorIndex("vidx", "emb", settings);
    Ydb::Table::TableIndex request;
    index.SerializeTo(request);
    ASSERT_EQ(request.type_case(), Ydb::Table::TableIndex::kGlobalVectorKmeansTreeIndex);
    const auto& vector = request.global_vector_kmeans_tree_index().vector_settings().settings();
    EXPECT_FALSE(vector.has_min_rows());
    EXPECT_FALSE(vector.has_m());
    EXPECT_FALSE(vector.has_ef_construction());
    EXPECT_FALSE(vector.has_delta_rows());
    EXPECT_EQ(vector.vector_dimension(), 200u);

    request.Clear();
    NTable::TIndexDescription("unconfigured", NTable::EIndexType::GlobalVectorKMeansTree, {"emb"})
        .SerializeTo(request);
    EXPECT_FALSE(request.global_vector_kmeans_tree_index().vector_settings().has_settings());
}

TEST(VectorIndexSettings, DefaultHnswSettingsClearPreviousOverrides) {
    NTable::TVectorIndexSettings settings;
    settings.MinRows = 0;
    settings.M = 24;
    settings.EfConstruction = 300;
    settings.DeltaRows = 0;
    Ydb::Table::VectorIndexSettings proto;
    settings.SerializeTo(proto);
    ASSERT_TRUE(proto.has_min_rows());
    ASSERT_TRUE(proto.has_m());
    ASSERT_TRUE(proto.has_ef_construction());
    ASSERT_TRUE(proto.has_delta_rows());

    NTable::TVectorIndexSettings().SerializeTo(proto);
    EXPECT_FALSE(proto.has_min_rows());
    EXPECT_FALSE(proto.has_m());
    EXPECT_FALSE(proto.has_ef_construction());
    EXPECT_FALSE(proto.has_delta_rows());
    const auto restored = NTable::TVectorIndexSettings::FromProto(proto);
    EXPECT_EQ(restored.MinRows, 10000u);
    EXPECT_EQ(restored.M, 16u);
    EXPECT_EQ(restored.EfConstruction, 200u);
    EXPECT_EQ(restored.DeltaRows, 10000u);
}

TEST(VectorIndexSettings, HnswIndexDefaultsHavePresence) {
    NTable::TKMeansTreeSettings settings;
    settings.Settings.Metric = NTable::TVectorIndexSettings::EMetric::InnerProduct;
    settings.Settings.VectorType = NTable::TVectorIndexSettings::EVectorType::Float;
    settings.Settings.VectorDimension = 200;
    settings.Levels = 1;
    settings.Clusters = 1;
    const auto index = NTable::TIndexDescription::CreateHnswIndex("vidx", "emb", {.VectorSettings = settings});
    Ydb::Table::TableIndex request;
    index.SerializeTo(request);
    const auto& vector = request.global_hnsw_index().vector_settings().settings();
    ASSERT_TRUE(vector.has_min_rows());
    ASSERT_TRUE(vector.has_m());
    ASSERT_TRUE(vector.has_ef_construction());
    ASSERT_TRUE(vector.has_delta_rows());
    EXPECT_EQ(vector.min_rows(), 10000u);
    EXPECT_EQ(vector.m(), 16u);
    EXPECT_EQ(vector.ef_construction(), 200u);
    EXPECT_EQ(vector.delta_rows(), 10000u);
}

TEST(VectorIndexSettings, HnswTableBuilderPreservesColumnsAndSettings) {
    NTable::TKMeansTreeSettings settings;
    settings.Settings.Metric = NTable::TVectorIndexSettings::EMetric::InnerProduct;
    settings.Settings.VectorType = NTable::TVectorIndexSettings::EVectorType::Float;
    settings.Settings.VectorDimension = 200;
    settings.Settings.MinRows = 0;
    settings.Settings.M = 24;
    settings.Settings.EfConstruction = 300;
    settings.Settings.DeltaRows = 1ULL << 40;
    settings.Levels = 1;
    settings.Clusters = 1;

    const auto table = NTable::TTableBuilder()
                           .AddHnswIndex("plain", {"emb"}, settings)
                           .AddHnswIndex("covering", {"scope", "emb"}, {"payload"}, settings)
                           .Build();
    const auto indexes = table.GetIndexDescriptions();
    ASSERT_EQ(indexes.size(), 2u);

    Ydb::Table::KMeansTreeSettings expectedSettings;
    settings.SerializeTo(expectedSettings);
    for (size_t i = 0; i < indexes.size(); ++i) {
        const std::string name = i == 0 ? "plain" : "covering";
        const std::vector<std::string> columns = i == 0
                                                     ? std::vector<std::string>{"emb"}
                                                     : std::vector<std::string>{"scope", "emb"};
        const std::vector<std::string> dataColumns = i == 0
                                                         ? std::vector<std::string>{}
                                                         : std::vector<std::string>{"payload"};
        EXPECT_EQ(indexes[i].GetIndexName(), name);
        EXPECT_EQ(indexes[i].GetIndexType(), NTable::EIndexType::GlobalHnsw);
        EXPECT_EQ(indexes[i].GetIndexColumns(), columns);
        EXPECT_EQ(indexes[i].GetDataColumns(), dataColumns);

        Ydb::Table::TableIndex request;
        indexes[i].SerializeTo(request);
        EXPECT_EQ(request.name(), name);
        EXPECT_EQ(std::vector<std::string>(request.index_columns().begin(), request.index_columns().end()), columns);
        EXPECT_EQ(std::vector<std::string>(request.data_columns().begin(), request.data_columns().end()), dataColumns);
        ASSERT_EQ(request.type_case(), Ydb::Table::TableIndex::kGlobalHnswIndex);
        EXPECT_EQ(request.global_hnsw_index().vector_settings().SerializeAsString(), expectedSettings.SerializeAsString());
    }
}

TEST(VectorIndexSettings, HnswDiagnosticOutputIncludesSettings) {
    NTable::TKMeansTreeSettings settings;
    settings.Settings.Metric = NTable::TVectorIndexSettings::EMetric::InnerProduct;
    settings.Settings.VectorType = NTable::TVectorIndexSettings::EVectorType::Float;
    settings.Settings.VectorDimension = 200;
    settings.Settings.MinRows = 0;
    settings.Settings.M = 24;
    settings.Settings.EfConstruction = 300;
    settings.Settings.DeltaRows = 1ULL << 40;

    const TString expected = "{ similarity: inner_product, vector_type: float, vector_dimension: 200, "
                             "min_rows: 0, M: 24, ef_construction: 300, delta_rows: 1099511627776 }";
    EXPECT_EQ(ToString(settings.Settings), expected);
    const auto index = NTable::TIndexDescription::CreateHnswIndex("vidx", "emb", {.VectorSettings = settings});
    const auto output = index.ToString();
    EXPECT_NE(output.find("vector_settings: { settings: " + std::string(expected)), std::string::npos);

    const NTable::TIndexDescription unconfigured("vidx", NTable::EIndexType::GlobalHnsw, {"emb"});
    EXPECT_EQ(unconfigured.ToString().find("vector_settings:"), std::string::npos);
}

TEST(TTableDescription, LiteralDefaultRoundTrip) {
    using namespace NYdb::NTable;

    Ydb::Table::DescribeTableResult desc;

    auto* literalColumn = desc.add_columns();
    literalColumn->set_name("v");
    literalColumn->mutable_type()->set_type_id(Ydb::Type::UINT64);
    literalColumn->mutable_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT64);
    literalColumn->mutable_from_literal()->mutable_value()->set_uint64_value(7);

    auto* plainColumn = desc.add_columns();
    plainColumn->set_name("without_default");
    plainColumn->mutable_type()->set_type_id(Ydb::Type::UINT64);

    TTableDescription table(std::move(desc), TDescribeTableSettings());

    Ydb::Table::CreateTableRequest create;
    table.SerializeTo(create);

    ASSERT_EQ(create.columns_size(), 2);
    EXPECT_EQ(create.columns(0).default_value_case(), Ydb::Table::ColumnMeta::kFromLiteral);
    EXPECT_EQ(create.columns(0).from_literal().type().type_id(), Ydb::Type::UINT64);
    EXPECT_EQ(create.columns(0).from_literal().value().uint64_value(), 7u);
    EXPECT_EQ(create.columns(1).default_value_case(), Ydb::Table::ColumnMeta::DEFAULT_VALUE_NOT_SET);
}

TEST(TTableDescription, LiteralDefaultCreateRequestRoundTrip) {
    Ydb::Table::CreateTableRequest original;

    auto* literalColumn = original.add_columns();
    literalColumn->set_name("v");
    literalColumn->mutable_type()->set_type_id(Ydb::Type::UINT64);
    literalColumn->mutable_from_literal()->mutable_type()->set_type_id(Ydb::Type::UINT64);
    literalColumn->mutable_from_literal()->mutable_value()->set_uint64_value(7);

    auto* plainColumn = original.add_columns();
    plainColumn->set_name("without_default");
    plainColumn->mutable_type()->set_type_id(Ydb::Type::UINT64);

    auto table = TProtoAccessor::FromProto(original);

    Ydb::Table::CreateTableRequest copy;
    table.SerializeTo(copy);

    ASSERT_EQ(copy.columns_size(), 2);
    EXPECT_EQ(copy.columns(0).default_value_case(), Ydb::Table::ColumnMeta::kFromLiteral);
    EXPECT_EQ(copy.columns(0).from_literal().type().type_id(), Ydb::Type::UINT64);
    EXPECT_EQ(copy.columns(0).from_literal().value().uint64_value(), 7u);
    EXPECT_EQ(copy.columns(1).default_value_case(), Ydb::Table::ColumnMeta::DEFAULT_VALUE_NOT_SET);
}

TEST(TTableDescription, SequenceDescriptionRoundTrip) {
    using namespace NYdb::NTable;

    Ydb::Table::DescribeTableResult desc;

    auto* column = desc.add_columns();
    column->set_name("__ydb_row_id");
    column->mutable_type()->set_type_id(Ydb::Type::UINT64);
    column->set_not_null(true);

    auto* source = column->mutable_from_sequence();
    source->set_name("_seq___ydb_row_id");
    source->set_min_value(1);
    source->set_max_value(std::numeric_limits<i64>::max());
    source->set_start_value(1);
    source->set_cache(100);
    source->set_increment(5);
    source->set_cycle(true);
    source->mutable_data_type()->set_type_id(Ydb::Type::UINT64);
    source->mutable_set_val()->set_next_value(42);
    source->mutable_set_val()->set_next_used(true);

    desc.add_primary_key("__ydb_row_id");

    TTableDescription table(std::move(desc), TDescribeTableSettings());

    Ydb::Table::CreateTableRequest create;
    table.SerializeTo(create);

    ASSERT_EQ(create.columns_size(), 1);
    const auto& result = create.columns(0).from_sequence();

    EXPECT_EQ(result.name(), "_seq___ydb_row_id");
    ASSERT_TRUE(result.has_min_value());
    EXPECT_EQ(result.min_value(), 1);
    ASSERT_TRUE(result.has_max_value());
    EXPECT_EQ(result.max_value(), std::numeric_limits<i64>::max());
    ASSERT_TRUE(result.has_start_value());
    EXPECT_EQ(result.start_value(), 1);
    ASSERT_TRUE(result.has_cache());
    EXPECT_EQ(result.cache(), 100u);
    ASSERT_TRUE(result.has_increment());
    EXPECT_EQ(result.increment(), 5);
    ASSERT_TRUE(result.has_cycle());
    EXPECT_TRUE(result.cycle());
    ASSERT_TRUE(result.has_data_type());
    EXPECT_EQ(result.data_type().type_id(), Ydb::Type::UINT64);
    ASSERT_TRUE(result.has_set_val());
    EXPECT_EQ(result.set_val().next_value(), 42);
    EXPECT_TRUE(result.set_val().next_used());
}
