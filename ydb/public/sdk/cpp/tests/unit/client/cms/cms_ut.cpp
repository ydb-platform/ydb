#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>
#include <grpcpp/security/server_credentials.h>

#include <atomic>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace {

    bool HasAuthToken(grpc::ServerContext* context, const std::string& expected) {
        const auto& metadata = context->client_metadata();
        const auto token = metadata.find("x-ydb-auth-ticket");
        return token != metadata.end() && std::string(token->second.data(), token->second.length()) == expected;
    }

    struct TReply {
        Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;
        bool HasOperationId = true;
        bool Pending = false;
        bool TransportFailure = false;
    };

    class TCmsService: public Ydb::Cms::V1::CmsService::Service {
    public:
        const TReply Reply;
        const std::string RequiredToken;
        std::atomic<ui32> Requests = 0;
        std::atomic<ui32> UnauthorizedRequests = 0;
        std::atomic<bool> HasDataReadOnly = false;
        std::atomic<bool> DataReadOnly = false;
        std::atomic<int> OperationMode = Ydb::Operations::OperationParams::OPERATION_MODE_UNSPECIFIED;
        std::atomic<i64> OperationTimeoutSeconds = 0;

        explicit TCmsService(TReply reply, std::string requiredToken = {})
            : Reply(reply)
            , RequiredToken(std::move(requiredToken))
        {
        }

        grpc::Status AlterDatabase(grpc::ServerContext* context, const Ydb::Cms::AlterDatabaseRequest* request,
                                   Ydb::Cms::AlterDatabaseResponse* response) override {
            ++Requests;
            if (!RequiredToken.empty() && !HasAuthToken(context, RequiredToken)) {
                ++UnauthorizedRequests;
                auto* operation = response->mutable_operation();
                operation->set_ready(true);
                operation->set_status(Ydb::StatusIds::UNAUTHORIZED);
                return grpc::Status::OK;
            }
            HasDataReadOnly = request->has_data_read_only();
            DataReadOnly = request->data_read_only();
            OperationMode = request->operation_params().operation_mode();
            OperationTimeoutSeconds = request->operation_params().operation_timeout().seconds();
            if (Reply.TransportFailure) {
                return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Injected transport failure");
            }
            auto* operation = response->mutable_operation();
            operation->set_ready(!Reply.Pending);
            operation->set_status(Reply.Status);
            if (Reply.HasOperationId) {
                operation->set_id("read-only-operation");
            }
            if (Reply.Status != Ydb::StatusIds::SUCCESS) {
                operation->add_issues()->set_message("Injected server error");
            }
            return grpc::Status::OK;
        }
    };

    class TOperationService: public Ydb::Operation::V1::OperationService::Service {
    public:
        const std::string RequiredToken;
        std::atomic<ui32> Polls = 0;
        std::atomic<ui32> UnauthorizedRequests = 0;
        std::atomic<ui32> Cancellations = 0;
        std::atomic<bool> Ready = true;

        explicit TOperationService(std::string requiredToken = {})
            : RequiredToken(std::move(requiredToken))
        {
        }

        grpc::Status GetOperation(grpc::ServerContext* context, const Ydb::Operations::GetOperationRequest* request,
                                  Ydb::Operations::GetOperationResponse* response) override {
            ++Polls;
            auto* operation = response->mutable_operation();
            operation->set_id(request->id());
            if (!RequiredToken.empty() && !HasAuthToken(context, RequiredToken)) {
                ++UnauthorizedRequests;
                operation->set_ready(true);
                operation->set_status(Ydb::StatusIds::UNAUTHORIZED);
                return grpc::Status::OK;
            }
            operation->set_ready(Ready.load());
            if (operation->ready()) {
                operation->set_status(Ydb::StatusIds::SUCCESS);
            }
            return grpc::Status::OK;
        }

        grpc::Status CancelOperation(grpc::ServerContext*, const Ydb::Operations::CancelOperationRequest*,
                                     Ydb::Operations::CancelOperationResponse* response) override {
            ++Cancellations;
            response->set_status(Ydb::StatusIds::SUCCESS);
            return grpc::Status::OK;
        }
    };

    class TServer {
    public:
        TCmsService Cms;
        TOperationService Operations;
        std::string Endpoint;
        std::unique_ptr<grpc::Server> Server;

        explicit TServer(TReply reply = {}, std::string requiredToken = {})
            : Cms(reply, requiredToken)
            , Operations(std::move(requiredToken))
        {
            grpc::ServerBuilder builder;
            int port = 0;
            builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
            builder.RegisterService(&Cms);
            builder.RegisterService(&Operations);
            Server = builder.BuildAndStart();
            UNIT_ASSERT(Server);
            UNIT_ASSERT(port > 0);
            Endpoint = "127.0.0.1:" + std::to_string(port);
        }

        ~TServer() {
            Server->Shutdown();
        }

        NYdb::TStatus Alter(NYdb::NCms::TAlterDatabaseSettings settings, const std::string& authToken = {}) {
            NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(Endpoint).SetDatabase("/Root").SetAuthToken(authToken));
            NYdb::NCms::TCmsClient client(driver, NYdb::TCommonClientSettings().DiscoveryMode(NYdb::EDiscoveryMode::Off));
            auto result = client.AlterDatabase("/Root/Database", settings.ClientTimeout(TDuration::Seconds(10)));
            UNIT_ASSERT_C(result.Wait(TDuration::Seconds(15)), "AlterDatabase future did not complete");
            return result.GetValueSync();
        }
    };

} // anonymous namespace

Y_UNIT_TEST_SUITE(CmsDataReadOnlyClient) {
    Y_UNIT_TEST(SerializationPreservesOptionalFalseCopyAndReset) {
        Ydb::Cms::AlterDatabaseRequest request;
        NYdb::NCms::TAlterDatabaseSettings settings;
        settings.SerializeTo(request);
        UNIT_ASSERT(!request.has_data_read_only());
        for (const bool readOnly : {false, true}) {
            settings.DataReadOnly(readOnly);
            const auto copy = settings;
            request.Clear();
            copy.SerializeTo(request);
            UNIT_ASSERT(request.has_data_read_only());
            UNIT_ASSERT_VALUES_EQUAL(request.data_read_only(), readOnly);
        }
        settings.DataReadOnly(std::nullopt);
        request.Clear();
        settings.SerializeTo(request);
        UNIT_ASSERT(!request.has_data_read_only());
    }

    Y_UNIT_TEST(LegacyServerCannotAcknowledgeReadOnlyOrReadWrite) {
        for (const bool readOnly : {false, true}) {
            TServer server({.HasOperationId = false});
            const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(readOnly));
            UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::UNSUPPORTED);
            UNIT_ASSERT(server.Cms.HasDataReadOnly);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.DataReadOnly.load(), readOnly);
            UNIT_ASSERT(result.GetIssues().ToString().find("data_read_only") != std::string::npos);
        }
    }

    Y_UNIT_TEST(LegacyAlterWithoutDataReadOnlyStillSucceeds) {
        TServer server({.HasOperationId = false});
        const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().AlterAttributes({{"test", "value"}}));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(server.Cms.Requests.load(), 1);
        UNIT_ASSERT(!server.Cms.HasDataReadOnly);
        UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationMode.load(), static_cast<int>(Ydb::Operations::OperationParams::OPERATION_MODE_UNSPECIFIED));
    }

    Y_UNIT_TEST(ReadOnlyAndReadWriteWithOperationIdSucceed) {
        for (const bool readOnly : {false, true}) {
            TServer server;
            const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(readOnly));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(server.Cms.HasDataReadOnly);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.DataReadOnly.load(), readOnly);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationMode.load(), static_cast<int>(Ydb::Operations::OperationParams::SYNC));
        }
    }

    Y_UNIT_TEST(OperationTimeoutIsForwardedInSyncMode) {
        for (const bool readOnly : {false, true}) {
            TServer server;
            const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(readOnly).OperationTimeout(TDuration::Seconds(1)));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationMode.load(), static_cast<int>(Ydb::Operations::OperationParams::SYNC));
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationTimeoutSeconds.load(), 1);
        }
    }

    Y_UNIT_TEST(AsyncOperationIsPolledUntilCompletion) {
        TServer server({.Pending = true});
        const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(true));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT(server.Operations.Polls > 0);
    }

    Y_UNIT_TEST(ServerErrorWithoutOperationIdIsPreserved) {
        TServer server({.Status = Ydb::StatusIds::UNAUTHORIZED, .HasOperationId = false});
        const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(true));
        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::UNAUTHORIZED);
        UNIT_ASSERT(result.GetIssues().ToString().find("Injected server error") != std::string::npos);
    }

    Y_UNIT_TEST(TransportFailureCompletesFuture) {
        TServer server({.TransportFailure = true});
        const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(true));
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT(result.IsTransportError());
    }

    Y_UNIT_TEST(DataReadOnlyWithAttributesIsRejectedBeforeRpc) {
        for (const bool readOnly : {false, true}) {
            // An empty attribute value requests removal, so it also conflicts.
            for (const auto* value : {"value", ""}) {
                TServer server({.HasOperationId = false});
                const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings()
                    .DataReadOnly(readOnly).AlterAttributes({{"test", value}}));
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::BAD_REQUEST);
                UNIT_ASSERT(result.GetIssues().ToString().find("data_read_only cannot be combined") != std::string::npos);
                UNIT_ASSERT_VALUES_EQUAL(server.Cms.Requests.load(), 0);
                UNIT_ASSERT_VALUES_EQUAL(server.Operations.Polls.load(), 0);
            }
        }
    }

    Y_UNIT_TEST(UnsupportedDataReadOnlyOperationParametersAreRejectedBeforeRpc) {
        for (const bool readOnly : {false, true}) {
            for (const bool cancel : {false, true}) {
                TServer server;
                NYdb::NCms::TAlterDatabaseSettings settings;
                settings.DataReadOnly(readOnly);
                if (cancel) {
                    settings.CancelAfter(TDuration::Seconds(1));
                } else {
                    settings.ForgetAfter(TDuration::Seconds(1));
                }
                const auto result = server.Alter(settings);
                UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::UNSUPPORTED);
                UNIT_ASSERT(result.GetIssues().ToString().find("cancel_after and forget_after") != std::string::npos);
                UNIT_ASSERT_VALUES_EQUAL(server.Cms.Requests.load(), 0);
                UNIT_ASSERT_VALUES_EQUAL(server.Operations.Polls.load(), 0);
            }
        }
    }

    Y_UNIT_TEST(EmptyAttributesDoNotConflictWithDataReadOnly) {
        for (const bool readOnly : {false, true}) {
            TServer server;
            const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings()
                .DataReadOnly(readOnly).AlterAttributes({}));
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.Requests.load(), 1);
            UNIT_ASSERT(server.Cms.HasDataReadOnly);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.DataReadOnly.load(), readOnly);
        }
    }

    Y_UNIT_TEST(OperationTimeoutBoundsPollingWithoutClientTimeout) {
        for (const bool readOnly : {false, true}) {
            TServer server({.Pending = true});
            server.Operations.Ready = false;
            NYdb::TDriver driver(NYdb::TDriverConfig().SetEndpoint(server.Endpoint).SetDatabase("/Root"));
            NYdb::NCms::TCmsClient client(driver, NYdb::TCommonClientSettings().DiscoveryMode(NYdb::EDiscoveryMode::Off));
            // Do not use TServer::Alter: its ClientTimeout would mask the bug.
            const auto result = client.AlterDatabase("/Root/Database",
                NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(readOnly).OperationTimeout(TDuration::Seconds(1)));
            const bool completed = result.Wait(TDuration::Seconds(5));
            // Stop pending polls before asserting so a regression cannot leave
            // an unbounded request running during test teardown.
            driver.Stop(true);
            UNIT_ASSERT_C(completed, "OperationTimeout did not bound polling of the pending read-only operation");
            const auto status = result.GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), NYdb::EStatus::CLIENT_DEADLINE_EXCEEDED,
                status.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.Requests.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationMode.load(), static_cast<int>(Ydb::Operations::OperationParams::SYNC));
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationTimeoutSeconds.load(), 1);
            UNIT_ASSERT(server.Operations.Polls.load() > 0);
            UNIT_ASSERT(!server.Operations.Ready.load());
            UNIT_ASSERT_VALUES_EQUAL(server.Operations.Cancellations.load(), 0);
        }
    }

    Y_UNIT_TEST(DeferredPollingPreservesAuthenticationToken) {
        for (const bool readOnly : {false, true}) {
            const std::string token = "cms-read-only-admin-token";
            // Return pending even for SYNC so that the SDK must poll GetOperation.
            // Both services reject a missing or incorrect credential.
            TServer server({.Pending = true}, token);
            const auto result = server.Alter(NYdb::NCms::TAlterDatabaseSettings().DataReadOnly(readOnly), token);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.Requests.load(), 1);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.OperationMode.load(), static_cast<int>(Ydb::Operations::OperationParams::SYNC));
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.DataReadOnly.load(), readOnly);
            UNIT_ASSERT(server.Operations.Polls.load() > 0);
            UNIT_ASSERT_VALUES_EQUAL(server.Cms.UnauthorizedRequests.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(server.Operations.UnauthorizedRequests.load(), 0);
            UNIT_ASSERT_VALUES_EQUAL(server.Operations.Cancellations.load(), 0);
        }
    }
} // Y_UNIT_TEST_SUITE(CmsDataReadOnlyClient)
