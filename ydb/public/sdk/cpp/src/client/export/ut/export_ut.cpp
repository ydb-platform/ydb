#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/export/export.h>
#include <ydb/public/api/grpc/ydb_export_v1.grpc.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>

#include <memory>
#include <optional>
#include <string>

namespace NYdb::inline Dev::NExport {
    namespace {

        // Returns the request settings as the operation metadata
        class TExportService: public Ydb::Export::V1::ExportService::Service {
        public:
            grpc::Status ExportToS3(grpc::ServerContext*, const Ydb::Export::ExportToS3Request* request,
                                    Ydb::Export::ExportToS3Response* response) override {
                RequestRegion = request->settings().region();

                Ydb::Export::ExportToS3Metadata metadata;
                *metadata.mutable_settings() = request->settings();

                auto& operation = *response->mutable_operation();
                operation.set_ready(true);
                operation.set_status(Ydb::StatusIds::SUCCESS);
                operation.mutable_metadata()->PackFrom(metadata);
                return grpc::Status::OK;
            }

            std::string RequestRegion;
        };

        class TExportClientTest: public testing::Test {
        protected:
            void SetUp() override {
                int port = 0;
                grpc::ServerBuilder builder;
                builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
                builder.RegisterService(&Service_);
                Server_ = builder.BuildAndStart();
                ASSERT_TRUE(Server_);
                TDriverConfig config;
                config.SetEndpoint("127.0.0.1:" + std::to_string(port)).SetDatabase("/local");
                config.SetDiscoveryMode(EDiscoveryMode::Off);
                Driver_ = std::make_unique<TDriver>(config);
                Client_ = std::make_unique<TExportClient>(*Driver_);
            }

            void TearDown() override {
                Client_.reset();
                Driver_.reset();
                if (Server_) {
                    Server_->Shutdown();
                    Server_->Wait();
                }
            }

            void CheckRegion(const std::optional<std::string>& region) {
                TExportToS3Settings settings;
                settings.Endpoint("localhost").Bucket("bucket").AccessKey("access").SecretKey("secret");
                if (region) {
                    settings.Region(*region);
                }

                auto future = Client_->ExportToS3(settings);
                ASSERT_TRUE(future.Wait(TDuration::Seconds(10)));
                const auto response = future.ExtractValueSync();
                ASSERT_TRUE(response.Status().IsSuccess()) << response.Status().GetIssues().ToString();
                EXPECT_EQ(Service_.RequestRegion, region.value_or(""));
                EXPECT_EQ(response.Metadata().Settings.Region_, region);
            }

            TExportService Service_;
            std::unique_ptr<grpc::Server> Server_;
            std::unique_ptr<TDriver> Driver_;
            std::unique_ptr<TExportClient> Client_;
        };

        TEST_F(TExportClientTest, S3RegionIsSentAndParsed) {
            CheckRegion("ru-central1");
        }

        TEST_F(TExportClientTest, UnsetS3RegionStaysUnset) {
            CheckRegion(std::nullopt);
        }

    } // namespace
} // namespace NYdb::inline Dev::NExport
