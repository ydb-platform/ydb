#include "ydb_common_ut.h"
#include "ydb_discovery_ut.h"
#include <ydb/library/testlib/helpers.h>

#include <ydb/services/keyvalue/grpc_service_v1.h>

#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_keyvalue_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_scheme_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_table_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_topic_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>

#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>

#include <array>
#include <chrono>
#include <memory>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <utility>

namespace NKikimr::NGRpcService {
    namespace {

        using TDiscovery = Ydb::Discovery::V1::DiscoveryService::Stub;
        using TKeyValue = Ydb::KeyValue::V1::KeyValueService::Stub;
        using TScheme = Ydb::Scheme::V1::SchemeService::Stub;
        using TTable = Ydb::Table::V1::TableService::Stub;
        using TTopic = Ydb::Topic::V1::TopicService::Stub;

        void AddRule(NKikimrConfig::TAppConfig& config, const char* src, const char* dst) {
            auto* rule = config.MutableResourcePathPrefixMapping()->AddRules();
            rule->SetSrc(src);
            rule->SetDst(dst);
        }

        NKikimrConfig::TAppConfig MakeConfig(bool useSimpleProxy = false, bool enablePathAliasing = true, bool nestedAliasParent = false, bool enableRelativePaths = false) {
            NKikimrConfig::TAppConfig config;
            config.MutableGRpcConfig()->SetSkipSchemeCheck(useSimpleProxy);
            config.MutableFeatureFlags()->SetEnableRelativePaths(enableRelativePaths);
            if (!enablePathAliasing) {
                return config;
            }
            AddRule(config, "/alias", "/Root/kfront");
            AddRule(config, "/discovery-alias", "/Root/kfront");
            AddRule(config, "/discovery-boundary", "/Root/k");
            AddRule(config, "/volume-alias", "/Root/kfront/Volume");
            AddRule(config, "/volume-inspect", "/Root/kfront/Volume");
            if (nestedAliasParent) {
                AddRule(config, "/Root/virtual", "/Root/kfront");
            } else {
                AddRule(config, "/virtual/", "/Root");
            }
            return config;
        }

        template <class TStub, class TRequest, class TResponse>
        TResponse Call(TStub& stub,
                       grpc::Status (TStub::*method)(grpc::ClientContext*, const TRequest&, TResponse*),
                       TRequest request, TStringBuf database,
                       bool addDatabaseHeader = true, bool addAuthTicket = true)
        {
            grpc::ClientContext context;
            if (addDatabaseHeader) {
                context.AddMetadata("x-ydb-database", std::string(database.data(), database.size()));
            }
            if (addAuthTicket) {
                context.AddMetadata("x-ydb-auth-ticket", "root@builtin");
            }
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            if constexpr (requires { request.mutable_operation_params(); }) {
                request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
            }
            TResponse response;
            const auto status = (stub.*method)(&context, request, &response);
            UNIT_ASSERT_C(status.ok(), status.error_message());
            return response;
        }

        template <class TResponse>
        Ydb::StatusIds::StatusCode Status(const TResponse& response) {
            if constexpr (requires { response.operation(); }) {
                UNIT_ASSERT_C(response.operation().ready(), response.DebugString());
                return response.operation().status();
            } else {
                return response.status();
            }
        }

        template <class TResponse>
        void Success(const TResponse& response) {
            UNIT_ASSERT_VALUES_EQUAL_C(Status(response), Ydb::StatusIds::SUCCESS, response.DebugString());
        }

        template <class TResult, class TResponse>
        TResult Result(const TResponse& response) {
            Success(response);
            TResult result;
            UNIT_ASSERT_C(response.operation().result().UnpackTo(&result), response.DebugString());
            return result;
        }

        struct TFixture {
            NYdb::TKikimrWithGrpcAndRootSchema Server;
            std::shared_ptr<grpc::Channel> Channel;

            explicit TFixture(bool useSimpleProxy = false, bool enablePathAliasing = true, bool createTenant = true, bool nestedAliasParent = false, bool enableRelativePaths = false)
                : Server(MakeConfig(useSimpleProxy, enablePathAliasing, nestedAliasParent, enableRelativePaths), {}, {}, false, nullptr, [](Tests::TServerSettings& settings) {
                    settings.StoragePoolTypes.clear();
                    settings.AddStoragePool("hdd");
                    settings.StoragePoolTypes.at("hdd").SetStoragePoolId(0);
                    settings.RegisterGrpcService<TKeyValueGRpcServiceV1>("keyvalue");
                })
                , Channel(grpc::CreateChannel(TStringBuilder() << "localhost:" << Server.GetPort(), grpc::InsecureChannelCredentials()))
            {
                if (createTenant) {
                    Ydb::Cms::CreateDatabaseRequest request;
                    request.set_path("/Root/kfront");
                    auto* storage = request.mutable_resources()->add_storage_units();
                    storage->set_unit_kind("hdd");
                    storage->set_count(1);
                    Server.Tenants_->CreateTenant(std::move(request));
                    for (const auto node : Server.Tenants_->List("/Root/kfront")) {
                        Server.GetServer().EnableGRpc(Server.GetPortManager().GetPort(), node, "/Root/kfront");
                    }
                }
            }
        };

        std::set<std::tuple<TString, ui32, ui32>> EndpointIdentities(
            const Ydb::Discovery::ListEndpointsResult& result)
        {
            std::set<std::tuple<TString, ui32, ui32>> endpoints;
            for (const auto& endpoint : result.endpoints()) {
                endpoints.emplace(endpoint.address(), endpoint.port(), endpoint.node_id());
            }
            return endpoints;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(YdbPathAliasingIngress) {
        Y_UNIT_TEST(SchemeResponsesUseRequestedNames) {
            TFixture fixture;
            auto stub = Ydb::Scheme::V1::SchemeService::NewStub(fixture.Channel);

            Ydb::Scheme::DescribePathRequest describe;
            describe.set_path("/alias");
            const auto described = Result<Ydb::Scheme::DescribePathResult>(
                Call(*stub, &TScheme::DescribePath, describe, "/alias"));
            UNIT_ASSERT_VALUES_EQUAL(described.self().name(), "alias");

            Ydb::Scheme::ListDirectoryRequest list;
            list.set_path("/alias");
            const auto listed = Result<Ydb::Scheme::ListDirectoryResult>(
                Call(*stub, &TScheme::ListDirectory, list, "/alias"));
            UNIT_ASSERT_VALUES_EQUAL(listed.self().name(), "alias");

            list.set_path("/");
            const auto virtualRoot = Result<Ydb::Scheme::ListDirectoryResult>(
                Call(*stub, &TScheme::ListDirectory, list, "/virtual"));
            std::set<std::string> virtualChildren;
            for (const auto& child : virtualRoot.children()) {
                virtualChildren.insert(child.name());
            }
            UNIT_ASSERT(virtualChildren.contains("virtual"));
            UNIT_ASSERT(!virtualChildren.contains("Root"));

            const auto physicalRoot = Result<Ydb::Scheme::ListDirectoryResult>(
                Call(*stub, &TScheme::ListDirectory, list, "/Root"));
            std::set<std::string> physicalChildren;
            for (const auto& child : physicalRoot.children()) {
                physicalChildren.insert(child.name());
            }
            UNIT_ASSERT(physicalChildren.contains("Root"));
            UNIT_ASSERT(!physicalChildren.contains("virtual"));
        }

        Y_UNIT_TEST_TWIN(ListDirectoryRenamesChildForTrailingSlashParent, enableRelativePaths) {
            TFixture fixture(/*useSimpleProxy=*/false, /*enablePathAliasing=*/true, /*createTenant=*/false, /*nestedAliasParent=*/true, enableRelativePaths);
            auto stub = Ydb::Scheme::V1::SchemeService::NewStub(fixture.Channel);

            Ydb::Scheme::MakeDirectoryRequest make;
            // Create the physical child through a different alias than the one under test.
            make.set_path("/alias");
            Success(Call(*stub, &TScheme::MakeDirectory, make, "/Root"));

            Ydb::Scheme::ListDirectoryRequest list;
            list.set_path("/Root/");
            const auto result = Result<Ydb::Scheme::ListDirectoryResult>(
                Call(*stub, &TScheme::ListDirectory, list, enableRelativePaths ? "virtual" : "/Root/virtual"));

            std::set<std::string> children;
            for (const auto& child : result.children()) {
                children.insert(child.name());
            }
            UNIT_ASSERT(children.contains("virtual"));
            UNIT_ASSERT(!children.contains("kfront"));
        }

        Y_UNIT_TEST_TWIN(DeferredDatabaseOnlyRequestRewritesTheHeaderOnce, enableRelativePaths) {
            TFixture fixture(false, true, true, /*nestedAliasParent=*/enableRelativePaths, enableRelativePaths);
            const TString database = enableRelativePaths ? "virtual" : "/alias";
            auto stub = Ydb::Table::V1::TableService::NewStub(fixture.Channel);

            // The first request for this tenant is deferred while its database info
            // is fetched, then re-enters ingress.
            const auto session = Result<Ydb::Table::CreateSessionResult>(
                Call(*stub, &TTable::CreateSession, Ydb::Table::CreateSessionRequest{}, database + "/"));
            UNIT_ASSERT(!session.session_id().empty());

            Ydb::Table::KeepAliveRequest keepAlive;
            keepAlive.set_session_id(session.session_id());
            Success(Call(*stub, &TTable::KeepAlive, keepAlive, database));

            Ydb::Table::DeleteSessionRequest close;
            close.set_session_id(session.session_id());
            Success(Call(*stub, &TTable::DeleteSession, close, database));
        }

        Y_UNIT_TEST_TWIN(SimpleProxyInitializesDatabaseNormalization, enableRelativePaths) {
            TFixture fixture(true, true, true, /*nestedAliasParent=*/enableRelativePaths, enableRelativePaths);
            const TString database = enableRelativePaths ? "virtual" : "/alias";
            auto stub = Ydb::Table::V1::TableService::NewStub(fixture.Channel);

            const auto session = Result<Ydb::Table::CreateSessionResult>(
                Call(*stub, &TTable::CreateSession, Ydb::Table::CreateSessionRequest{}, database));
            UNIT_ASSERT(!session.session_id().empty());

            Ydb::Table::ExecuteSchemeQueryRequest query;
            query.set_session_id(session.session_id());
            query.set_yql_text("CREATE TABLE `database_resolution` (Key Uint64, PRIMARY KEY (Key));");
            Success(Call(*stub, &TTable::ExecuteSchemeQuery, query, database));

            Ydb::Table::DeleteSessionRequest close;
            close.set_session_id(session.session_id());
            Success(Call(*stub, &TTable::DeleteSession, close, database));
        }

        Y_UNIT_TEST(DiscoveryKeepsHeaderAndBodySeparate) {
            TFixture fixture;
            auto stub = Ydb::Discovery::V1::DiscoveryService::NewStub(fixture.Channel);

            auto list = [&](TStringBuf header, TStringBuf body) {
                Ydb::Discovery::ListEndpointsRequest request;
                request.set_database(std::string(body.data(), body.size()));
                return Result<Ydb::Discovery::ListEndpointsResult>(
                    Call(*stub, &TDiscovery::ListEndpoints, request, header));
            };

            const auto expected = EndpointIdentities(NYdb::WaitForTenantDiscovery(*stub, "/Root/kfront"));
            UNIT_ASSERT(EndpointIdentities(list("/alias", "/discovery-alias")) == expected);
            UNIT_ASSERT(EndpointIdentities(list("/virtual/kfront", "/virtual/kfront")) == expected);
            UNIT_ASSERT(EndpointIdentities(list("/alias", "/alias")) == expected);
            UNIT_ASSERT(EndpointIdentities(list("/alias/", "/discovery-alias/")) == expected);

            Ydb::Discovery::ListEndpointsRequest missing;
            missing.set_database("/Root/missing");
            UNIT_ASSERT_VALUES_EQUAL(
                Status(Call(*stub, &TDiscovery::ListEndpoints, missing, "/alias")), Ydb::StatusIds::NOT_FOUND);
            UNIT_ASSERT(EndpointIdentities(list("/discovery-alias", "/alias")) == expected);

            // A byte-prefix-only match would incorrectly resolve this to the existing tenant.
            missing.set_database("/discovery-boundaryfront");
            UNIT_ASSERT(Status(Call(*stub, &TDiscovery::ListEndpoints, missing, "/alias")) != Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(UnmatchedInputsPreserveDisabledIngressBehavior) {
            auto observe = [](bool enablePathAliasing) {
                TFixture fixture(false, enablePathAliasing);
                auto discovery = Ydb::Discovery::V1::DiscoveryService::NewStub(fixture.Channel);
                auto keyValue = Ydb::KeyValue::V1::KeyValueService::NewStub(fixture.Channel);

                auto discoveryStatus = [&](bool addDatabaseHeader, bool addAuthTicket) {
                    Ydb::Discovery::ListEndpointsRequest request;
                    request.set_database("/Root");
                    return Status(Call(*discovery, &TDiscovery::ListEndpoints, request, "",
                        addDatabaseHeader, addAuthTicket));
                };

                Ydb::KeyValue::CreateVolumeRequest relative;
                relative.set_path("relative-volume");
                relative.set_partition_count(1);
                for (ui32 index = 0; index < 3; ++index) {
                    relative.mutable_storage_config()->add_channel()->set_media("hdd");
                }

                auto slashless = relative;
                slashless.set_path("Root/legacy-volume");

                return std::array{
                    discoveryStatus(false, false),
                    discoveryStatus(true, false),
                    discoveryStatus(false, true),
                    discoveryStatus(true, true),
                    Status(Call(*keyValue, &TKeyValue::CreateVolume, relative, "/Root")),
                    Status(Call(*keyValue, &TKeyValue::CreateVolume, slashless, "/Root")),
                };
            };

            const auto disabled = observe(false);
            const auto unmatched = observe(true);
            UNIT_ASSERT(disabled == unmatched);
            UNIT_ASSERT_VALUES_EQUAL(disabled[0], Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(disabled[1], Ydb::StatusIds::SUCCESS);
            UNIT_ASSERT_VALUES_EQUAL(disabled[2], Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(disabled[3], Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(disabled[4], Ydb::StatusIds::BAD_REQUEST);
            UNIT_ASSERT_VALUES_EQUAL(disabled[5], Ydb::StatusIds::SUCCESS);
        }

        Y_UNIT_TEST(NativeStorageRewritesOnlyExplicitResourcePaths) {
            TFixture fixture;
            auto stub = Ydb::KeyValue::V1::KeyValueService::NewStub(fixture.Channel);

            Ydb::KeyValue::CreateVolumeRequest create;
            create.set_path("/volume-alias/");
            create.set_partition_count(1);
            for (ui32 index = 0; index < 3; ++index) {
                create.mutable_storage_config()->add_channel()->set_media("hdd");
            }
            Success(Call(*stub, &TKeyValue::CreateVolume, create, "/alias"));

            Ydb::KeyValue::ExecuteTransactionRequest write;
            write.set_path("/volume-inspect");
            auto* command = write.add_commands()->mutable_write();
            command->set_key("/volume-alias/key");
            command->set_value("/volume-alias/value");
            command->set_storage_channel(1);
            Success(Call(*stub, &TKeyValue::ExecuteTransaction, write, "/alias"));

            Ydb::KeyValue::ReadRequest read;
            read.set_path("/volume-inspect");
            read.set_key("/volume-alias/key");
            const auto result = Result<Ydb::KeyValue::ReadResult>(
                Call(*stub, &TKeyValue::Read, read, "/alias"));
            UNIT_ASSERT_VALUES_EQUAL(result.requested_key(), "/volume-alias/key");
            UNIT_ASSERT_VALUES_EQUAL(result.value(), "/volume-alias/value");

            Ydb::KeyValue::DescribeVolumeRequest describe;
            describe.set_path("/volume-inspect");
            UNIT_ASSERT_VALUES_EQUAL(
                Result<Ydb::KeyValue::DescribeVolumeResult>(
                    Call(*stub, &TKeyValue::DescribeVolume, describe, "/alias"))
                    .partition_count(),
                1);
        }

        Y_UNIT_TEST_TWIN(AlterTableRewritesAbsoluteSequenceDefaults, enableRelativePaths) {
            TFixture fixture(false, true, true, /*nestedAliasParent=*/false, enableRelativePaths);
            auto stub = Ydb::Table::V1::TableService::NewStub(fixture.Channel);
            auto scheme = Ydb::Scheme::V1::SchemeService::NewStub(fixture.Channel);
            Ydb::Scheme::MakeDirectoryRequest directory;
            directory.set_path("/alias/nested");
            Success(Call(*scheme, &TScheme::MakeDirectory, directory, "/alias"));
            const TString table = "/alias/nested/sequence_table";
            const TString sequence = table + "/seq";

            Ydb::Table::CreateTableRequest create;
            create.set_path(table);
            auto* key = create.add_columns();
            key->set_name("key");
            key->mutable_type()->set_type_id(Ydb::Type::INT64);
            key->mutable_from_sequence()->set_name("seq");
            create.add_primary_key("key");
            auto* existing = create.add_columns();
            existing->set_name("existing");
            existing->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT64);
            Success(Call(*stub, &TTable::CreateTable, create, "/alias"));

            Ydb::Table::AlterTableRequest absolute;
            absolute.set_path(table);
            auto* added = absolute.add_add_columns();
            added->set_name("added_absolute");
            added->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT64);
            added->mutable_from_sequence()->set_name(sequence);
            auto* altered = absolute.add_alter_columns();
            altered->set_name("existing");
            altered->mutable_from_sequence()->set_name(sequence);
            Success(Call(*stub, &TTable::AlterTable, absolute, "/alias"));

            Ydb::Table::AlterTableRequest relative;
            relative.set_path(table);
            const TString relativeSequence = enableRelativePaths ? "nested/sequence_table/seq" : "sequence_table/seq";
            auto* relativeColumn = relative.add_add_columns();
            relativeColumn->set_name("added_relative");
            relativeColumn->mutable_type()->mutable_optional_type()->mutable_item()->set_type_id(Ydb::Type::INT64);
            relativeColumn->mutable_from_sequence()->set_name(relativeSequence);
            auto* relativeAlter = relative.add_alter_columns();
            relativeAlter->set_name("existing");
            relativeAlter->mutable_from_sequence()->set_name(relativeSequence);
            Success(Call(*stub, &TTable::AlterTable, relative, "/alias"));
        }

        Y_UNIT_TEST_TWIN(TopicRewritesNestedDlqPathsOnly, enableRelativePaths) {
            TFixture fixture(false, true, true, false, enableRelativePaths);
            auto stub = Ydb::Topic::V1::TopicService::NewStub(fixture.Channel);
            auto scheme = Ydb::Scheme::V1::SchemeService::NewStub(fixture.Channel);
            for (const auto* path : {"/alias/Root", "/alias/Root/kfront", "/alias/Root/other"}) {
                Ydb::Scheme::MakeDirectoryRequest request;
                request.set_path(path);
                Success(Call(*scheme, &TScheme::MakeDirectory, request, "/alias"));
            }

            auto createTopic = [&](const TString& path) {
                Ydb::Topic::CreateTopicRequest request;
                request.set_path(path);
                request.mutable_partitioning_settings()->set_min_active_partitions(1);
                Success(Call(*stub, &TTopic::CreateTopic, request, "/alias"));
            };
            createTopic("/alias/dlq");
            createTopic("/alias/Root/kfront/dlq");
            createTopic("/alias/Root/other/dlq");
            const char* relativeDlq = "Root/kfront/dlq/";
            const char* expectedRelativeDlq = enableRelativePaths ? "/Root/kfront/Root/kfront/dlq" : relativeDlq;
            auto checkDlq = [&](const char* name, const char* expected) {
                Ydb::Topic::DescribeTopicRequest describe;
                describe.set_path("/alias/source");
                const auto result = Result<Ydb::Topic::DescribeTopicResult>(
                    Call(*stub, &TTopic::DescribeTopic, describe, "/alias"));
                for (const auto& consumer : result.consumers()) {
                    if (consumer.name() == name) {
                        UNIT_ASSERT_VALUES_EQUAL(consumer.shared_consumer_type()
                            .dead_letter_policy().move_action().dead_letter_queue(), expected);
                        return;
                    }
                }
                UNIT_FAIL(TStringBuilder() << "Missing consumer " << name);
            };

            Ydb::Topic::CreateTopicRequest create;
            create.set_path("/alias/source");
            create.mutable_partitioning_settings()->set_min_active_partitions(1);
            auto* aliasConsumer = create.add_consumers();
            aliasConsumer->set_name("alias_consumer");
            auto* aliasPolicy = aliasConsumer->mutable_shared_consumer_type()->mutable_dead_letter_policy();
            aliasPolicy->set_enabled(true);
            aliasPolicy->mutable_move_action()->set_dead_letter_queue("/alias/dlq");
            auto* relativeConsumer = create.add_consumers();
            relativeConsumer->set_name("relative_consumer");
            auto* relativePolicy = relativeConsumer->mutable_shared_consumer_type()->mutable_dead_letter_policy();
            relativePolicy->set_enabled(true);
            relativePolicy->mutable_move_action()->set_dead_letter_queue(relativeDlq);
            auto* sqsConsumer = create.add_consumers();
            sqsConsumer->set_name("sqs_consumer");
            auto* sqsPolicy = sqsConsumer->mutable_shared_consumer_type()->mutable_dead_letter_policy();
            sqsPolicy->set_enabled(true);
            sqsPolicy->mutable_move_action()->set_dead_letter_queue("sqs://account/queue");
            if (enableRelativePaths) {
                for (const auto* path : {"/Root/other/dlq", "/dlq"}) {
                    aliasPolicy->mutable_move_action()->set_dead_letter_queue(path);
                    UNIT_ASSERT_VALUES_EQUAL(Status(Call(*stub, &TTopic::CreateTopic, create, "/alias")), Ydb::StatusIds::BAD_REQUEST);
                }
                aliasPolicy->mutable_move_action()->set_dead_letter_queue("/alias/dlq");
            }
            Success(Call(*stub, &TTopic::CreateTopic, create, "/alias"));
            checkDlq("relative_consumer", expectedRelativeDlq);

            Ydb::Topic::AlterTopicRequest alter;
            alter.set_path("/alias/source");
            auto* added = alter.add_add_consumers();
            added->set_name("added_sqs_consumer");
            auto* addedPolicy = added->mutable_shared_consumer_type()->mutable_dead_letter_policy();
            addedPolicy->set_enabled(true);
            addedPolicy->mutable_move_action()->set_dead_letter_queue("sqs://account/queue");
            auto* addedRelative = alter.add_add_consumers();
            addedRelative->set_name("added_relative_consumer");
            auto* addedRelativePolicy = addedRelative->mutable_shared_consumer_type()->mutable_dead_letter_policy();
            addedRelativePolicy->set_enabled(true);
            addedRelativePolicy->mutable_move_action()->set_dead_letter_queue(relativeDlq);
            auto* changed = alter.add_alter_consumers();
            changed->set_name("alias_consumer");
            changed->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                ->mutable_alter_move_action()->set_set_dead_letter_queue("/alias/dlq");
            auto* changedSqs = alter.add_alter_consumers();
            changedSqs->set_name("sqs_consumer");
            changedSqs->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                ->mutable_alter_move_action()->set_set_dead_letter_queue("sqs://account/updated");
            auto* changedRelative = alter.add_alter_consumers();
            changedRelative->set_name("relative_consumer");
            changedRelative->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                ->mutable_alter_move_action()->set_set_dead_letter_queue("dlq");
            if (enableRelativePaths) {
                addedPolicy->mutable_move_action()->set_dead_letter_queue("/Root/other/dlq");
                UNIT_ASSERT_VALUES_EQUAL(Status(Call(*stub, &TTopic::AlterTopic, alter, "/alias")), Ydb::StatusIds::BAD_REQUEST);
                addedPolicy->mutable_move_action()->set_dead_letter_queue("sqs://account/queue");
                changed->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                    ->mutable_alter_move_action()->set_set_dead_letter_queue("/Root/other/dlq");
                UNIT_ASSERT_VALUES_EQUAL(Status(Call(*stub, &TTopic::AlterTopic, alter, "/alias")), Ydb::StatusIds::BAD_REQUEST);
                changed->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                    ->mutable_alter_move_action()->set_set_dead_letter_queue("/alias/dlq");
            }
            Success(Call(*stub, &TTopic::AlterTopic, alter, "/alias"));
            checkDlq("relative_consumer", enableRelativePaths ? "/Root/kfront/dlq" : "dlq");
            checkDlq("added_relative_consumer", expectedRelativeDlq);

            Ydb::Topic::AlterTopicRequest setMove;
            setMove.set_path("/alias/source");
            auto* changedMove = setMove.add_alter_consumers();
            changedMove->set_name("alias_consumer");
            changedMove->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                ->mutable_set_move_action()->set_dead_letter_queue("/alias/dlq");
            auto* changedSqsMove = setMove.add_alter_consumers();
            changedSqsMove->set_name("sqs_consumer");
            changedSqsMove->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                ->mutable_set_move_action()->set_dead_letter_queue("sqs://account/final");
            auto* changedRelativeMove = setMove.add_alter_consumers();
            changedRelativeMove->set_name("relative_consumer");
            changedRelativeMove->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                ->mutable_set_move_action()->set_dead_letter_queue("Root/other/dlq");
            if (enableRelativePaths) {
                changedMove->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                    ->mutable_set_move_action()->set_dead_letter_queue("/Root/other/dlq");
                UNIT_ASSERT_VALUES_EQUAL(Status(Call(*stub, &TTopic::AlterTopic, setMove, "/alias")), Ydb::StatusIds::BAD_REQUEST);
                changedMove->mutable_alter_shared_consumer_type()->mutable_alter_dead_letter_policy()
                    ->mutable_set_move_action()->set_dead_letter_queue("/alias/dlq");
            }
            Success(Call(*stub, &TTopic::AlterTopic, setMove, "/alias"));
            checkDlq("relative_consumer", enableRelativePaths ? "/Root/kfront/Root/other/dlq" : "Root/other/dlq");

            Ydb::Topic::DescribeTopicRequest describe;
            describe.set_path("/alias/source");
            const auto result = Result<Ydb::Topic::DescribeTopicResult>(
                Call(*stub, &TTopic::DescribeTopic, describe, "/alias"));
            const std::array<std::pair<std::string, std::string>, 3> expected{{
                {"alias_consumer", "/Root/kfront/dlq"},
                {"sqs_consumer", "sqs://account/final"},
                {"added_sqs_consumer", "sqs://account/queue"},
            }};
            for (const auto& [name, dlq] : expected) {
                bool found = false;
                for (const auto& consumer : result.consumers()) {
                    if (consumer.name() == name) {
                        UNIT_ASSERT_VALUES_EQUAL(consumer.shared_consumer_type()
                            .dead_letter_policy().move_action().dead_letter_queue(), dlq);
                        found = true;
                    }
                }
                UNIT_ASSERT_C(found, name);
            }
        }

        Y_UNIT_TEST(RegularTopicReadSessionPreservesRelativePath) {
            TFixture fixture;
            auto topic = Ydb::Topic::V1::TopicService::NewStub(fixture.Channel);

            Ydb::Topic::CreateTopicRequest create;
            create.set_path("/alias/regular_topic");
            create.mutable_partitioning_settings()->set_min_active_partitions(1);
            Success(Call(*topic, &TTopic::CreateTopic, create, "/alias"));

            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/alias");
            context.AddMetadata("x-ydb-auth-ticket", "root@builtin");
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            auto stream = topic->StreamRead(&context);
            UNIT_ASSERT(stream);

            Ydb::Topic::StreamReadMessage::FromClient request;
            auto* settings = request.mutable_init_request()->add_topics_read_settings();
            settings->set_path("/alias/regular_topic");
            settings->add_partition_ids(0);
            UNIT_ASSERT(stream->Write(request));

            Ydb::Topic::StreamReadMessage::FromServer response;
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_C(response.server_message_case() ==
                Ydb::Topic::StreamReadMessage::FromServer::kInitResponse, response.DebugString());
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_C(response.server_message_case() ==
                Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest, response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(response.start_partition_session_request().partition_session().path(),
                "regular_topic", response.DebugString());

            context.TryCancel();
            stream->Finish();
        }

        Y_UNIT_TEST_QUAD(CdcReadSessionReturnsSubscribedAlias, enableRelativePaths, relativeSubscription) {
            TFixture fixture(false, true, true, /*nestedAliasParent=*/false, enableRelativePaths);
            auto table = Ydb::Table::V1::TableService::NewStub(fixture.Channel);
            auto topic = Ydb::Topic::V1::TopicService::NewStub(fixture.Channel);
            const char* tablePath = "/alias/test";
            const char* feedPath = relativeSubscription ? "test/feed" : "/alias/test/feed";

            Ydb::Table::CreateTableRequest create;
            create.set_path(tablePath);
            auto* key = create.add_columns();
            key->set_name("key");
            key->mutable_type()->set_type_id(Ydb::Type::INT64);
            create.add_primary_key("key");
            Success(Call(*table, &TTable::CreateTable, create, "/alias"));

            Ydb::Table::AlterTableRequest alter;
            alter.set_path(tablePath);
            auto* feed = alter.add_add_changefeeds();
            feed->set_name("feed");
            feed->set_mode(Ydb::Table::ChangefeedMode::MODE_UPDATES);
            feed->set_format(Ydb::Table::ChangefeedFormat::FORMAT_JSON);
            Success(Call(*table, &TTable::AlterTable, alter, "/alias"));

            grpc::ClientContext context;
            context.AddMetadata("x-ydb-database", "/alias");
            context.AddMetadata("x-ydb-auth-ticket", "root@builtin");
            context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(30));
            auto stream = topic->StreamRead(&context);
            UNIT_ASSERT(stream);

            Ydb::Topic::StreamReadMessage::FromClient request;
            auto* settings = request.mutable_init_request()->add_topics_read_settings();
            settings->set_path(feedPath);
            settings->add_partition_ids(0);
            UNIT_ASSERT(stream->Write(request));

            Ydb::Topic::StreamReadMessage::FromServer response;
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_C(response.server_message_case() ==
                Ydb::Topic::StreamReadMessage::FromServer::kInitResponse, response.DebugString());
            UNIT_ASSERT(stream->Read(&response));
            UNIT_ASSERT_C(response.server_message_case() ==
                Ydb::Topic::StreamReadMessage::FromServer::kStartPartitionSessionRequest, response.DebugString());
            UNIT_ASSERT_VALUES_EQUAL_C(response.start_partition_session_request().partition_session().path(),
                relativeSubscription ? "/Root/kfront/test/feed" : "/alias/test/feed", response.DebugString());

            context.TryCancel();
            stream->Finish();
        }
    } // Y_UNIT_TEST_SUITE(YdbPathAliasingIngress)

} // namespace NKikimr::NGRpcService
