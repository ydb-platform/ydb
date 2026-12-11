#include <ydb/core/driver_lib/federated_query/grpc/grpc_factory.h>
#include <ydb/services/fq/grpc_service.h>
#include <ydb/services/fq/private_grpc.h>
#include <ydb/services/fq/ydb_over_fq.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/testing/unittest/registar.h>

#include <memory>

namespace NKikimr {
    namespace {

        TVector<TIntrusivePtr<NYdbGrpc::IGRpcService>> CreateServices(TFederatedQueryGrpcConfig config) {
            std::unique_ptr<IFederatedQueryGrpcServicesFactory> factory(CreateFederatedQueryGrpcServicesFactory());
            return factory->CreateGrpcServices(config, nullptr, MakeIntrusive<NMonitoring::TDynamicCounters>(), {});
        }

        template <class TService>
        size_t Count(const TVector<TIntrusivePtr<NYdbGrpc::IGRpcService>>& services) {
            size_t count = 0;
            for (const auto& service : services) {
                count += dynamic_cast<TService*>(service.Get()) != nullptr;
            }
            return count;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(FederatedQueryGrpcFactory) {
        Y_UNIT_TEST(Disabled) {
            UNIT_ASSERT(CreateServices({}).empty());
        }

        Y_UNIT_TEST(PrivateApiWithoutPublicApi) {
            const auto services = CreateServices({.Private = true});
            UNIT_ASSERT_VALUES_EQUAL(services.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGRpcFqPrivateTaskService>(services), 1);
        }

        Y_UNIT_TEST(PublicApiIncludesPrivateApiOnceAndFqBackends) {
            for (bool privateApi : {false, true}) {
                const auto services = CreateServices({.Public = true, .Private = privateApi});
                UNIT_ASSERT_VALUES_EQUAL(services.size(), 4);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGRpcFederatedQueryService>(services), 1);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGRpcFqPrivateTaskService>(services), 1);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGrpcTableOverFqService>(services), 1);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGrpcSchemeOverFqService>(services), 1);
            }
        }

        Y_UNIT_TEST(YdbBackendsExcludeFqBackends) {
            for (const auto config : {
                     TFederatedQueryGrpcConfig{.Public = true, .Table = true},
                     TFederatedQueryGrpcConfig{.Public = true, .Scheme = true},
                     TFederatedQueryGrpcConfig{.Public = true, .Table = true, .Scheme = true}})
            {
                const auto services = CreateServices(config);
                UNIT_ASSERT_VALUES_EQUAL(services.size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGRpcFederatedQueryService>(services), 1);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGRpcFqPrivateTaskService>(services), 1);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGrpcTableOverFqService>(services), 0);
                UNIT_ASSERT_VALUES_EQUAL(Count<NGRpcService::TGrpcSchemeOverFqService>(services), 0);
            }
        }
    } // Y_UNIT_TEST_SUITE(FederatedQueryGrpcFactory)

} // namespace NKikimr
