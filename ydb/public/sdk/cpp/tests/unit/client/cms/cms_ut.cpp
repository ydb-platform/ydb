#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>
#include <ydb/public/sdk/cpp/tests/unit/client/draft/helpers/grpc_server.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>

#include <library/cpp/testing/common/network.h>
#include <library/cpp/testing/unittest/registar.h>

using namespace NYdb;
using namespace NYdb::NCms;

namespace {

class TCmsService : public Ydb::Cms::V1::CmsService::Service {
public:
    enum class EOptions { Success, Missing, Malformed, Denied, Unavailable };

    explicit TCmsService(EOptions options)
        : Options(options)
    {}

    Ydb::Cms::RemoveDatabaseRequest LastRemove;

    grpc::Status RemoveDatabase(grpc::ServerContext*, const Ydb::Cms::RemoveDatabaseRequest* request,
                                Ydb::Cms::RemoveDatabaseResponse* response) override {
        LastRemove = *request;
        auto& op = *response->mutable_operation();
        op.set_ready(true);
        if (request->path() == "/Root/orders") {
            op.set_status(Ydb::StatusIds::SUCCESS);
        } else {
            op.set_status(Ydb::StatusIds::NOT_FOUND);
            op.add_issues()->set_message("Database not found");
        }
        return grpc::Status::OK;
    }

    grpc::Status DescribeDatabaseOptions(grpc::ServerContext*, const Ydb::Cms::DescribeDatabaseOptionsRequest*,
                                         Ydb::Cms::DescribeDatabaseOptionsResponse* response) override {
        auto& op = *response->mutable_operation();
        op.set_ready(true);
        op.set_status(Ydb::StatusIds::SUCCESS);
        if (Options == EOptions::Unavailable) {
            return grpc::Status(grpc::StatusCode::UNAVAILABLE, "CMS unavailable");
        } else if (Options == EOptions::Denied) {
            op.set_status(Ydb::StatusIds::UNAUTHORIZED);
            op.add_issues()->set_message("Access denied");
        } else if (Options == EOptions::Malformed) {
            op.mutable_result()->PackFrom(Ydb::Cms::ListDatabasesResult{});
        } else if (Options == EOptions::Success) {
            Ydb::Cms::DescribeDatabaseOptionsResult options;
            auto& storage = *options.add_storage_units();
            storage.set_kind("ssd");
            (*storage.mutable_labels())["media"] = "fast";
            auto& zone = *options.add_availability_zones();
            zone.set_name("az1");
            (*zone.mutable_labels())["rack"] = "01";
            auto& compute = *options.add_computational_units();
            compute.set_kind("small");
            (*compute.mutable_labels())["cpu"] = "2";
            compute.add_allowed_availability_zones("az1");
            op.mutable_result()->PackFrom(options);
        }
        return grpc::Status::OK;
    }

private:
    const EOptions Options;
};

struct TFixture {
    explicit TFixture(TCmsService::EOptions options = TCmsService::EOptions::Success)
        : Service(options)
    {}

    NTesting::TPortHolder Port = NTesting::GetFreePort();
    TCmsService Service;
    std::string Address = "localhost:" + std::to_string(static_cast<ui16>(Port));
    std::unique_ptr<grpc::Server> Server = StartGrpcServer(Address, Service);
    TDriver Driver{TDriverConfig().SetEndpoint(Address).SetDiscoveryMode(EDiscoveryMode::Off)};
    TCmsClient Client{Driver};
};

} // namespace

Y_UNIT_TEST_SUITE(CmsDatabase) {
    Y_UNIT_TEST(DescribeResourceKindsAndZones) {
        TFixture f;
        const auto result = f.Client.DescribeDatabaseOptions().GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetStorageUnits().at(0).Kind, "ssd");
        UNIT_ASSERT_VALUES_EQUAL(result.GetStorageUnits().at(0).Labels.at("media"), "fast");
        UNIT_ASSERT_VALUES_EQUAL(result.GetAvailabilityZones().at(0).Name, "az1");
        UNIT_ASSERT_VALUES_EQUAL(result.GetAvailabilityZones().at(0).Labels.at("rack"), "01");
        UNIT_ASSERT_VALUES_EQUAL(result.GetComputationalUnits().at(0).Kind, "small");
        UNIT_ASSERT_VALUES_EQUAL(result.GetComputationalUnits().at(0).Labels.at("cpu"), "2");
        UNIT_ASSERT_VALUES_EQUAL(result.GetComputationalUnits().at(0).AllowedAvailabilityZones.at(0), "az1");
        UNIT_ASSERT_VALUES_EQUAL(result.GetProto().storage_units(0).kind(), "ssd");
    }

    Y_UNIT_TEST(DescribeOptionsRejectsInvalidResultsAndPreservesServerErrors) {
        for (auto options : {TCmsService::EOptions::Missing, TCmsService::EOptions::Malformed}) {
            TFixture f(options);
            const auto result = f.Client.DescribeDatabaseOptions().GetValueSync();
            UNIT_ASSERT(result.GetStatus() == EStatus::CLIENT_INTERNAL_ERROR);
            UNIT_ASSERT(!result.GetIssues().Empty());
        }
        TFixture f(TCmsService::EOptions::Denied);
        const auto result = f.Client.DescribeDatabaseOptions().GetValueSync();
        UNIT_ASSERT(result.GetStatus() == EStatus::UNAUTHORIZED);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Access denied");
    }

    Y_UNIT_TEST(DescribeOptionsPreservesTransportError) {
        TFixture f(TCmsService::EOptions::Unavailable);
        const auto result = f.Client.DescribeDatabaseOptions().GetValueSync();
        UNIT_ASSERT_C(result.IsTransportError(), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "CMS unavailable");
    }

    Y_UNIT_TEST(RemoveUsesTargetPathAndReturnsOperationStatus) {
        TFixture f;
        UNIT_ASSERT(f.Client.RemoveDatabase("/Root/orders").GetValueSync().IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(f.Service.LastRemove.operation_params().operation_mode(),
                                 Ydb::Operations::OperationParams::OPERATION_MODE_UNSPECIFIED);
        const auto missing = f.Client.RemoveDatabase("/Root/missing").GetValueSync();
        UNIT_ASSERT(missing.GetStatus() == EStatus::NOT_FOUND);
        UNIT_ASSERT_STRING_CONTAINS(missing.GetIssues().ToString(), "Database not found");
    }

    Y_UNIT_TEST(RemoveSyncModePreservesTimeoutAndServerErrors) {
        TFixture f;
        const auto settings = TRemoveDatabaseSettings().UseSyncMode().OperationTimeout(TDuration::Seconds(15));
        const auto status = f.Client.RemoveDatabase("/Root/missing", settings).GetValueSync();
        const auto& request = f.Service.LastRemove;
        UNIT_ASSERT_VALUES_EQUAL(request.path(), "/Root/missing");
        UNIT_ASSERT_VALUES_EQUAL(request.operation_params().operation_mode(), Ydb::Operations::OperationParams::SYNC);
        UNIT_ASSERT_VALUES_EQUAL(request.operation_params().operation_timeout().seconds(), 15);
        UNIT_ASSERT(status.GetStatus() == EStatus::NOT_FOUND);
        UNIT_ASSERT_STRING_CONTAINS(status.GetIssues().ToString(), "Database not found");
    }

    Y_UNIT_TEST(CreateCopiesOptionsAttributesAndQuotas) {
        Ydb::Cms::CreateDatabaseRequest request;
        auto& storage = *request.mutable_resources()->add_storage_units();
        storage.set_unit_kind("ssd");
        storage.set_count(5);
        auto& compute = *request.mutable_resources()->add_computational_units();
        compute.set_unit_kind("small");
        compute.set_count(2);
        compute.set_availability_zone("az1");
        auto& options = *request.mutable_options();
        options.set_disable_tx_service(true);
        options.set_disable_external_subdomain(true);
        options.set_plan_resolution(20);
        options.set_coordinators(3);
        options.set_mediators(2);
        (*request.mutable_attributes())["project"] = "orders";
        request.set_idempotency_key("new-db");
        request.mutable_database_quotas()->set_data_size_hard_quota(1000);

        Ydb::Cms::CreateDatabaseRequest result;
        TCreateDatabaseSettings(request).SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.resources().storage_units(0).unit_kind(), "ssd");
        UNIT_ASSERT_VALUES_EQUAL(result.resources().storage_units(0).count(), 5);
        UNIT_ASSERT_VALUES_EQUAL(result.resources().computational_units(0).availability_zone(), "az1");
        UNIT_ASSERT_VALUES_EQUAL(result.options().SerializeAsString(), request.options().SerializeAsString());
        UNIT_ASSERT_VALUES_EQUAL(result.attributes().at("project"), "orders");
        UNIT_ASSERT_VALUES_EQUAL(result.idempotency_key(), "new-db");
        UNIT_ASSERT_VALUES_EQUAL(result.database_quotas().data_size_hard_quota(), 1000);
    }

    Y_UNIT_TEST(CreateResourcesPreservesExistingSettings) {
        Ydb::Cms::CreateDatabaseRequest request;
        request.mutable_serverless_resources()->set_shared_database_path("/Root/shared");
        request.mutable_options()->set_coordinators(3);
        (*request.mutable_attributes())["project"] = "orders";
        request.set_idempotency_key("new-db");
        request.mutable_database_quotas()->set_data_size_hard_quota(100);
        request.mutable_schema_operation_quotas()->add_leaky_bucket_quotas()->set_bucket_size(10);
        request.mutable_scale_recommender_policies()->add_policies()->mutable_target_tracking_policy()
            ->set_average_cpu_utilization_percent(60);

        auto expected = request;
        auto* storage = expected.mutable_resources()->add_storage_units();
        storage->set_unit_kind("ssd");
        storage->set_count(2);
        TCreateDatabaseSettings settings;
        settings.ResourcesKind(TResources(expected.resources()));
        settings.SerializeTo(request);
        settings.SerializeTo(request);
        UNIT_ASSERT_VALUES_EQUAL(request.SerializeAsString(), expected.SerializeAsString());
    }

    Y_UNIT_TEST(CreateOverridesOnlySpecifiedSettings) {
        Ydb::Cms::CreateDatabaseRequest request;
        request.mutable_shared_resources()->add_storage_units()->set_count(3);
        (*request.mutable_attributes())["owner"] = "alice";
        (*request.mutable_attributes())["project"] = "old";
        request.set_idempotency_key("new-db");
        request.mutable_database_quotas()->set_data_size_hard_quota(100);

        TCreateDatabaseSettings()
            .Attributes({{"project", "orders"}})
            .DatabaseQuotas({})
            .IdempotencyKey("")
            .SerializeTo(request);
        UNIT_ASSERT(request.has_shared_resources());
        UNIT_ASSERT_VALUES_EQUAL(request.shared_resources().storage_units(0).count(), 3);
        UNIT_ASSERT_VALUES_EQUAL(request.attributes().at("owner"), "alice");
        UNIT_ASSERT_VALUES_EQUAL(request.attributes().at("project"), "orders");
        UNIT_ASSERT(request.has_database_quotas());
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_hard_quota(), 0);
        UNIT_ASSERT(request.idempotency_key().empty());
    }

    Y_UNIT_TEST(CreateFromRequestReplacesSettingsButKeepsTargetAndOperationParams) {
        Ydb::Cms::CreateDatabaseRequest input;
        input.set_path("/Root/source");
        input.mutable_operation_params()->mutable_operation_timeout()->set_seconds(10);
        Ydb::Cms::CreateDatabaseRequest result;
        result.set_path("/Root/target");
        result.mutable_operation_params()->mutable_operation_timeout()->set_seconds(3);
        result.mutable_options()->set_coordinators(3);
        (*result.mutable_attributes())["obsolete"] = "value";
        result.set_idempotency_key("stale");
        result.mutable_schema_operation_quotas()->add_leaky_bucket_quotas();
        result.mutable_scale_recommender_policies()->add_policies();

        TCreateDatabaseSettings(input).SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.path(), "/Root/target");
        UNIT_ASSERT_VALUES_EQUAL(result.operation_params().operation_timeout().seconds(), 3);
        UNIT_ASSERT(!result.has_options());
        UNIT_ASSERT(result.attributes().empty());
        UNIT_ASSERT(result.idempotency_key().empty());
        UNIT_ASSERT(!result.has_schema_operation_quotas());
        UNIT_ASSERT(!result.has_scale_recommender_policies());
    }

    Y_UNIT_TEST(CreateDistinguishesOmittedAndExplicitZeroQuotas) {
        Ydb::Cms::CreateDatabaseRequest input;
        input.mutable_serverless_resources()->set_shared_database_path("/Root/shared");
        Ydb::Cms::CreateDatabaseRequest result;
        TCreateDatabaseSettings(input).SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.serverless_resources().shared_database_path(), "/Root/shared");
        UNIT_ASSERT(!result.has_options());
        UNIT_ASSERT(!result.has_database_quotas());

        input.mutable_shared_resources()->add_storage_units()->set_count(3);
        TCreateDatabaseSettings(input).DatabaseQuotas({}).SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.shared_resources().storage_units(0).count(), 3);
        UNIT_ASSERT(result.has_database_quotas());
        UNIT_ASSERT_VALUES_EQUAL(result.database_quotas().data_size_hard_quota(), 0);

        input.Clear();
        TCreateDatabaseSettings(input).SerializeTo(result);
        UNIT_ASSERT(result.resources_kind_case() == Ydb::Cms::CreateDatabaseRequest::RESOURCES_KIND_NOT_SET);
        UNIT_ASSERT(!result.has_database_quotas());
    }

    Y_UNIT_TEST(CreateIncludesIndividualQuotaOverrides) {
        for (auto field : {&TDatabaseQuotas::DataSizeHardQuota, &TDatabaseQuotas::DataSizeSoftQuota,
                           &TDatabaseQuotas::DataStreamShardsQuota, &TDatabaseQuotas::DataStreamReservedStorageQuota}) {
            TCreateDatabaseSettings settings;
            settings.DatabaseQuotas_.*field = 123;
            Ydb::Cms::CreateDatabaseRequest request;
            settings.SerializeTo(request);
            UNIT_ASSERT_VALUES_EQUAL(TDatabaseQuotas(request.database_quotas()).*field, 123);
        }
        TCreateDatabaseSettings settings;
        settings.DatabaseQuotas_.TtlMinRunInternalSeconds = 120;
        Ydb::Cms::CreateDatabaseRequest request;
        settings.SerializeTo(request);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().ttl_min_run_internal_seconds(), 120);
    }

    Y_UNIT_TEST(CreateFromStatusIncludesStorageQuota) {
        Ydb::Cms::GetDatabaseStatusResult proto;
        proto.set_state(Ydb::Cms::GetDatabaseStatusResult::RUNNING);
        proto.set_path("/Root/orders");
        auto* storage = proto.mutable_database_quotas()->add_storage_quotas();
        storage->set_unit_kind("ssd");
        storage->set_data_size_hard_quota(100);
        TGetDatabaseStatusResult status(TStatus(EStatus::SUCCESS, {}), proto);
        UNIT_ASSERT(status.GetState() == EState::Running);

        Ydb::Cms::CreateDatabaseRequest copy;
        status.SerializeTo(copy);
        UNIT_ASSERT_VALUES_EQUAL(copy.path(), proto.path());
        UNIT_ASSERT_VALUES_EQUAL(copy.database_quotas().SerializeAsString(), proto.database_quotas().SerializeAsString());

        TCreateDatabaseSettings settings;
        settings.DatabaseQuotas_ = status.GetDatabaseQuotas();
        Ydb::Cms::CreateDatabaseRequest request;
        settings.SerializeTo(request);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().storage_quotas(0).unit_kind(), "ssd");
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().storage_quotas(0).data_size_hard_quota(), 100);
    }

    Y_UNIT_TEST(BackupPreservesAttributesAndQuotaPresence) {
        Ydb::Cms::GetDatabaseStatusResult proto;
        (*proto.mutable_attributes())["project"] = "orders";
        Ydb::Cms::CreateDatabaseRequest backup;
        (*backup.mutable_attributes())["stale"] = "value";
        backup.mutable_database_quotas()->set_data_size_hard_quota(100);

        TGetDatabaseStatusResult(TStatus(EStatus::SUCCESS, {}), proto).SerializeTo(backup);
        UNIT_ASSERT_VALUES_EQUAL(backup.attributes().size(), 1);
        UNIT_ASSERT(backup.attributes().contains("project"));
        UNIT_ASSERT_VALUES_EQUAL(backup.attributes().at("project"), "orders");
        UNIT_ASSERT(!backup.has_database_quotas());

        Ydb::Cms::CreateDatabaseRequest restored;
        TCreateDatabaseSettings(backup).SerializeTo(restored);
        UNIT_ASSERT_VALUES_EQUAL(restored.attributes().at("project"), "orders");
        UNIT_ASSERT(!restored.has_database_quotas());

        proto.mutable_database_quotas();
        TGetDatabaseStatusResult(TStatus(EStatus::SUCCESS, {}), proto).SerializeTo(backup);
        UNIT_ASSERT(backup.has_database_quotas());
        UNIT_ASSERT_VALUES_EQUAL(backup.database_quotas().data_size_hard_quota(), 0);
    }

    Y_UNIT_TEST(CreatePreservesUnknownOnlyQuotaFromStatus) {
        Ydb::Cms::GetDatabaseStatusResult proto;
        auto* quota = proto.mutable_database_quotas();
        quota->GetReflection()->MutableUnknownFields(quota)->AddVarint(99, 42);
        TGetDatabaseStatusResult status(TStatus(EStatus::SUCCESS, {}), proto);

        TCreateDatabaseSettings direct;
        direct.DatabaseQuotas_ = status.GetDatabaseQuotas();
        Ydb::Cms::CreateDatabaseRequest result;
        direct.SerializeTo(result);
        UNIT_ASSERT(result.has_database_quotas());
        UNIT_ASSERT_VALUES_EQUAL(result.database_quotas().SerializeAsString(), quota->SerializeAsString());
    }

    Y_UNIT_TEST(AlterPreservesUnmodeledChangesButNotOriginalTargetOrOperationParams) {
        Ydb::Cms::AlterDatabaseRequest input;
        input.set_path("/Root/source");
        input.mutable_operation_params()->mutable_operation_timeout()->set_seconds(10);
        input.set_idempotency_key("quota-change");
        input.mutable_schema_operation_quotas()->add_leaky_bucket_quotas()->set_bucket_size(10);
        input.mutable_scale_recommender_policies()->add_policies()->mutable_target_tracking_policy()
            ->set_average_cpu_utilization_percent(60);
        input.add_computational_units_to_add()->set_count(3);
        input.add_computational_units_to_remove()->set_count(1);
        input.add_computational_units_to_register()->set_host("host-01");
        input.add_computational_units_to_deregister()->set_host("host-02");
        input.GetReflection()->MutableUnknownFields(&input)->AddVarint(99, 123);

        TAlterDatabaseSettings settings(input);
        input.clear_path();
        input.clear_operation_params();
        Ydb::Cms::AlterDatabaseRequest result;
        settings.SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.SerializeAsString(), input.SerializeAsString());

        result.set_path("/Root/target");
        result.mutable_operation_params()->mutable_operation_timeout()->set_seconds(3);
        settings.ExpectedGeneration(7).SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.path(), "/Root/target");
        UNIT_ASSERT_VALUES_EQUAL(result.operation_params().operation_timeout().seconds(), 3);
        UNIT_ASSERT_VALUES_EQUAL(result.generation(), 7);
        UNIT_ASSERT_VALUES_EQUAL(result.computational_units_to_add_size(), 1);
    }

    Y_UNIT_TEST(AlterAttributesPreservesExistingRequest) {
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_generation(7);
        request.set_idempotency_key("grow");
        request.add_storage_units_to_add()->set_count(3);
        request.add_storage_units_to_remove()->set_count(2);
        request.mutable_database_quotas()->set_data_size_hard_quota(100);
        (*request.mutable_alter_attributes())["owner"] = "alice";

        TAlterDatabaseSettings().AlterAttributes({{"project", "orders"}}).SerializeTo(request);
        UNIT_ASSERT_VALUES_EQUAL(request.generation(), 7);
        UNIT_ASSERT_VALUES_EQUAL(request.idempotency_key(), "grow");
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_add_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_add(0).count(), 3);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_remove_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_remove(0).count(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.database_quotas().data_size_hard_quota(), 100);
        UNIT_ASSERT_VALUES_EQUAL(request.alter_attributes().at("owner"), "alice");
        UNIT_ASSERT_VALUES_EQUAL(request.alter_attributes().at("project"), "orders");

        TAlterDatabaseSettings().ExpectedGeneration(0).IdempotencyKey("").SerializeTo(request);
        UNIT_ASSERT_VALUES_EQUAL(request.generation(), 0);
        UNIT_ASSERT(request.idempotency_key().empty());
    }

    Y_UNIT_TEST(AlterPreservesUnknownFieldsPerStorageUnit) {
        Ydb::Cms::AlterDatabaseRequest input;
        auto* add = input.add_storage_units_to_add();
        add->set_unit_kind("ssd");
        add->set_count(1);
        add->GetReflection()->MutableUnknownFields(add)->AddVarint(99, 42);
        auto* remove = input.add_storage_units_to_remove();
        remove->set_unit_kind("hdd");
        remove->set_count(2);
        remove->GetReflection()->MutableUnknownFields(remove)->AddVarint(99, 37);

        TAlterDatabaseSettings settings(input);
        Ydb::Cms::AlterDatabaseRequest result;
        settings.ExpectedGeneration(7).SerializeTo(result);
        input.set_generation(7);
        UNIT_ASSERT_VALUES_EQUAL(result.SerializeAsString(), input.SerializeAsString());

        settings.StorageUnitsToAdd_.front().Count = 3;
        settings.SerializeTo(result);
        input.mutable_storage_units_to_add(0)->set_count(3);
        UNIT_ASSERT_VALUES_EQUAL(result.SerializeAsString(), input.SerializeAsString());
    }

    Y_UNIT_TEST(AlterReplacesStorageChangesWhenReusingRequest) {
        Ydb::Cms::AlterDatabaseRequest request;
        request.set_path("/Root/orders");
        request.add_storage_units_to_add()->set_count(1);
        request.add_storage_units_to_remove()->set_count(2);
        request.mutable_database_quotas()->set_data_size_hard_quota(100);
        (*request.mutable_alter_attributes())["obsolete"] = "value";
        TAlterDatabaseSettings settings(request);
        settings.ExpectedGeneration(7).DatabaseQuotas(std::nullopt).AlterAttributes({}).SerializeTo(request);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_add_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_remove_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(request.storage_units_to_remove(0).count(), 2);
        UNIT_ASSERT_VALUES_EQUAL(request.generation(), 7);
        UNIT_ASSERT_VALUES_EQUAL(request.path(), "/Root/orders");
        UNIT_ASSERT(!request.has_database_quotas());
        UNIT_ASSERT(request.alter_attributes().empty());
    }

    Y_UNIT_TEST(AlterStorageDoesNotResetQuotas) {
        TStorageUnits ssd;
        ssd.UnitKind = "ssd";
        ssd.Count = 2;
        TStorageUnits hdd;
        hdd.UnitKind = "hdd";
        hdd.Count = 1;
        Ydb::Cms::AlterDatabaseRequest out;
        TAlterDatabaseSettings()
            .StorageUnitsToAdd({ssd, hdd})
            .ExpectedGeneration(12)
            .IdempotencyKey("grow")
            .SerializeTo(out);
        UNIT_ASSERT_VALUES_EQUAL(out.storage_units_to_add_size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(out.storage_units_to_add(0).count(), 2);
        UNIT_ASSERT_VALUES_EQUAL(out.storage_units_to_add(1).unit_kind(), "hdd");
        UNIT_ASSERT(!out.has_database_quotas());
        UNIT_ASSERT_VALUES_EQUAL(out.generation(), 12);
        UNIT_ASSERT_VALUES_EQUAL(out.idempotency_key(), "grow");
        out.Clear();
        TAlterDatabaseSettings().StorageUnitsToRemove({hdd}).SerializeTo(out);
        UNIT_ASSERT_VALUES_EQUAL(out.storage_units_to_remove(0).unit_kind(), "hdd");
        UNIT_ASSERT_VALUES_EQUAL(out.storage_units_to_remove(0).count(), 1);
        UNIT_ASSERT(!out.has_database_quotas());
    }

    Y_UNIT_TEST(AlterQuotaPreservesUnknownFieldsAndOtherLimits) {
        Ydb::Cms::AlterDatabaseRequest input;
        input.set_generation(4);
        input.set_idempotency_key("quota");
        auto& quota = *input.mutable_database_quotas();
        quota.set_data_size_hard_quota(1000);
        quota.set_data_size_soft_quota(100);
        quota.set_data_stream_reserved_storage_quota(77);
        quota.GetReflection()->MutableUnknownFields(&quota)->AddVarint(99, 42);
        auto& storage = *quota.add_storage_quotas();
        storage.set_unit_kind("ssd");
        storage.set_data_size_hard_quota(11);
        storage.GetReflection()->MutableUnknownFields(&storage)->AddVarint(99, 37);

        TAlterDatabaseSettings settings(input);
        settings.DatabaseQuotas_->DataSizeHardQuota = 0;
        Ydb::Cms::AlterDatabaseRequest out;
        settings.SerializeTo(out);
        quota.set_data_size_hard_quota(0);
        UNIT_ASSERT_VALUES_EQUAL(out.SerializeAsString(), input.SerializeAsString());
    }

    Y_UNIT_TEST(StatusIncludesResourceIssuesAndRemovalState) {
        Ydb::Cms::GetDatabaseStatusResult proto;
        proto.set_state(Ydb::Cms::GetDatabaseStatusResult::REMOVING_STORAGE_UNITS);
        proto.add_issues()->set_message("storage pool allocation failed");
        TGetDatabaseStatusResult status(TStatus(EStatus::SUCCESS, {}), proto);
        UNIT_ASSERT(status.GetState() == EState::RemovingStorageUnits);
        UNIT_ASSERT_VALUES_EQUAL(status.GetResourceIssues().Size(), 1);
        Ydb::Cms::GetDatabaseStatusResult result;
        status.SerializeTo(result);
        UNIT_ASSERT_VALUES_EQUAL(result.issues(0).message(), "storage pool allocation failed");
    }
}
