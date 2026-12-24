#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/cms/cms.h>

#include <ydb/public/sdk/cpp/src/client/common_client/impl/client.h>
#include <ydb/public/sdk/cpp/src/library/issue/yql_issue_message.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/protos/ydb_cms.pb.h>

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/make_request/make.h>
#undef INCLUDE_YDB_INTERNAL_H

namespace NYdb::inline Dev::NCms {

namespace {
    EState ConvertState(Ydb::Cms::GetDatabaseStatusResult_State protoState) {
        switch (protoState) {
            case Ydb::Cms::GetDatabaseStatusResult_State_STATE_UNSPECIFIED:
                return EState::StateUnspecified;
            case Ydb::Cms::GetDatabaseStatusResult_State_CREATING:
                return EState::Creating;
            case Ydb::Cms::GetDatabaseStatusResult_State_RUNNING:
                return EState::Running;
            case Ydb::Cms::GetDatabaseStatusResult_State_REMOVING:
                return EState::Removing;
            case Ydb::Cms::GetDatabaseStatusResult_State_PENDING_RESOURCES:
                return EState::PendingResources;
            case Ydb::Cms::GetDatabaseStatusResult_State_CONFIGURING:
                return EState::Configuring;
            case Ydb::Cms::GetDatabaseStatusResult_State_REMOVING_STORAGE_UNITS:
                return EState::RemovingStorageUnits;
            default:
                return EState::StateUnspecified;
        }
    }

    void SerializeUnit(const TStorageUnits& unit, Ydb::Cms::StorageUnits& proto) {
        unit.SerializeTo(proto);
    }

    void SerializeUnit(const TComputationalUnits& unit, Ydb::Cms::ComputationalUnits& proto) {
        proto.set_unit_kind(unit.UnitKind);
        proto.set_availability_zone(unit.AvailabilityZone);
        proto.set_count(unit.Count);
    }

    template <class TUnit, class TProto>
    void SerializeUnits(const std::vector<TUnit>& units, google::protobuf::RepeatedPtrField<TProto>& proto) {
        proto.Clear();
        for (const auto& unit : units) {
            SerializeUnit(unit, *proto.Add());
        }
    }

    void SerializeResources(const TResources& resources, Ydb::Cms::Resources& proto) {
        SerializeUnits(resources.StorageUnits, *proto.mutable_storage_units());
        SerializeUnits(resources.ComputationalUnits, *proto.mutable_computational_units());
    }

    void SerializeToImpl(
        const TResourcesKind& resourcesKind,
        const TSchemaOperationQuotas& schemaQuotas,
        const TDatabaseQuotas* dbQuotas,
        const TScaleRecommenderPolicies& scaleRecommenderPolicies,
        bool replace,
        Ydb::Cms::CreateDatabaseRequest& out)
    {
        if (std::holds_alternative<NCms::TResources>(resourcesKind)) {
            SerializeResources(std::get<NCms::TResources>(resourcesKind), *out.mutable_resources());
        } else if (std::holds_alternative<NCms::TSharedResources>(resourcesKind)) {
            SerializeResources(std::get<NCms::TSharedResources>(resourcesKind), *out.mutable_shared_resources());
        } else if (std::holds_alternative<NCms::TServerlessResources>(resourcesKind)) {
            const auto& resources = std::get<NCms::TServerlessResources>(resourcesKind);
            out.mutable_serverless_resources()->set_shared_database_path(resources.SharedDatabasePath);
        } else if (replace) {
            out.clear_resources_kind();
        }

        if (replace || !schemaQuotas.LeakyBucketQuotas.empty()) {
            out.clear_schema_operation_quotas();
        }
        for (const auto& quota : schemaQuotas.LeakyBucketQuotas) {
            auto protoQuota = out.mutable_schema_operation_quotas()->add_leaky_bucket_quotas();
            protoQuota->set_bucket_seconds(quota.BucketSeconds);
            protoQuota->set_bucket_size(quota.BucketSize);
        }

        if (dbQuotas) {
            dbQuotas->SerializeTo(*out.mutable_database_quotas());
        } else if (replace) {
            out.clear_database_quotas();
        }

        if (replace || !scaleRecommenderPolicies.Policies.empty()) {
            out.clear_scale_recommender_policies();
        }
        for (const auto& policy : scaleRecommenderPolicies.Policies) {
            auto* protoPolicy = out.mutable_scale_recommender_policies()->add_policies();
            if (std::holds_alternative<NCms::TTargetTrackingPolicy>(policy.Policy)) {
                const auto& targetTracking = std::get<NCms::TTargetTrackingPolicy>(policy.Policy);
                auto* protoTargetTracking = protoPolicy->mutable_target_tracking_policy();
                if (std::holds_alternative<NCms::TTargetTrackingPolicy::TAverageCpuUtilizationPercent>(targetTracking.Target)) {
                    const auto& target = std::get<NCms::TTargetTrackingPolicy::TAverageCpuUtilizationPercent>(targetTracking.Target);
                    protoTargetTracking->set_average_cpu_utilization_percent(target);
                } else if (std::holds_alternative<std::monostate>(targetTracking.Target)) {
                    protoTargetTracking->clear_target();
                }
            } else if (std::holds_alternative<std::monostate>(policy.Policy)) {
                protoPolicy->clear_policy();
            }
        }
    }
} // anonymous namespace

TListDatabasesResult::TListDatabasesResult(TStatus&& status, const Ydb::Cms::ListDatabasesResult& proto)
    : TStatus(std::move(status))
    , Paths_(proto.paths().begin(), proto.paths().end())
{}

const std::vector<std::string>& TListDatabasesResult::GetPaths() const {
    return Paths_;
}

TStorageUnits::TStorageUnits(const Ydb::Cms::StorageUnits& proto)
    : UnitKind(proto.unit_kind())
    , Count(proto.count())
{
    if (!proto.GetReflection()->GetUnknownFields(proto).empty()) {
        SourceProto_ = std::make_shared<Ydb::Cms::StorageUnits>(proto);
    }
}

void TStorageUnits::SerializeTo(Ydb::Cms::StorageUnits& proto) const {
    if (SourceProto_) {
        proto.CopyFrom(*SourceProto_);
    } else {
        proto.Clear();
    }
    proto.set_unit_kind(UnitKind);
    proto.set_count(Count);
}

TComputationalUnits::TComputationalUnits(const Ydb::Cms::ComputationalUnits& proto)
    : UnitKind(proto.unit_kind())
    , AvailabilityZone(proto.availability_zone())
    , Count(proto.count())
{}

TAllocatedComputationalUnit::TAllocatedComputationalUnit(const Ydb::Cms::AllocatedComputationalUnit& proto)
    : Host(proto.host())
    , Port(proto.port())
    , UnitKind(proto.unit_kind())
{}

TResources::TResources(const Ydb::Cms::Resources& proto)
    : StorageUnits(proto.storage_units().begin(), proto.storage_units().end())
    , ComputationalUnits(proto.computational_units().begin(), proto.computational_units().end())
{}

TServerlessResources::TServerlessResources(const Ydb::Cms::ServerlessResources& proto)
    : SharedDatabasePath(proto.shared_database_path())
{}

TSchemaOperationQuotas::TLeakyBucket::TLeakyBucket(const Ydb::Cms::SchemaOperationQuotas_LeakyBucket& proto)
    : BucketSize(proto.bucket_size())
    , BucketSeconds(proto.bucket_seconds())
{}

TSchemaOperationQuotas::TSchemaOperationQuotas(const Ydb::Cms::SchemaOperationQuotas& proto)
    : LeakyBucketQuotas(proto.leaky_bucket_quotas().begin(), proto.leaky_bucket_quotas().end())
{}

TDatabaseQuotas::TStorageQuotas::TStorageQuotas(const Ydb::Cms::DatabaseQuotas_StorageQuotas& proto)
    : UnitKind(proto.unit_kind())
    , DataSizeHardQuota(proto.data_size_hard_quota())
    , DataSizeSoftQuota(proto.data_size_soft_quota())
{
    if (!proto.GetReflection()->GetUnknownFields(proto).empty()) {
        SourceProto_ = std::make_shared<Ydb::Cms::DatabaseQuotas_StorageQuotas>(proto);
    }
}

TDatabaseQuotas::TDatabaseQuotas(const Ydb::Cms::DatabaseQuotas& proto)
    : DataSizeHardQuota(proto.data_size_hard_quota())
    , DataSizeSoftQuota(proto.data_size_soft_quota())
    , DataStreamShardsQuota(proto.data_stream_shards_quota())
    , DataStreamReservedStorageQuota(proto.data_stream_reserved_storage_quota())
    , TtlMinRunInternalSeconds(proto.ttl_min_run_internal_seconds())
    , StorageQuotas(proto.storage_quotas().begin(), proto.storage_quotas().end())
{
    if (!proto.GetReflection()->GetUnknownFields(proto).empty()) {
        SourceProto_ = std::make_shared<Ydb::Cms::DatabaseQuotas>(proto);
    }
}

bool TDatabaseQuotas::HasValues() const {
    return SourceProto_ || DataSizeHardQuota || DataSizeSoftQuota || DataStreamShardsQuota
        || DataStreamReservedStorageQuota || TtlMinRunInternalSeconds || !StorageQuotas.empty();
}

void TDatabaseQuotas::SerializeTo(Ydb::Cms::DatabaseQuotas& proto) const {
    if (SourceProto_) {
        proto.CopyFrom(*SourceProto_);
    } else {
        proto.Clear();
    }
    proto.set_data_size_hard_quota(DataSizeHardQuota);
    proto.set_data_size_soft_quota(DataSizeSoftQuota);
    proto.set_data_stream_shards_quota(DataStreamShardsQuota);
    proto.set_data_stream_reserved_storage_quota(DataStreamReservedStorageQuota);
    proto.set_ttl_min_run_internal_seconds(TtlMinRunInternalSeconds);
    proto.clear_storage_quotas();
    for (const auto& quota : StorageQuotas) {
        auto* storage = proto.add_storage_quotas();
        if (quota.SourceProto_) {
            storage->CopyFrom(*quota.SourceProto_);
        }
        storage->set_unit_kind(quota.UnitKind);
        storage->set_data_size_hard_quota(quota.DataSizeHardQuota);
        storage->set_data_size_soft_quota(quota.DataSizeSoftQuota);
    }
}

TTargetTrackingPolicy::TTargetTrackingPolicy(const Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy_TargetTrackingPolicy& proto)
{
    switch (proto.target_case()) {
        case Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy_TargetTrackingPolicy::kAverageCpuUtilizationPercent:
            Target = proto.average_cpu_utilization_percent();
            break;
        case Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy_TargetTrackingPolicy::TARGET_NOT_SET:
            Target = std::monostate();
            break;
    }
}

TScaleRecommenderPolicy::TScaleRecommenderPolicy(const Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy& proto)
{
    switch (proto.policy_case()) {
        case Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy::kTargetTrackingPolicy:
            Policy = proto.target_tracking_policy();
            break;
        case Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy::POLICY_NOT_SET:
            Policy = std::monostate();
            break;
    }
}

TScaleRecommenderPolicies::TScaleRecommenderPolicies(const Ydb::Cms::ScaleRecommenderPolicies& proto)
    : Policies(proto.policies().begin(), proto.policies().end())
{}

TGetDatabaseStatusResult::TGetDatabaseStatusResult(TStatus&& status, const Ydb::Cms::GetDatabaseStatusResult& proto)
    : TStatus(std::move(status))
    , Path_(proto.path())
    , State_(ConvertState(proto.state()))
    , AllocatedResources_(proto.allocated_resources())
    , RegisteredResources_(proto.registered_resources().begin(), proto.registered_resources().end())
    , Generation_(proto.generation())
    , SchemaOperationQuotas_(proto.schema_operation_quotas())
    , DatabaseQuotas_(proto.database_quotas())
    , ScaleRecommenderPolicies_(proto.scale_recommender_policies())
    , Attributes_(proto.attributes().begin(), proto.attributes().end())
    , Proto_(std::make_shared<Ydb::Cms::GetDatabaseStatusResult>(proto))
{
    NIssue::IssuesFromMessage(proto.issues(), ResourceIssues_);
    switch (proto.resources_kind_case()) {
        case Ydb::Cms::GetDatabaseStatusResult::kRequiredResources:
            ResourcesKind_ = TResources(proto.required_resources());
            break;
        case Ydb::Cms::GetDatabaseStatusResult::kRequiredSharedResources:
            ResourcesKind_ = TSharedResources(proto.required_shared_resources());
            break;
        case Ydb::Cms::GetDatabaseStatusResult::kServerlessResources:
            ResourcesKind_ = proto.serverless_resources();
            break;
        case Ydb::Cms::GetDatabaseStatusResult::RESOURCES_KIND_NOT_SET:
            ResourcesKind_ = std::monostate();
            break;
    }
}

const std::string& TGetDatabaseStatusResult::GetPath() const {
    return Path_;
}

EState TGetDatabaseStatusResult::GetState() const {
    return State_;
}

const TResourcesKind& TGetDatabaseStatusResult::GetResourcesKind() const {
    return ResourcesKind_;
}

const TResources& TGetDatabaseStatusResult::GetAllocatedResources() const {
    return AllocatedResources_;
}

const std::vector<TAllocatedComputationalUnit>& TGetDatabaseStatusResult::GetRegisteredResources() const {
    return RegisteredResources_;
}

std::uint64_t TGetDatabaseStatusResult::GetGeneration() const {
    return Generation_;
}

const TSchemaOperationQuotas& TGetDatabaseStatusResult::GetSchemaOperationQuotas() const {
    return SchemaOperationQuotas_;
}

const TDatabaseQuotas& TGetDatabaseStatusResult::GetDatabaseQuotas() const {
    return DatabaseQuotas_;
}

const TScaleRecommenderPolicies& TGetDatabaseStatusResult::GetScaleRecommenderPolicies() const {
    return ScaleRecommenderPolicies_;
}

const TAttributes& TGetDatabaseStatusResult::GetAttributes() const {
    return Attributes_;
}

const NIssue::TIssues& TGetDatabaseStatusResult::GetResourceIssues() const {
    return ResourceIssues_;
}

void TGetDatabaseStatusResult::SerializeTo(Ydb::Cms::CreateDatabaseRequest& request) const {
    request.set_path(Path_);
    *request.mutable_attributes() = Proto_->attributes();
    SerializeToImpl(ResourcesKind_, SchemaOperationQuotas_, Proto_->has_database_quotas() ? &DatabaseQuotas_ : nullptr,
        ScaleRecommenderPolicies_, /*replace=*/true, request);
}

void TGetDatabaseStatusResult::SerializeTo(Ydb::Cms::GetDatabaseStatusResult& response) const {
    response.CopyFrom(*Proto_);
}

TDatabaseOptions::TDatabaseOptions(const Ydb::Cms::DatabaseOptions& proto)
    : DisableTxService(proto.disable_tx_service())
    , DisableExternalSubdomain(proto.disable_external_subdomain())
    , PlanResolution(proto.plan_resolution())
    , Coordinators(proto.coordinators())
    , Mediators(proto.mediators())
{}

void TDatabaseOptions::SerializeTo(Ydb::Cms::DatabaseOptions& proto) const {
    proto.set_disable_tx_service(DisableTxService);
    proto.set_disable_external_subdomain(DisableExternalSubdomain);
    proto.set_plan_resolution(PlanResolution);
    proto.set_coordinators(Coordinators);
    proto.set_mediators(Mediators);
}

TAlterDatabaseSettings::TAlterDatabaseSettings(const Ydb::Cms::AlterDatabaseRequest& request)
    : AlterAttributes_(request.alter_attributes().begin(), request.alter_attributes().end())
    , StorageUnitsToAdd_(request.storage_units_to_add().begin(), request.storage_units_to_add().end())
    , StorageUnitsToRemove_(request.storage_units_to_remove().begin(), request.storage_units_to_remove().end())
    , IdempotencyKey_(request.idempotency_key())
    , ExpectedGeneration_(request.generation())
    , SourceProto_(std::make_shared<Ydb::Cms::AlterDatabaseRequest>(request))
{
    if (request.has_database_quotas()) {
        DatabaseQuotas_.emplace(request.database_quotas());
    }
}

void TAlterDatabaseSettings::SerializeTo(Ydb::Cms::AlterDatabaseRequest& request) const {
    if (SourceProto_) {
        auto changes = *SourceProto_;
        changes.set_path(request.path());
        changes.set_allocated_operation_params(request.release_operation_params());
        request.Swap(&changes);
        request.clear_alter_attributes();
        request.clear_database_quotas();
    }
    if (SourceProto_ || !StorageUnitsToAdd_.empty()) {
        SerializeUnits(StorageUnitsToAdd_, *request.mutable_storage_units_to_add());
    }
    if (SourceProto_ || !StorageUnitsToRemove_.empty()) {
        SerializeUnits(StorageUnitsToRemove_, *request.mutable_storage_units_to_remove());
    }
    if (DatabaseQuotas_) {
        DatabaseQuotas_->SerializeTo(*request.mutable_database_quotas());
    }
    if (IdempotencyKey_) {
        request.set_idempotency_key(*IdempotencyKey_);
    }
    if (ExpectedGeneration_) {
        request.set_generation(*ExpectedGeneration_);
    }
    for (const auto& [name, value] : AlterAttributes_) {
        (*request.mutable_alter_attributes())[name] = value;
    }
}

TCreateDatabaseSettings::TCreateDatabaseSettings(const Ydb::Cms::CreateDatabaseRequest& request)
    : SchemaOperationQuotas_(request.schema_operation_quotas())
    , DatabaseQuotas_(request.database_quotas())
    , ScaleRecommenderPolicies_(request.scale_recommender_policies())
    , Attributes_(request.attributes().begin(), request.attributes().end())
    , IdempotencyKey_(request.idempotency_key())
    , HasDatabaseQuotas_(request.has_database_quotas())
    , FromRequest_(true)
{
    if (request.has_options()) {
        Options_.emplace(request.options());
    }
    if (request.has_resources()) {
        ResourcesKind_ = TResources(request.resources());
    } else if (request.has_shared_resources()) {
        ResourcesKind_ = TSharedResources(request.shared_resources());
    } else if (request.has_serverless_resources()) {
        ResourcesKind_ = request.serverless_resources();
    }
}

TCreateDatabaseSettings& TCreateDatabaseSettings::DatabaseQuotas(const TDatabaseQuotas& value) {
    DatabaseQuotas_ = value;
    HasDatabaseQuotas_ = true;
    return *this;
}

void TCreateDatabaseSettings::SerializeTo(Ydb::Cms::CreateDatabaseRequest& request) const {
    const bool hasQuotas = HasDatabaseQuotas_ || DatabaseQuotas_.HasValues();
    SerializeToImpl(ResourcesKind_, SchemaOperationQuotas_, hasQuotas ? &DatabaseQuotas_ : nullptr,
        ScaleRecommenderPolicies_, FromRequest_, request);
    if (Options_) {
        Options_->SerializeTo(*request.mutable_options());
    } else if (FromRequest_) {
        request.clear_options();
    }
    if (FromRequest_) {
        request.clear_attributes();
    }
    for (const auto& [name, value] : Attributes_) {
        (*request.mutable_attributes())[name] = value;
    }
    if (IdempotencyKey_) {
        request.set_idempotency_key(*IdempotencyKey_);
    }
}

TDescribeDatabaseOptionsResult::TDescribeDatabaseOptionsResult(TStatus&& status, Ydb::Cms::DescribeDatabaseOptionsResult&& proto)
    : TStatus(std::move(status))
    , Proto_(std::make_shared<Ydb::Cms::DescribeDatabaseOptionsResult>(std::move(proto)))
{
    for (const auto& unit : Proto_->storage_units()) {
        StorageUnits_.push_back({unit.kind(), {unit.labels().begin(), unit.labels().end()}});
    }
    for (const auto& zone : Proto_->availability_zones()) {
        AvailabilityZones_.push_back({zone.name(), {zone.labels().begin(), zone.labels().end()}});
    }
    for (const auto& unit : Proto_->computational_units()) {
        ComputationalUnits_.push_back({unit.kind(), {unit.labels().begin(), unit.labels().end()},
            {unit.allowed_availability_zones().begin(), unit.allowed_availability_zones().end()}});
    }
}

const std::vector<TDescribeDatabaseOptionsResult::TStorageUnit>& TDescribeDatabaseOptionsResult::GetStorageUnits() const {
    return StorageUnits_;
}

const std::vector<TDescribeDatabaseOptionsResult::TAvailabilityZone>& TDescribeDatabaseOptionsResult::GetAvailabilityZones() const {
    return AvailabilityZones_;
}

const std::vector<TDescribeDatabaseOptionsResult::TComputationalUnit>& TDescribeDatabaseOptionsResult::GetComputationalUnits() const {
    return ComputationalUnits_;
}

const Ydb::Cms::DescribeDatabaseOptionsResult& TDescribeDatabaseOptionsResult::GetProto() const {
    return *Proto_;
}

class TCmsClient::TImpl : public TClientImplCommon<TCmsClient::TImpl> {
public:
    TImpl(std::shared_ptr<TGRpcConnectionsImpl>&& connections, const TCommonClientSettings& settings)
        : TClientImplCommon(std::move(connections), settings)
    { }

    TAsyncListDatabasesResult ListDatabases(const TListDatabasesSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Cms::ListDatabasesRequest>(settings);

        auto promise = NThreading::NewPromise<TListDatabasesResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                Ydb::Cms::ListDatabasesResult result;
                if (any) {
                    any->UnpackTo(&result);
                }
                TListDatabasesResult val{TStatus(std::move(status)), result};
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<Ydb::Cms::V1::CmsService, Ydb::Cms::ListDatabasesRequest, Ydb::Cms::ListDatabasesResponse>(
            std::move(request),
            extractor,
            &Ydb::Cms::V1::CmsService::Stub::AsyncListDatabases,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    TAsyncGetDatabaseStatusResult GetDatabaseStatus(const std::string& path, const TGetDatabaseStatusSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Cms::GetDatabaseStatusRequest>(settings);
        request.set_path(path);

        auto promise = NThreading::NewPromise<TGetDatabaseStatusResult>();

        auto extractor = [promise]
            (google::protobuf::Any* any, TPlainStatus status) mutable {
                Ydb::Cms::GetDatabaseStatusResult result;
                if (any) {
                    any->UnpackTo(&result);
                }
                TGetDatabaseStatusResult val{TStatus(std::move(status)), result};
                promise.SetValue(std::move(val));
            };

        Connections_->RunDeferred<Ydb::Cms::V1::CmsService, Ydb::Cms::GetDatabaseStatusRequest, Ydb::Cms::GetDatabaseStatusResponse>(
            std::move(request),
            extractor,
            &Ydb::Cms::V1::CmsService::Stub::AsyncGetDatabaseStatus,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));

        return promise.GetFuture();
    }

    TAsyncStatus CreateDatabase(const std::string& path, const TCreateDatabaseSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Cms::CreateDatabaseRequest>(settings);
        request.set_path(path);
        settings.SerializeTo(request);

        return RunSimple<Ydb::Cms::V1::CmsService, Ydb::Cms::CreateDatabaseRequest, Ydb::Cms::CreateDatabaseResponse>(
            std::move(request),
            &Ydb::Cms::V1::CmsService::Stub::AsyncCreateDatabase,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus AlterDatabase(const std::string& path, const TAlterDatabaseSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Cms::AlterDatabaseRequest>(settings);
        request.set_path(path);
        settings.SerializeTo(request);

        return RunSimple<Ydb::Cms::V1::CmsService, Ydb::Cms::AlterDatabaseRequest, Ydb::Cms::AlterDatabaseResponse>(
            std::move(request),
            &Ydb::Cms::V1::CmsService::Stub::AsyncAlterDatabase,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncStatus RemoveDatabase(const std::string& path, const TRemoveDatabaseSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Cms::RemoveDatabaseRequest>(settings);
        request.set_path(path);
        // Polling GetOperation through the database being removed can fail after
        // a successful removal. Ask the server to return the final status instead.
        request.mutable_operation_params()->set_operation_mode(Ydb::Operations::OperationParams::SYNC);
        return RunSimple<Ydb::Cms::V1::CmsService, Ydb::Cms::RemoveDatabaseRequest, Ydb::Cms::RemoveDatabaseResponse>(
            std::move(request),
            &Ydb::Cms::V1::CmsService::Stub::AsyncRemoveDatabase,
            TRpcRequestSettings::Make(settings));
    }

    TAsyncDescribeDatabaseOptionsResult DescribeDatabaseOptions(const TDescribeDatabaseOptionsSettings& settings) {
        auto request = MakeOperationRequest<Ydb::Cms::DescribeDatabaseOptionsRequest>(settings);
        auto promise = NThreading::NewPromise<TDescribeDatabaseOptionsResult>();
        auto extractor = [promise](google::protobuf::Any* any, TPlainStatus status) mutable {
            Ydb::Cms::DescribeDatabaseOptionsResult result;
            const auto& payload = any ? *any : google::protobuf::Any::default_instance();
            if (status.Ok() && !payload.UnpackTo(&result)) {
                status.Status = EStatus::CLIENT_INTERNAL_ERROR;
                status.Issues.AddIssue(NIssue::TIssue("Invalid DescribeDatabaseOptions response"));
            }
            promise.SetValue(TDescribeDatabaseOptionsResult(TStatus(std::move(status)), std::move(result)));
        };
        Connections_->RunDeferred<Ydb::Cms::V1::CmsService, Ydb::Cms::DescribeDatabaseOptionsRequest, Ydb::Cms::DescribeDatabaseOptionsResponse>(
            std::move(request),
            extractor,
            &Ydb::Cms::V1::CmsService::Stub::AsyncDescribeDatabaseOptions,
            DbDriverState_,
            INITIAL_DEFERRED_CALL_DELAY,
            TRpcRequestSettings::Make(settings));
        return promise.GetFuture();
    }
};

TCmsClient::TCmsClient(const TDriver& driver, const TCommonClientSettings& settings)
    : Impl_(new TImpl(CreateInternalInterface(driver), settings))
{}

TAsyncListDatabasesResult TCmsClient::ListDatabases(const TListDatabasesSettings& settings) {
    return Impl_->ListDatabases(settings);
}

TAsyncGetDatabaseStatusResult TCmsClient::GetDatabaseStatus(
    const std::string& path,
    const TGetDatabaseStatusSettings& settings)
{
    return Impl_->GetDatabaseStatus(path, settings);
}

TAsyncStatus TCmsClient::CreateDatabase(
    const std::string& path,
    const TCreateDatabaseSettings& settings)
{
    return Impl_->CreateDatabase(path, settings);
}

TAsyncStatus TCmsClient::AlterDatabase(
    const std::string& path,
    const TAlterDatabaseSettings& settings)
{
    return Impl_->AlterDatabase(path, settings);
}

TAsyncStatus TCmsClient::RemoveDatabase(const std::string& path, const TRemoveDatabaseSettings& settings) {
    return Impl_->RemoveDatabase(path, settings);
}

TAsyncDescribeDatabaseOptionsResult TCmsClient::DescribeDatabaseOptions(const TDescribeDatabaseOptionsSettings& settings) {
    return Impl_->DescribeDatabaseOptions(settings);
}

} // namespace NYdb::NCms
