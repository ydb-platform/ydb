#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace Ydb::Cms {
    class CreateDatabaseRequest;
    class AlterDatabaseRequest;
    class ListDatabasesResult;
    class GetDatabaseStatusResult;
    class DescribeDatabaseOptionsResult;

    class StorageUnits;
    class ComputationalUnits;
    class AllocatedComputationalUnit;
    class ServerlessResources;
    class Resources;
    class DatabaseOptions;
    class SchemaOperationQuotas;
    class SchemaOperationQuotas_LeakyBucket;
    class DatabaseQuotas;
    class DatabaseQuotas_StorageQuotas;
    class ScaleRecommenderPolicies;
    class ScaleRecommenderPolicies_ScaleRecommenderPolicy;
    class ScaleRecommenderPolicies_ScaleRecommenderPolicy_TargetTrackingPolicy;
} // namespace Ydb::Cms

namespace NYdb::inline Dev::NCms {

struct TListDatabasesSettings : public TOperationRequestSettings<TListDatabasesSettings> {};

class TListDatabasesResult : public TStatus {
public:
    TListDatabasesResult(TStatus&& status, const Ydb::Cms::ListDatabasesResult& proto);
    const std::vector<std::string>& GetPaths() const;
private:
    std::vector<std::string> Paths_;
};

using TAsyncListDatabasesResult = NThreading::TFuture<TListDatabasesResult>;

struct TGetDatabaseStatusSettings : public TOperationRequestSettings<TGetDatabaseStatusSettings> {};

enum class EState {
    StateUnspecified = 0,
    Creating = 1,
    Running = 2,
    Removing = 3,
    PendingResources = 4,
    Configuring = 5,
    RemovingStorageUnits = 6,
};

struct TStorageUnits {
    TStorageUnits() = default;
    TStorageUnits(const Ydb::Cms::StorageUnits& proto);

    void SerializeTo(Ydb::Cms::StorageUnits& proto) const;

    std::string UnitKind;
    std::uint64_t Count = 0;

private:
    std::shared_ptr<const Ydb::Cms::StorageUnits> SourceProto_;
};

struct TComputationalUnits {
    TComputationalUnits() = default;
    TComputationalUnits(const Ydb::Cms::ComputationalUnits& proto);

    std::string UnitKind;
    std::string AvailabilityZone;
    std::uint64_t Count = 0;
};

struct TAllocatedComputationalUnit {
    TAllocatedComputationalUnit() = default;
    TAllocatedComputationalUnit(const Ydb::Cms::AllocatedComputationalUnit& proto);

    std::string Host;
    std::uint32_t Port = 0;
    std::string UnitKind;
};

struct TResources {
    TResources() = default;
    TResources(const Ydb::Cms::Resources& proto);

    std::vector<TStorageUnits> StorageUnits;
    std::vector<TComputationalUnits> ComputationalUnits;
};

struct TSharedResources : public TResources {
    using TResources::TResources;
};

struct TServerlessResources {
    TServerlessResources() = default;
    TServerlessResources(const Ydb::Cms::ServerlessResources& proto);

    std::string SharedDatabasePath;
};

struct TSchemaOperationQuotas {
    struct TLeakyBucket {
        TLeakyBucket() = default;
        TLeakyBucket(const Ydb::Cms::SchemaOperationQuotas_LeakyBucket& proto);

        double BucketSize = 1;
        std::uint64_t BucketSeconds = 2;
    };

    TSchemaOperationQuotas() = default;
    TSchemaOperationQuotas(const Ydb::Cms::SchemaOperationQuotas& proto);

    std::vector<TLeakyBucket> LeakyBucketQuotas;
};

struct TDatabaseQuotas {
    struct TStorageQuotas {
        TStorageQuotas() = default;
        TStorageQuotas(const Ydb::Cms::DatabaseQuotas_StorageQuotas& proto);

        std::string UnitKind;
        std::uint64_t DataSizeHardQuota = 0;
        std::uint64_t DataSizeSoftQuota = 0;

    private:
        friend struct TDatabaseQuotas;
        std::shared_ptr<const Ydb::Cms::DatabaseQuotas_StorageQuotas> SourceProto_;
    };

    TDatabaseQuotas() = default;
    TDatabaseQuotas(const Ydb::Cms::DatabaseQuotas& proto);

    void SerializeTo(Ydb::Cms::DatabaseQuotas& proto) const;

    std::uint64_t DataSizeHardQuota = 0;
    std::uint64_t DataSizeSoftQuota = 0;
    std::uint64_t DataStreamShardsQuota = 0;
    std::uint64_t DataStreamReservedStorageQuota = 0;
    std::uint32_t TtlMinRunInternalSeconds = 0;
    std::vector<TStorageQuotas> StorageQuotas;

private:
    friend struct TCreateDatabaseSettings;
    bool HasValues() const;

    // Keep unrecognized fields on read-modify-write updates of an existing quota.
    std::shared_ptr<const Ydb::Cms::DatabaseQuotas> SourceProto_;
};

struct TTargetTrackingPolicy {
    using TAverageCpuUtilizationPercent = std::uint32_t;

    TTargetTrackingPolicy() = default;
    TTargetTrackingPolicy(const Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy_TargetTrackingPolicy& proto);

    std::variant<std::monostate, TAverageCpuUtilizationPercent> Target;
};

struct TScaleRecommenderPolicy {
    TScaleRecommenderPolicy() = default;
    TScaleRecommenderPolicy(const Ydb::Cms::ScaleRecommenderPolicies_ScaleRecommenderPolicy& proto);

    std::variant<std::monostate, TTargetTrackingPolicy> Policy;
};

struct TScaleRecommenderPolicies {
    TScaleRecommenderPolicies() = default;
    TScaleRecommenderPolicies(const Ydb::Cms::ScaleRecommenderPolicies& proto);

    std::vector<TScaleRecommenderPolicy> Policies;
};

using TResourcesKind = std::variant<std::monostate, TResources, TSharedResources, TServerlessResources>;
using TAttributes = std::map<std::string, std::string>;

class TGetDatabaseStatusResult : public TStatus {
public:
    TGetDatabaseStatusResult(TStatus&& status, const Ydb::Cms::GetDatabaseStatusResult& proto);

    const std::string& GetPath() const;
    EState GetState() const;
    const TResourcesKind& GetResourcesKind() const;
    const TResources& GetAllocatedResources() const;
    const std::vector<TAllocatedComputationalUnit>& GetRegisteredResources() const;
    std::uint64_t GetGeneration() const;
    const TSchemaOperationQuotas& GetSchemaOperationQuotas() const;
    const TDatabaseQuotas& GetDatabaseQuotas() const;
    const TScaleRecommenderPolicies& GetScaleRecommenderPolicies() const;
    const TAttributes& GetAttributes() const;
    const NIssue::TIssues& GetResourceIssues() const;

    // Fills CreateDatabaseRequest proto from this database status
    void SerializeTo(Ydb::Cms::CreateDatabaseRequest& request) const;
    void SerializeTo(Ydb::Cms::GetDatabaseStatusResult& response) const;

private:
    std::string Path_;
    EState State_;
    TResourcesKind ResourcesKind_;
    TResources AllocatedResources_;
    std::vector<TAllocatedComputationalUnit> RegisteredResources_;
    std::uint64_t Generation_;
    TSchemaOperationQuotas SchemaOperationQuotas_;
    TDatabaseQuotas DatabaseQuotas_;
    TScaleRecommenderPolicies ScaleRecommenderPolicies_;
    TAttributes Attributes_;
    NIssue::TIssues ResourceIssues_;
    std::shared_ptr<const Ydb::Cms::GetDatabaseStatusResult> Proto_;
};

using TAsyncGetDatabaseStatusResult = NThreading::TFuture<TGetDatabaseStatusResult>;

struct TDatabaseOptions {
    TDatabaseOptions() = default;
    explicit TDatabaseOptions(const Ydb::Cms::DatabaseOptions& proto);

    void SerializeTo(Ydb::Cms::DatabaseOptions& proto) const;

    bool DisableTxService = false;
    bool DisableExternalSubdomain = false;
    std::uint32_t PlanResolution = 0;
    std::uint32_t Coordinators = 0;
    std::uint32_t Mediators = 0;
};

struct TCreateDatabaseSettings : public TOperationRequestSettings<TCreateDatabaseSettings> {
    TCreateDatabaseSettings() = default;
    explicit TCreateDatabaseSettings(const Ydb::Cms::CreateDatabaseRequest& request);

    // Default-constructed settings update only supplied fields and individual attribute keys.
    // Settings constructed from a request replace the configuration, keeping the destination path and operation parameters.
    void SerializeTo(Ydb::Cms::CreateDatabaseRequest& request) const;

    FLUENT_SETTING(TResourcesKind, ResourcesKind);
    FLUENT_SETTING(TSchemaOperationQuotas, SchemaOperationQuotas);
    // Retain the original field type and distinguish an explicit all-zero quota from omission.
    TDatabaseQuotas DatabaseQuotas_;
    TCreateDatabaseSettings& DatabaseQuotas(const TDatabaseQuotas& value);
    FLUENT_SETTING(TScaleRecommenderPolicies, ScaleRecommenderPolicies);
    FLUENT_SETTING_OPTIONAL(TDatabaseOptions, Options);
    FLUENT_SETTING(TAttributes, Attributes);
    FLUENT_SETTING_OPTIONAL(std::string, IdempotencyKey);

private:
    bool HasDatabaseQuotas_ = false;
    bool FromRequest_ = false;
};

struct TAlterDatabaseSettings : public TOperationRequestSettings<TAlterDatabaseSettings> {
    TAlterDatabaseSettings() = default;
    // Preserves all changes, including those without a corresponding SDK setting.
    // The target path and operation parameters come from the destination request.
    explicit TAlterDatabaseSettings(const Ydb::Cms::AlterDatabaseRequest& request);

    // Default-constructed settings apply individual attribute keys, nonempty lists and explicitly set values.
    // Construct from a request to replace its changes, including clearing lists or quotas.
    void SerializeTo(Ydb::Cms::AlterDatabaseRequest& request) const;

    // Empty value drops the attribute.
    FLUENT_SETTING(TAttributes, AlterAttributes);
    FLUENT_SETTING(std::vector<TStorageUnits>, StorageUnitsToAdd);
    FLUENT_SETTING(std::vector<TStorageUnits>, StorageUnitsToRemove);
    FLUENT_SETTING_OPTIONAL(TDatabaseQuotas, DatabaseQuotas);
    FLUENT_SETTING_OPTIONAL(std::string, IdempotencyKey);
    // A nonzero value guards the update against concurrent changes.
    FLUENT_SETTING_OPTIONAL(std::uint64_t, ExpectedGeneration);

private:
    std::shared_ptr<const Ydb::Cms::AlterDatabaseRequest> SourceProto_;
};

struct TRemoveDatabaseSettings : public TOperationRequestSettings<TRemoveDatabaseSettings> {
    // Ask the server to wait for completion instead of polling GetOperation from the client.
    FLUENT_SETTING_FLAG(UseSyncMode);
};
struct TDescribeDatabaseOptionsSettings : public TOperationRequestSettings<TDescribeDatabaseOptionsSettings> {};

class TDescribeDatabaseOptionsResult : public TStatus {
public:
    TDescribeDatabaseOptionsResult(TStatus&& status, Ydb::Cms::DescribeDatabaseOptionsResult&& proto);
    struct TStorageUnit {
        std::string Kind;
        std::map<std::string, std::string> Labels;
    };

    struct TAvailabilityZone {
        std::string Name;
        std::map<std::string, std::string> Labels;
    };

    struct TComputationalUnit {
        std::string Kind;
        std::map<std::string, std::string> Labels;
        std::vector<std::string> AllowedAvailabilityZones;
    };

    const std::vector<TStorageUnit>& GetStorageUnits() const;
    const std::vector<TAvailabilityZone>& GetAvailabilityZones() const;
    const std::vector<TComputationalUnit>& GetComputationalUnits() const;
    const Ydb::Cms::DescribeDatabaseOptionsResult& GetProto() const;

private:
    std::shared_ptr<const Ydb::Cms::DescribeDatabaseOptionsResult> Proto_;
    std::vector<TStorageUnit> StorageUnits_;
    std::vector<TAvailabilityZone> AvailabilityZones_;
    std::vector<TComputationalUnit> ComputationalUnits_;
};

using TAsyncDescribeDatabaseOptionsResult = NThreading::TFuture<TDescribeDatabaseOptionsResult>;

class TCmsClient {
public:
    explicit TCmsClient(const TDriver& driver, const TCommonClientSettings& settings = TCommonClientSettings());

    TAsyncListDatabasesResult ListDatabases(const TListDatabasesSettings& settings = TListDatabasesSettings());
    TAsyncGetDatabaseStatusResult GetDatabaseStatus(const std::string& path,
        const TGetDatabaseStatusSettings& settings = TGetDatabaseStatusSettings());
    TAsyncStatus CreateDatabase(const std::string& path,
        const TCreateDatabaseSettings& settings = TCreateDatabaseSettings());
    TAsyncStatus AlterDatabase(const std::string& path,
        const TAlterDatabaseSettings& settings = TAlterDatabaseSettings());
    TAsyncStatus RemoveDatabase(const std::string& path,
        const TRemoveDatabaseSettings& settings = TRemoveDatabaseSettings());
    TAsyncDescribeDatabaseOptionsResult DescribeDatabaseOptions(
        const TDescribeDatabaseOptionsSettings& settings = TDescribeDatabaseOptionsSettings());
private:
    class TImpl;
    std::shared_ptr<TImpl> Impl_;
};

} // namespace NYdb::inline Dev::NCms
