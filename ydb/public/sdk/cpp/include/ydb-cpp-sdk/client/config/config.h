#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/common_client/settings.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/driver/driver.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status/status.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/request_settings.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/ydb.h>

#include <memory>
#include <string>

namespace NYdb::inline Dev::NConfig {

struct TReplaceConfigSettings : public NYdb::TOperationRequestSettings<TReplaceConfigSettings> {
    FLUENT_SETTING_FLAG(DryRun);
    FLUENT_SETTING_FLAG(AllowUnknownFields);
    FLUENT_SETTING_FLAG(BypassChecks);
};

enum class EFetchAllConfigsTransform {
    NONE,
    DETACH_STORAGE_CONFIG_SECTION,
    ATTACH_STORAGE_CONFIG_SECTION,
    ADD_BLOB_STORAGE_AND_DOMAINS_CONFIG,
    ADD_EXPLICIT_SECTIONS,
};

struct TFetchAllConfigsSettings : public NYdb::TOperationRequestSettings<TFetchAllConfigsSettings> {
    FLUENT_SETTING_DEFAULT(EFetchAllConfigsTransform, Transform, EFetchAllConfigsTransform::NONE);
};

struct TBootstrapClusterSettings : public NYdb::TOperationRequestSettings<TBootstrapClusterSettings> {
    FLUENT_SETTING_FLAG(AllowUnknownFields);
};

struct TMainConfigIdentity {
    std::uint64_t Version;
    std::string Cluster;
};

struct TStorageConfigIdentity {
    std::uint64_t Version;
    std::string Cluster;
};

struct TDatabaseConfigIdentity {
    std::uint64_t Version;
    std::string Cluster;
    std::string Database;
};

using TIdentityTypes = std::variant<
      std::monostate
    , TMainConfigIdentity
    , TStorageConfigIdentity
    , TDatabaseConfigIdentity
    >;

struct TConfig {
    TIdentityTypes Identity;
    std::string Config;
};

struct TFetchConfigResult : public TStatus {
    TFetchConfigResult(
            TStatus&& status,
            std::vector<TConfig>&& configs,
            bool transient)
        : TStatus(std::move(status))
        , Configs_(std::move(configs))
        , Transient_(transient)
    {}

    const std::vector<TConfig>& GetConfigs() const {
        return Configs_;
    }

    bool Transient() const {
        return Transient_;
    }

private:
    std::vector<TConfig> Configs_;
    bool Transient_;
};

using TAsyncFetchConfigResult = NThreading::TFuture<TFetchConfigResult>;

class TConfigClient {
public:
    explicit TConfigClient(const TDriver& driver, const TCommonClientSettings& settings = {});

    ~TConfigClient();

    // Replace config
    TAsyncStatus ReplaceConfig(
        const std::string& mainConfig,
        const TReplaceConfigSettings& settings = {});

    // Replace config
    TAsyncStatus ReplaceConfig(
        const std::string& mainConfig,
        const std::string& storageConfig,
        const TReplaceConfigSettings& settings = {});

    // Replace config
    TAsyncStatus ReplaceConfigDisableDedicatedStorageSection(
        const std::string& mainConfig,
        const TReplaceConfigSettings& settings = {});

    // Replace config
    TAsyncStatus ReplaceConfigEnableDedicatedStorageSection(
        const std::string& mainConfig,
        const std::string& storageConfig,
        const TReplaceConfigSettings& settings = {});

    // Validate a main config without applying changes, regardless of the DryRun setting.
    TAsyncStatus ValidateConfig(
        const std::string& mainConfig,
        const TReplaceConfigSettings& settings = {});

    // Fetch current cluster storage config
    TAsyncFetchConfigResult FetchAllConfigs(const TFetchAllConfigsSettings& settings = {});

    // Fetch current cluster storage config for node startup.
    // An empty host list skips waiting for the requestor to appear in the config.
    TAsyncFetchConfigResult FetchAllConfigs(const std::vector<std::string>& requestor_host_options,
        std::int32_t requestor_port,
        const TFetchAllConfigsSettings& settings = {});

    // Bootstrap cluster with automatic configuration
    TAsyncStatus BootstrapCluster(
        const std::string& selfAssemblyUUID,
        const TBootstrapClusterSettings& settings = {});

private:
    class TImpl;

    std::unique_ptr<TImpl> Impl_;
};

}
