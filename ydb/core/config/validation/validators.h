#pragma once

#include <ydb/core/protos/config.pb.h>

#include <vector>

namespace NKikimrProto {

class TAuthConfig;

} // NKikimrProto

namespace NKikimr::NConfig {

enum class EValidationResult {
    Ok,
    Warn,
    Error,
};

struct TPDiskKey {
    ui32 NodeId;
    ui32 PDiskId;

    auto operator<=>(const TPDiskKey&) const = default;
};

struct TVDiskKey {
    ui32 NodeId;
    ui32 PDiskId;
    ui32 VDiskSlotId;

    auto operator<=>(const TVDiskKey&) const = default;
};

EValidationResult ValidateStaticGroup(
    const NKikimrConfig::TAppConfig& current,
    const NKikimrConfig::TAppConfig& proposed,
    std::vector<TString>& msg);

EValidationResult ValidateStateStorageConfig(
    const NKikimrConfig::TAppConfig& proposed,
    std::vector<TString>& msg);

TString ValidateStateStorageConfigSelection(const NKikimrConfig::TStateStorageConfig& config);

EValidationResult ValidateAuthConfig(
    const NKikimrProto::TAuthConfig& authConfig,
    std::vector<TString>& msg);

EValidationResult ValidateColumnShardConfig(
    const NKikimrConfig::TColumnShardConfig& columnShardConfig,
    std::vector<TString>& msg);

EValidationResult ValidateCompositeConveyorConfig(
    const NKikimrConfig::TCompositeConveyorConfig& compositeConveyorConfig,
    std::vector<TString>& msg);

EValidationResult ValidateMonitoringConfig(
    const NKikimrConfig::TAppConfig& config,
    std::vector<TString>& msg);

EValidationResult ValidateClientCertificateAuthorization(
    const NKikimrConfig::TAppConfig& config,
    std::vector<TString>& msg);

EValidationResult ValidateDatabaseConfig(
    const NKikimrConfig::TAppConfig& config,
    std::vector<TString>& msg);

enum class EConfigValidationMode {
    Proposed,
    Startup,
};

EValidationResult ValidateConfig(
    const NKikimrConfig::TAppConfig& config,
    std::vector<TString>& msg,
    EConfigValidationMode mode = EConfigValidationMode::Proposed);

TString ValidateStateStorageConfigLayout(const char* name, const NKikimrConfig::TStateStorageConfig& config);

TString ValidateStateStorageConfig(
    const char* name, const NKikimrConfig::TStateStorageConfig& oldSSConfig,
    const NKikimrConfig::TStateStorageConfig& newSSConfig,
    bool allowRingGroupReassignment = false);

} // namespace NKikimr::NConfig
