#include "validators.h"

#include <ydb/core/base/statestorage.h>
#include <ydb/core/blobstorage/base/infer_pdisk_slot_count_settings.h>
#include <ydb/core/blobstorage/base/pdisk_config_validation.h>
#include <ydb/core/config/protos/marker.pb.h>
#include <ydb/core/path_aliasing/path_normalizer.h>
#include <ydb/core/protos/blobstorage.pb.h>
#include <ydb/core/protos/blobstorage_base.pb.h>
#include <ydb/core/protos/blobstorage_disk.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/util/pb.h>

#include <library/cpp/logger/priority.h>
#include <library/cpp/protobuf/json/util.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash_set.h>
#include <util/generic/xrange.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>

#include <map>
#include <set>

namespace NKikimr::NConfig {

#define CHECK_ERR(x, err) if (!(x)) { \
    msg = std::vector<TString>{err};      \
    return EValidationResult::Error;  \
} Y_SEMICOLON_GUARD

#define CHECK_WARN(x, warn) if (!(x)) { \
    msg.push_back(warn); \
} Y_SEMICOLON_GUARD

bool IsSame(const NKikimrBlobStorage::TVDiskLocation& lhs, const NKikimrBlobStorage::TVDiskLocation& rhs) {
    return
        lhs.GetNodeID() == rhs.GetNodeID() &&
        lhs.GetPDiskID() == rhs.GetPDiskID() &&
        lhs.GetVDiskSlotID() == rhs.GetVDiskSlotID() &&
        lhs.GetPDiskGuid() == rhs.GetPDiskGuid();
}

bool IsSame(const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& lhs, const NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk& rhs) {
    return
        lhs.GetPath() == rhs.GetPath() &&
        lhs.GetPDiskGuid() == rhs.GetPDiskGuid() &&
        lhs.GetPDiskCategory() == rhs.GetPDiskCategory() &&
        lhs.GetNodeID() == rhs.GetNodeID() &&
        lhs.GetPDiskID() == rhs.GetPDiskID();
}

bool IsSame(const NKikimrBlobStorage::TVDiskID& lhs, const NKikimrBlobStorage::TVDiskID& rhs) {
    return
        lhs.GetGroupID() == rhs.GetGroupID() &&
        lhs.GetGroupGeneration() == rhs.GetGroupGeneration() &&
        lhs.GetRing() == rhs.GetRing() &&
        lhs.GetDomain() == rhs.GetDomain() &&
        lhs.GetVDisk() == rhs.GetVDisk();
}

bool IsSame(const NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk& lhs, const NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk& rhs) {
    return
        IsSame(lhs.GetVDiskID(), rhs.GetVDiskID()) && IsSame(lhs.GetVDiskLocation(), rhs.GetVDiskLocation());
}

EValidationResult ValidateStaticGroup(const NKikimrConfig::TAppConfig& current, const NKikimrConfig::TAppConfig& proposed, std::vector<TString>& msg) {
    const auto& currentBsConfig = current.GetBlobStorageConfig();
    const auto& proposedBsConfig = proposed.GetBlobStorageConfig();

    const auto& currentServiceSet = currentBsConfig.GetServiceSet();
    const auto& proposedServiceSet = proposedBsConfig.GetServiceSet();

    size_t locMismatchCount = 0;

    std::map<TPDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk> curPDisks;
    for (const auto& pdisk : currentServiceSet.GetPDisks()) {
        auto [it, assigned] = curPDisks.insert_or_assign(TPDiskKey{pdisk.GetNodeID(), pdisk.GetPDiskID()}, pdisk);
        CHECK_ERR(assigned, "Duplicate pdisk in current config");
    }

    std::map<TPDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TPDisk> proposedPDisks;
    for (const auto& pdisk : proposedServiceSet.GetPDisks()) {
        auto [it, assigned] = proposedPDisks.insert_or_assign(TPDiskKey{pdisk.GetNodeID(), pdisk.GetPDiskID()}, pdisk);
        CHECK_ERR(assigned, "Duplicate pdisk in proposed config");
    }

    std::map<TVDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk> curVDisks;
    for (const auto& VDisk : currentServiceSet.GetVDisks()) {
        const auto& loc = VDisk.GetVDiskLocation();
        auto [it, assigned] = curVDisks.insert_or_assign(TVDiskKey{loc.GetNodeID(), loc.GetPDiskID(), loc.GetVDiskSlotID()}, VDisk);
        CHECK_ERR(assigned, "Duplicate VDisk in current config");
    }

    std::map<TVDiskKey, NKikimrBlobStorage::TNodeWardenServiceSet::TVDisk> proposedVDisks;
    for (const auto& VDisk : proposedServiceSet.GetVDisks()) {
        const auto& loc = VDisk.GetVDiskLocation();
        auto [it, assigned] = proposedVDisks.insert_or_assign(TVDiskKey{loc.GetNodeID(), loc.GetPDiskID(), loc.GetVDiskSlotID()}, VDisk);
        CHECK_ERR(assigned, "Duplicate VDisk in proposed config");
    }

    std::set<TPDiskKey> proposedSGPDisks;
    std::set<TVDiskKey> proposedSGVDisks;

    // currently we support adding or removing only static groups at the end
    // more complex cases are ignored intentionally
    // as far as we don't use even these cases now
    // for other complex cases this validation should be improved or ignored.
    CHECK_WARN(currentServiceSet.GroupsSize() == proposedServiceSet.GroupsSize(), "Group either added or removed");
    for (size_t i = 0; i < currentServiceSet.GroupsSize() && i < proposedServiceSet.GroupsSize(); ++i) {
        const auto& curGroup = currentServiceSet.GetGroups(i);
        const auto& proposedGroup = proposedServiceSet.GetGroups(i);

        CHECK_ERR(curGroup.RingsSize() == proposedGroup.RingsSize(), "Ring sizes must be the same");
        for (size_t j = 0; j < curGroup.RingsSize(); ++j) {
            const auto& curRing = curGroup.GetRings(j);
            const auto& proposedRing = proposedGroup.GetRings(j);

            CHECK_ERR(curRing.FailDomainsSize() == proposedRing.FailDomainsSize(), "FailDomain sizes must be the same");
            for (size_t k = 0; k < curRing.FailDomainsSize(); ++k) {
                const auto& curFailDomain = curRing.GetFailDomains(k);
                const auto& proposedFailDomain = proposedRing.GetFailDomains(k);

                CHECK_ERR(curFailDomain.VDiskLocationsSize() == proposedFailDomain.VDiskLocationsSize(), "VDiskLocation sizes must be the same");
                for (size_t l = 0; l < curFailDomain.VDiskLocationsSize(); ++l) {
                    const auto& curLoc = curFailDomain.GetVDiskLocations(l);
                    const auto& proposedLoc = proposedFailDomain.GetVDiskLocations(l);

                    auto pdiskKey = TPDiskKey{proposedLoc.GetNodeID(), proposedLoc.GetPDiskID()};
                    proposedSGPDisks.insert(pdiskKey);
                    auto proposedPDiskIt = proposedPDisks.find(pdiskKey);
                    CHECK_ERR(proposedPDiskIt != proposedPDisks.end(), "PDisk mentioned in FailDomain not present in PDisks section");
                    CHECK_ERR(proposedPDiskIt->second.GetPDiskGuid() == proposedLoc.GetPDiskGuid(), "PDiskGuid mismatch");

                    auto vdiskKey = TVDiskKey{proposedLoc.GetNodeID(), proposedLoc.GetPDiskID(), proposedLoc.GetVDiskSlotID()};
                    proposedSGVDisks.insert(vdiskKey);
                    auto proposedVDiskIt = proposedVDisks.find(vdiskKey);
                    CHECK_ERR(proposedVDiskIt != proposedVDisks.end(), "VDisk mentioned in FailDomain not present in VDisks section");

                    if (!IsSame(curLoc, proposedLoc)) {
                        ++locMismatchCount;
                    }
                }
            }
        }
    }

    CHECK_ERR(locMismatchCount < 2, "Too many VDiskLocation changes");
    CHECK_WARN(locMismatchCount < 1, "VDiskLocation changed");

    for (const auto& key : proposedSGPDisks) {
        auto curPDiskIt = curPDisks.find(key);
        auto proposedPDiskIt = proposedPDisks.find(key);
        CHECK_ERR(proposedPDiskIt != proposedPDisks.end(), "PDisk mentioned in FailDomain not present in PDisks section");
        if (curPDiskIt != curPDisks.end()) {
            // currently can be a little bit overkill, and return false positive
            // but in such cases it is better to validate trice, to check we won't corrupt anything
            CHECK_ERR(IsSame(curPDiskIt->second, proposedPDiskIt->second), "PDisk changed");
        }
    }

    for (const auto& key : proposedSGVDisks) {
        auto curVDiskIt = curVDisks.find(key);
        auto proposedVDiskIt = proposedVDisks.find(key);
        CHECK_ERR(proposedVDiskIt != proposedVDisks.end(), "VDisk mentioned in FailDomain not present in VDisks section");
        if (curVDiskIt != curVDisks.end()) {
            // currently can be a little bit overkill, and return false positive
            // but in such cases it is better to validate trice, to check we won't corrupt anything
            CHECK_ERR(IsSame(curVDiskIt->second, proposedVDiskIt->second), "VDisk changed");
        }
    }

    if (msg.size() > 0) {
        return EValidationResult::Warn;
    }

    return EValidationResult::Ok;
}


template<class TValidate>
static TString ValidateStateStorageGroups(const NKikimrConfig::TStateStorageConfig& config, TValidate validate) {
    if (config.HasRing()) {
        if (TString error = validate(config.GetRing(), "Ring")) {
            return error;
        }
    }
    for (ui32 i = 0; i < config.RingGroupsSize(); ++i) {
        if (TString error = validate(config.GetRingGroups(i), TStringBuilder() << "RingGroups[" << i << ']')) {
            return error;
        }
    }
    return {};
}

static TString ValidateRingIndexPolicyPlacement(const NKikimrConfig::TStateStorageConfig::TRing& group, const TString& path) {
    if (AnyOf(group.GetRing(), [](const auto& ring) { return ring.HasUseRingIndexForNodeSelection(); })) {
        return TStringBuilder() << path << ": UseRingIndexForNodeSelection must be set on the ring group";
    }
    return {};
}

TString ValidateStateStorageConfigSelection(const NKikimrConfig::TStateStorageConfig& config) {
    return ValidateStateStorageGroups(config, [](const auto& group, const TString& path) -> TString {
        if (TString error = ValidateRingIndexPolicyPlacement(group, path)) {
            return error;
        }
        const ui32 rings = group.RingSize() ? group.RingSize() : group.NodeSize();
        if (!group.GetNToSelect() || group.GetNToSelect() > rings) {
            return TStringBuilder() << path << ".NToSelect# " << group.GetNToSelect()
                << " must be in [1, " << rings << "] (number of configured rings)";
        }
        return {};
    });
}

EValidationResult ValidateStateStorageConfig(const NKikimrConfig::TAppConfig& proposed, std::vector<TString>& msg) {
    const auto& domains = proposed.GetDomainsConfig();
    for (const auto& config : domains.GetStateStorage()) {
        if (TString error = ValidateStateStorageConfigSelection(config)) {
            msg.push_back(TStringBuilder() << "StateStorage " << error);
            return EValidationResult::Error;
        }
    }
#define VALIDATE_SELECTION(NAME) \
    if (domains.HasExplicit##NAME##Config()) { \
        if (TString error = ValidateStateStorageConfigSelection(domains.GetExplicit##NAME##Config())) { \
            msg.push_back(TStringBuilder() << #NAME << ' ' << error); \
            return EValidationResult::Error; \
        } \
    }
    VALIDATE_SELECTION(StateStorage)
    VALIDATE_SELECTION(StateStorageBoard)
    VALIDATE_SELECTION(SchemeBoard)
#undef VALIDATE_SELECTION
    if (proposed.HasSelfManagementConfig()) {
        const auto& sm = proposed.GetSelfManagementConfig();
        if (sm.GetEnabled()) {
            return EValidationResult::Ok;
        }
    }
    if (!proposed.HasDomainsConfig()) {
        return EValidationResult::Ok;
    }
    bool isExplicit = domains.HasExplicitStateStorageConfig() && domains.HasExplicitStateStorageBoardConfig() && domains.HasExplicitSchemeBoardConfig();
    if (!isExplicit) {
        if (domains.DomainSize() < 1) {
            msg.push_back(TStringBuilder() << "Domains is not defined in DomainsConfig");
            return EValidationResult::Error;
        }
        const auto& domain = domains.GetDomain(0);
        bool found = false;
        for (const auto& ss : domains.GetStateStorage()) {
            if (domain.SSIdSize() == 0 || (domain.SSIdSize() == 1 && ss.GetSSId() == domain.GetSSId(0))) {
                found = true;
                if (auto res = ValidateStateStorageConfig("StateStorage", {}, ss); !res.empty()) {
                    msg.push_back(res);
                    return EValidationResult::Error;
                }
            }
        }
        if (!found) {
            msg.push_back(TStringBuilder() << "State storage config is not defined in DomainsConfig section");
            return EValidationResult::Error;
        }
    }
#define VALIDATE_EXPLICIT(NAME) \
        if (domains.HasExplicit##NAME##Config()) { \
            if (auto res = ValidateStateStorageConfig(#NAME, {}, domains.GetExplicit##NAME##Config())) { \
                msg.push_back(res); \
                return EValidationResult::Error; \
            } \
        }
    VALIDATE_EXPLICIT(StateStorage)
    VALIDATE_EXPLICIT(StateStorageBoard)
    VALIDATE_EXPLICIT(SchemeBoard)

    return EValidationResult::Ok;
}

EValidationResult ValidateDatabaseConfig(const NKikimrConfig::TAppConfig& config, std::vector<TString>& msg) {
    const auto* desc = config.GetDescriptor();
    const auto* reflection = config.GetReflection();

    for (int i = 0; i < desc->field_count(); i++) {
        const auto* field = desc->field(i);

        if (field->options().GetExtension(NKikimrConfig::NMarkers::AllowInDatabaseConfig)) {
            continue;
        }

        if (!field->is_repeated()) {
            if (!reflection->HasField(config, field)) {
                continue;
            }
        } else {
            if (!reflection->FieldSize(config, field)) {
                continue;
            }
        }

        auto fieldName = field->name();
        NProtobufJson::ToSnakeCaseDense(&fieldName);
        msg.push_back(TStringBuilder() << "'" << fieldName << "' "
            << "is not allowed to be used in the database configuration");
        return EValidationResult::Error;
    }

    return EValidationResult::Ok;
}

EValidationResult ValidateConfig(const NKikimrConfig::TAppConfig& config, std::vector<TString>& msg,
        EConfigValidationMode mode) {
    try {
        NPathAliasing::TPathNormalizer{config.GetResourcePathPrefixMapping()};
    } catch (const yexception& e) {
        msg = {e.what()};
        return EValidationResult::Error;
    }

    if (config.GetFeatureFlags().GetSwitchToConfigV2() && config.HasGRpcConfig()
        && config.GetGRpcConfig().GetStartGRpcProxy()) {
        const auto& grpcConfig = config.GetGRpcConfig();
        const auto hasEndpoint = [](const NKikimrConfig::TGRpcConfig& endpoint) {
            return endpoint.GetPort() || endpoint.GetSslPort();
        };
        const auto hasConfigService = [&hasEndpoint](const NKikimrConfig::TGRpcConfig& endpoint) {
            return hasEndpoint(endpoint)
                   && (endpoint.GetServices().empty() || IsIn(endpoint.GetServices(), "config")
                       || IsIn(endpoint.GetServicesEnabled(), "config"))
                   && !IsIn(endpoint.GetServicesDisabled(), "config");
        };
        const bool hasGrpcEndpoint = hasEndpoint(grpcConfig) || AnyOf(grpcConfig.GetExtEndpoints(), hasEndpoint);
        const bool hasConfigEndpoint = hasConfigService(grpcConfig)
                                       || AnyOf(grpcConfig.GetExtEndpoints(), hasConfigService);
        CHECK_ERR(!hasGrpcEndpoint || hasConfigEndpoint,
                  "FeatureFlags.SwitchToConfigV2 requires the 'config' gRPC service on at least one endpoint; "
                  "enable it in services/services_enabled and remove it from services_disabled for that endpoint");
    }

    CHECK_ERR(
        config.GetNbsConfig().GetConsoleLogLevel() <= LOG_MAX_PRIORITY,
        TStringBuilder() << "NbsConfig.ConsoleLogLevel: expected 0.."
                         << static_cast<ui32>(LOG_MAX_PRIORITY) << ", got "
                         << config.GetNbsConfig().GetConsoleLogLevel());

    if (config.GetNbsConfig().GetNbsFrontendConfig().GetEnabled()) {
        CHECK_ERR(
            config.GetNbsConfig().GetEnabled(),
            "NbsConfig.Enabled: expected true when "
            "NbsConfig.NbsFrontendConfig.Enabled=true, got false");
        CHECK_ERR(
            config.HasGRpcConfig(),
            "GRpcConfig: required when "
            "NbsConfig.NbsFrontendConfig.Enabled=true, got missing");

        const auto& grpcConfig = config.GetGRpcConfig();
        CHECK_ERR(
            grpcConfig.GetStartGRpcProxy(),
            "GRpcConfig.StartGRpcProxy: expected true when "
            "NbsConfig.NbsFrontendConfig.Enabled=true, got false");
        CHECK_ERR(
            grpcConfig.GetPort() >= 1 && grpcConfig.GetPort() <= 65535,
            TStringBuilder()
                << "GRpcConfig.Port: expected 1..65535 when "
                   "NbsConfig.NbsFrontendConfig.Enabled=true, got "
                << grpcConfig.GetPort());
    }
    if (config.GetNbsConfig().GetNbsFrontendConfig().HasIcv2Config() &&
        config.GetNbsConfig().GetNbsFrontendConfig().GetIcv2Config().GetEnabled())
    {
        const auto& icv2 =
            config.GetNbsConfig().GetNbsFrontendConfig().GetIcv2Config();
        CHECK_ERR(
            config.GetNbsConfig().GetNbsFrontendConfig().GetEnabled(),
            "NbsConfig.NbsFrontendConfig.Enabled: expected true when "
            "NbsConfig.NbsFrontendConfig.Icv2Config.Enabled=true, got false");
        CHECK_ERR(
            icv2.HasPort() && icv2.GetPort() >= 1 && icv2.GetPort() <= 65535,
            TStringBuilder()
                << "NbsConfig.NbsFrontendConfig.Icv2Config.Port: expected "
                   "1..65535 when Icv2Config.Enabled=true, got "
                << (icv2.HasPort() ? ToString(icv2.GetPort())
                                   : TString("missing")));
        CHECK_ERR(
            !icv2.HasHandshakeTimeout() || icv2.GetHandshakeTimeout() != 0,
            "NbsConfig.NbsFrontendConfig.Icv2Config.HandshakeTimeout: "
            "expected nonzero, got 0");
        CHECK_ERR(
            !icv2.HasMaxIncomingConnections() ||
                icv2.GetMaxIncomingConnections() != 0,
            "NbsConfig.NbsFrontendConfig.Icv2Config.MaxIncomingConnections: "
            "expected nonzero, got 0");
        CHECK_ERR(
            !icv2.HasMaxIncomingInflightRequests() ||
                icv2.GetMaxIncomingInflightRequests() != 0,
            "NbsConfig.NbsFrontendConfig.Icv2Config."
            "MaxIncomingInflightRequests: expected nonzero, got 0");
        CHECK_ERR(
            !icv2.HasMaxIncomingInflightBytes() ||
                icv2.GetMaxIncomingInflightBytes() != 0,
            "NbsConfig.NbsFrontendConfig.Icv2Config.MaxIncomingInflightBytes: "
            "expected nonzero, got 0");
        CHECK_ERR(
            !icv2.HasMaxTotalOutputQueueBytes() ||
                icv2.GetMaxTotalOutputQueueBytes() != 0,
            "NbsConfig.NbsFrontendConfig.Icv2Config.MaxTotalOutputQueueBytes: "
            "expected nonzero, got 0");
        CHECK_ERR(
            !icv2.HasNetworkIoThreads() || icv2.GetNetworkIoThreads() != 0,
            "NbsConfig.NbsFrontendConfig.Icv2Config.NetworkIoThreads: "
            "expected nonzero, got 0");
    }
    if (config.HasAuthConfig()) {
        NKikimr::NConfig::EValidationResult result = NKikimr::NConfig::ValidateAuthConfig(config.GetAuthConfig(), msg);
        if (result == NKikimr::NConfig::EValidationResult::Error) {
            return EValidationResult::Error;
        }
    }
    if (config.HasColumnShardConfig()) {
        NKikimr::NConfig::EValidationResult result = NKikimr::NConfig::ValidateColumnShardConfig(config.GetColumnShardConfig(), msg);
        if (result == NKikimr::NConfig::EValidationResult::Error) {
            return EValidationResult::Error;
        }
    }
    if (config.HasMonitoringConfig()) {
        NKikimr::NConfig::EValidationResult result = NKikimr::NConfig::ValidateMonitoringConfig(config, msg);
        if (result == NKikimr::NConfig::EValidationResult::Error) {
            return EValidationResult::Error;
        }
    }
    std::vector<TString> schedulerWarnings;
    if (config.HasBlobStorageConfig()) {
        auto validatePDisk = [&](const NKikimrBlobStorage::TPDiskConfig& pdisk, TStringBuf context) {
            if (auto error = ValidatePDiskSlotConfig(pdisk, context)) {
                msg.push_back(*error);
                return false;
            }
            if (auto error = ValidatePDiskSchedulerConfig(pdisk, context)) {
                if (mode != EConfigValidationMode::Startup) {
                    msg.push_back(*error);
                    return false;
                }
                // NodeWarden falls back to safe weights when loading an existing configuration.
                schedulerWarnings.push_back(*error);
            }
            return true;
        };
        const auto& blobStorageConfig = config.GetBlobStorageConfig();
        if (blobStorageConfig.HasInferPDiskSlotCountSettings()) {
            if (auto error = ValidateInferPDiskSlotCountSettings(
                    blobStorageConfig.GetInferPDiskSlotCountSettings(),
                    "BlobStorageConfig.InferPDiskSlotCountSettings")) {
                msg.push_back(*error);
                return EValidationResult::Error;
            }
        }
        for (ui32 hostConfigIndex = 0; hostConfigIndex < blobStorageConfig.DefineHostConfigSize(); ++hostConfigIndex) {
            const auto& hostConfig = blobStorageConfig.GetDefineHostConfig(hostConfigIndex);
            if (hostConfig.HasDefaultHostPDiskConfig() && !validatePDisk(
                    hostConfig.GetDefaultHostPDiskConfig(),
                    TStringBuilder() << "BlobStorageConfig.DefineHostConfig[" << hostConfigIndex
                        << "].DefaultHostPDiskConfig")) {
                return EValidationResult::Error;
            }
            for (ui32 driveIndex = 0; driveIndex < hostConfig.DriveSize(); ++driveIndex) {
                const auto& drive = hostConfig.GetDrive(driveIndex);
                if (drive.HasPDiskConfig() && !validatePDisk(
                        drive.GetPDiskConfig(),
                        TStringBuilder() << "BlobStorageConfig.DefineHostConfig[" << hostConfigIndex
                            << "].Drive[" << driveIndex << "].PDiskConfig")) {
                    return EValidationResult::Error;
                }
            }
        }
        if (blobStorageConfig.HasServiceSet()) {
            const auto& serviceSet = blobStorageConfig.GetServiceSet();
            for (ui32 pdiskIndex = 0; pdiskIndex < serviceSet.PDisksSize(); ++pdiskIndex) {
                const auto& pdisk = serviceSet.GetPDisks(pdiskIndex);
                if (pdisk.HasPDiskConfig() && !validatePDisk(
                        pdisk.GetPDiskConfig(),
                        TStringBuilder() << "BlobStorageConfig.ServiceSet.PDisks[" << pdiskIndex << "].PDiskConfig")) {
                    return EValidationResult::Error;
                }
            }
        }
    }
    if (config.HasCompositeConveyorConfig()) {
        auto result = ValidateCompositeConveyorConfig(config.GetCompositeConveyorConfig(), msg);
        if (result == EValidationResult::Error) {
            return result;
        }
    }
    {
        NKikimr::NConfig::EValidationResult result = NKikimr::NConfig::ValidateClientCertificateAuthorization(config, msg);
        if (result == NKikimr::NConfig::EValidationResult::Error) {
            return EValidationResult::Error;
        }
    }
    NKikimr::NConfig::EValidationResult result = NKikimr::NConfig::ValidateStateStorageConfig(config, msg);
    if (result == NKikimr::NConfig::EValidationResult::Error) {
        return EValidationResult::Error;
    }
    msg.insert(msg.end(), schedulerWarnings.begin(), schedulerWarnings.end());
    if (msg.size() > 0) {
        return EValidationResult::Warn;
    }

    return EValidationResult::Ok;
}


enum class EStateStorageConfigRole {
    Current,
    Proposed,
};

static TString ValidateStateStorageStructure(const char* name, const NKikimrConfig::TStateStorageConfig& config,
        EStateStorageConfigRole role) {
    const char* configName = role == EStateStorageConfigRole::Proposed ? "New" : "Old";
    constexpr size_t MaxRingCount = 1024;
    constexpr size_t MaxNodeCount = 1024;
    if (config.GetSSId() != 1) {
        return TStringBuilder() << configName << ' ' << name << " configuration has invalid SSId";
    }
    if (config.HasRing() == (config.RingGroupsSize() > 0)) {
        return TStringBuilder() << configName << ' ' << name
            << " configuration must contain either Ring or RingGroups";
    }

    const auto validateRingGroup = [name, configName](
            const NKikimrConfig::TStateStorageConfig::TRing& ringGroup) -> TString {
        if (ringGroup.RingSize() && ringGroup.NodeSize()) {
            return TStringBuilder() << configName << ' ' << name
                << " Ring and Node are defined, use one of them";
        }
        if (ringGroup.RingSize() >= MaxRingCount) {
            return TStringBuilder() << configName << ' ' << name << " has too many rings";
        }
        if (ringGroup.NodeSize() >= MaxNodeCount) {
            return TStringBuilder() << configName << ' ' << name << " has too many nodes";
        }
        if (!ringGroup.RingSize() && !ringGroup.NodeSize()) {
            return TStringBuilder() << configName << ' ' << name << " has empty ring group";
        }
        for (const auto& ring : ringGroup.GetRing()) {
            if (ring.RingSize()) {
                return TStringBuilder() << configName << ' ' << name << " has too deep nested ring declaration";
            }
            if (ring.HasRingGroupActorIdOffset()) {
                return TStringBuilder() << configName << ' ' << name
                    << " RingGroupActorIdOffset should be used in ring group level, not ring";
            }
            if (!ring.NodeSize()) {
                return TStringBuilder() << configName << ' ' << name << " has empty ring";
            }
            if (ring.GetUseSingleNodeActorId() && ring.NodeSize() != 1) {
                return TStringBuilder() << configName << ' ' << name
                    << " ring with UseSingleNodeActorId must contain exactly one node";
            }
        }
        return {};
    };

    if (config.HasRing()) {
        return validateRingGroup(config.GetRing());
    }
    if (role == EStateStorageConfigRole::Proposed && config.GetRingGroups(0).GetWriteOnly()) {
        return TStringBuilder() << configName << ' ' << name << " configuration first ring group is WriteOnly";
    }
    for (const auto& ringGroup : config.GetRingGroups()) {
        if (TString error = validateRingGroup(ringGroup)) {
            return error;
        }
    }
    return {};
}

TString ValidateStateStorageConfigLayout(const char* name, const NKikimrConfig::TStateStorageConfig& config) {
    if (TString error = ValidateStateStorageStructure(name, config, EStateStorageConfigRole::Proposed)) {
        return error;
    }
    if (TString error = ValidateStateStorageConfigSelection(config)) {
        return TStringBuilder() << "New " << name << ' ' << error;
    }
    return {};
}

TString ValidateStateStorageConfig(
        const char* name, const NKikimrConfig::TStateStorageConfig& oldSSConfig,
        const NKikimrConfig::TStateStorageConfig& newSSConfig, bool allowRingGroupReassignment) {
    if (!newSSConfig.HasRing() && newSSConfig.RingGroupsSize() == 0) {
        return TStringBuilder() << "New " << name << " configuration is not filled in";
    }
    if (TString error = ValidateStateStorageStructure(name, newSSConfig, EStateStorageConfigRole::Proposed)) {
        return error;
    }
    // Earlier configurations may carry an ignored nested field. Only check the proposal.
    if (TString error = ValidateStateStorageGroups(newSSConfig, ValidateRingIndexPolicyPlacement)) {
        return TStringBuilder() << "New " << name << ' ' << error;
    }
    if (oldSSConfig.HasRing() || oldSSConfig.RingGroupsSize()) {
        if (TString error = ValidateStateStorageStructure(name, oldSSConfig, EStateStorageConfigRole::Current)) {
            return error;
        }
    }
    if (!oldSSConfig.HasRing() && oldSSConfig.RingGroupsSize() == 0) {
        auto info = BuildStateStorageInfo(newSSConfig);
        for (auto &rg : info->RingGroups) {
            if (rg.NToSelect < 1 || rg.NToSelect > rg.Rings.size()) {
                return TStringBuilder() << "New " << name << " configuration NToSelect has invalid value";
            }

            ui32 disabledCnt = 0;
            for (auto &ring : rg.Rings) {
                if (ring.IsDisabled) {
                    disabledCnt++;
                }
            }
            const ui32 maxDisabled = rg.NToSelect > 1 ? (rg.NToSelect - 2) / 2 : 0;
            if (disabledCnt > maxDisabled) { // keep one ring available for rolling restart
                return TStringBuilder() << "New " << name << " configuration disabled too many rings";
            }
        }
        return "";
    }

    if ((oldSSConfig.HasRing() || oldSSConfig.RingGroupsSize() == 1) && (newSSConfig.HasRing() || newSSConfig.RingGroupsSize() == 1)) {
        auto toInfo = BuildStateStorageInfo(newSSConfig);
        auto fromInfo = BuildStateStorageInfo(oldSSConfig);
        auto &fromInfoGroup = fromInfo->RingGroups[0];
        auto &toInfoGroup = toInfo->RingGroups[0];
        if (!fromInfoGroup.SameSelectionParameters(toInfoGroup)) {
             return TStringBuilder() << name << " ring group selection parameters differ"
                << " from# " << SingleLineProto(oldSSConfig)
                << " to# " << SingleLineProto(newSSConfig);
        }
        ui32 disabledCnt = 0;
        for (ui32 i : xrange(fromInfoGroup.Rings.size())) {
            auto &fromRing = fromInfoGroup.Rings[i];
            auto &toRing = toInfoGroup.Rings[i];
            if (fromRing.IsDisabled || toRing.IsDisabled) {
                disabledCnt++;
            } else if (fromRing != toRing) {
                return TStringBuilder() << name << " ring #" << i << "differs"
                    << " from# " << SingleLineProto(oldSSConfig)
                    << " to# " << SingleLineProto(newSSConfig);
            }
        }
        if (disabledCnt > (fromInfoGroup.NToSelect - 1) / 2) {
            return TStringBuilder() << name << " configuration disabled too many rings"
                << " from# " << SingleLineProto(oldSSConfig)
                << " to# " << SingleLineProto(newSSConfig);
        }
        return "";
    }
    if (newSSConfig.RingGroupsSize() < 1) {
        return TStringBuilder() << "New " << name << " configuration RingGroups is not filled in";
    }
    for (auto& rg : newSSConfig.GetRingGroups()) {
        if (rg.RingSize() && rg.NodeSize()) {
            return TStringBuilder() << name << " Ring and Node are defined, use the one of them";
        }
        const size_t numItems = Max(rg.RingSize(), rg.NodeSize());
        if (!rg.HasNToSelect() || numItems < 1 || rg.GetNToSelect() < 1 || rg.GetNToSelect() > numItems) {
            return TStringBuilder() << name << " invalid ring group selection";
        }
        for (auto &ring : rg.GetRing()) {
            if (ring.RingSize() > 0) {
                return TStringBuilder() << name << " too deep nested ring declaration";
            }
            if (ring.HasRingGroupActorIdOffset()) {
                return TStringBuilder() << name << " RingGroupActorIdOffset should be used in ring group level, not ring";
            }
            if (ring.NodeSize() < 1) {
                return TStringBuilder() << name << " empty ring";
            }
        }
    }
    try {
        TIntrusivePtr<TStateStorageInfo> newSSInfo;
        TIntrusivePtr<TStateStorageInfo> oldSSInfo;
        newSSInfo = BuildStateStorageInfo(newSSConfig);
        oldSSInfo = BuildStateStorageInfo(oldSSConfig);
        THashSet<TActorId> newReplicas;
        for (auto& ringGroup : newSSInfo->RingGroups) {
            for (auto& ring : ringGroup.Rings) {
                for (auto& node : ring.Replicas) {
                    if (!newReplicas.insert(node).second) {
                        return TStringBuilder() << name << " replicas ActorId intersection, specify"
                            " RingGroupActorIdOffset if you run multiple replicas on one node";
                    }
                }
            }
        }

        Y_ABORT_UNLESS(newSSInfo->RingGroups.size() > 0 && oldSSInfo->RingGroups.size() > 0);

        if (allowRingGroupReassignment) {
            if (newSSInfo->RingGroups.size() != oldSSInfo->RingGroups.size()) {
                return TStringBuilder() << name << " ring group count differs";
            }
            for (ui32 groupIndex : xrange(oldSSInfo->RingGroups.size())) {
                const auto& oldGroup = oldSSInfo->RingGroups[groupIndex];
                const auto& newGroup = newSSInfo->RingGroups[groupIndex];
                if (!oldGroup.SameSelectionParameters(newGroup) || oldGroup.WriteOnly != newGroup.WriteOnly) {
                    return TStringBuilder() << name << " ring group #" << groupIndex
                        << " selection or writeOnly differs";
                }
                ui32 disabledCnt = 0;
                for (ui32 ringIndex : xrange(oldGroup.Rings.size())) {
                    const auto& oldRing = oldGroup.Rings[ringIndex];
                    const auto& newRing = newGroup.Rings[ringIndex];
                    const bool disabled = oldRing.IsDisabled || newRing.IsDisabled;
                    disabledCnt += disabled;
                    if ((oldGroup.WriteOnly || !disabled) && oldRing != newRing) {
                        return TStringBuilder() << name << " ring group #" << groupIndex
                            << " ring #" << ringIndex << " differs";
                    }
                }
                if (disabledCnt > (oldGroup.NToSelect - 1) / 2) {
                    return TStringBuilder() << name << " ring group #" << groupIndex
                        << " configuration disabled too many rings";
                }
            }
            return "";
        }

        for (auto& newGroup : newSSInfo->RingGroups) {
            if (newGroup.WriteOnly) {
                continue;
            }
            bool found = false;
            for (auto& rg : oldSSInfo->RingGroups) {
                if (newGroup.SameConfiguration(rg)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return TStringBuilder() << "New introduced ring group should be WriteOnly old: " << oldSSInfo->ToString()
                    << " new: " << newSSInfo->ToString();
            }
        }
        for (auto& oldGroup : oldSSInfo->RingGroups) {
            if (AnyOf(newSSInfo->RingGroups, [&](const auto& group) { return oldGroup.SameConfiguration(group); })) {
                continue;
            }
            if (!oldGroup.WriteOnly) {
                return TStringBuilder() << "Can not delete not WriteOnly ring group. Make it WriteOnly before deletion old: "
                    << oldSSInfo->ToString() << " new: " << newSSInfo->ToString();
            }
            // A removed WriteOnly group must retire all its replica actors with it.
            for (const auto& ring : oldGroup.Rings) {
                for (const auto& replica : ring.Replicas) {
                    if (newReplicas.contains(replica)) {
                        return TStringBuilder() << name << " cannot reuse replica " << replica
                            << " from a changed WriteOnly ring group; use a distinct RingGroupActorIdOffset";
                    }
                }
            }
        }
    } catch (const std::exception& e) {
        return TStringBuilder() << "Can not build " << name << " info from config. " << e.what();
    }
    return "";
}


} // namespace NKikimr::NConfig
