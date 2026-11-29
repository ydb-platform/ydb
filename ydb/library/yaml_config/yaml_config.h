#pragma once

#include <ydb/library/fyamlcpp/fyamlcpp.h>
#include <ydb/library/actors/core/actor.h>
#include <library/cpp/protobuf/json/json2proto.h>

#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/console_config.pb.h>
#include <ydb/library/yaml_config/public/yaml_config.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <ydb/public/api/protos/ydb_config.pb.h>

#include <openssl/sha.h>

#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/set.h>
#include <util/generic/map.h>
#include <util/stream/str.h>

#include <unordered_map>
#include <map>
#include <string>

namespace NKikimr::NYamlConfig {

struct TBasicUnknownFieldsCollector : public NProtobufJson::IUnknownFieldsCollector {
    explicit TBasicUnknownFieldsCollector(TString rootPrefix = {})
        : RootPrefix(std::move(rootPrefix))
    {}

    void OnEnterMapItem(const TString& key) override {
        CurrentPath.push_back(key);
    }

    void OnEnterArrayItem(ui64 id) override {
        CurrentPath.push_back(ToString(id));
    }

    void OnLeaveMapItem() override {
        CurrentPath.pop_back();
    }

    void OnLeaveArrayItem() override {
        CurrentPath.pop_back();
    }

    void OnUnknownField(const TString& key, const google::protobuf::Descriptor& value) override {
        UnknownKeys[BuildPath(key)] = {key, value.full_name()};
    }

    const TMap<TString, std::pair<TString, TString>>& GetUnknownKeys() const {
        return UnknownKeys;
    }

    TString GetCurrentPath() const {
        return BuildPath();
    }

private:
    TString BuildPath(TStringBuf leaf = {}) const {
        TString path;
        if (RootPrefix) {
            path.append("/");
            path.append(RootPrefix);
        }
        for (const auto& piece : CurrentPath) {
            path.append("/");
            path.append(piece);
        }
        if (leaf) {
            path.append("/");
            path.append(leaf);
        }
        return path;
    }

private:
    TString RootPrefix;
    TVector<TString> CurrentPath;
    TMap<TString, std::pair<TString, TString>> UnknownKeys;
};

/**
 * Converts YAML representation to ProtoBuf
 */
NKikimrConfig::TAppConfig YamlToProto(
    const NFyaml::TNodeRef& node,
    bool allowUnknown = false,
    bool preTransform = true,
    TSimpleSharedPtr<NProtobufJson::IUnknownFieldsCollector> unknownFieldsCollector = nullptr);

NKikimrConfig::TBootstrap GetBaseBootstrapPlacementConfig(NFyaml::TDocument& main, const std::optional<TString>& storageYaml);

// A null bootstrap section uses the merged startup configuration. Both arguments are valid only during the visit.
void EnumerateBootstrapPlacementConfigs(NFyaml::TDocument& doc, const TMap<TString, TSet<TString>>& labelValues,
    const std::function<void(const NKikimrConfig::TBootstrap*, const TProjectionMatches&)>& visit);

/**
 * Resolves config for given labels and stores result to appConfig
 * Stores intermediate resolve data in resolvedYamlConfig and resolvedJsonConfig if given
 */
void ResolveAndParseYamlConfig(
    const TString& mainYamlConfig,
    const TMap<ui64, TString>& volatileYamlConfigs,
    const TMap<TString, TString>& labels,
    NKikimrConfig::TAppConfig& appConfig,
    std::optional<TString> databaseYamlConfig = std::nullopt,
    TString* resolvedYamlConfig = nullptr,
    TString* resolvedJsonConfig = nullptr,
    TSimpleSharedPtr<NProtobufJson::IUnknownFieldsCollector> unknownFieldsCollector = nullptr);

enum class EValidationResult {
    Ok,
    Warn,
    Error,
};

class IConfigValidator {
public:
    virtual ~IConfigValidator() = default;

    virtual EValidationResult ValidateConfig(
        const NKikimrConfig::TAppConfig& config,
        std::vector<TString>& msg) const = 0;
};

enum class ENameserviceNodesOverride {
    None,
    Yaml,
    NodeRegistration,
};

/**
 * Applies unmanaged Console settings to the resolved YAML config. During bridged dynamic-node
 * startup, returns the source that takes precedence over the Console nameservice node list.
 */
ENameserviceNodesOverride ReplaceUnmanagedKinds(const NKikimrConfig::TAppConfig& from, NKikimrConfig::TAppConfig& to,
    const NKikimrConfig::TAppConfig& bootstrapConfig);

using TValidatorsMap = TMap<TString, TSimpleSharedPtr<IConfigValidator>>;

class IConfigSwissKnife {
public:
    virtual ~IConfigSwissKnife() = default;
    virtual bool VerifyReplaceRequest(const Ydb::Config::ReplaceConfigRequest& request, Ydb::StatusIds::StatusCode& status, NYql::TIssues& issues) const = 0;
    virtual bool VerifyMainConfig(const TString& config) const = 0;
    virtual bool VerifyStorageConfig(const TString& config) const = 0;
    virtual EValidationResult ValidateConfig(
        const NKikimrConfig::TAppConfig& config,
        std::vector<TString>& msg) const;

    // Custom validators require the complete config unless they declare independent groups.
    virtual TVector<TVector<TString>> GetValidationDependencies() const {
        return {{"/"}};
    }

    const TMap<TString, TSimpleSharedPtr<IConfigValidator>>& GetValidators() const {
        return Validators;
    }
protected:
    TMap<TString, TSimpleSharedPtr<IConfigValidator>> Validators;
};


std::unique_ptr<IConfigSwissKnife> CreateDefaultConfigSwissKnife();

// Validate realizable section combinations. A null validator requests only proto conversion.
void ValidateConfig(
    NFyaml::TDocument& doc,
    const IConfigSwissKnife* validator,
    TSimpleSharedPtr<NProtobufJson::IUnknownFieldsCollector> unknownFieldsCollector = nullptr);

} // namespace NKikimr::NYamlConfig
