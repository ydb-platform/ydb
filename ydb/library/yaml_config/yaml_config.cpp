#include "yaml_config.h"

#include "yaml_config_parser.h"

#include <ydb/core/base/appdata.h>

#include <library/cpp/protobuf/json/json2proto.h>
#include <library/cpp/protobuf/json/util.h>

#include <ydb/core/config/protos/marker.pb.h>
#include <ydb/core/protos/netclassifier.pb.h>
#include <ydb/core/config/validation/validators.h>

#include <util/generic/is_in.h>

#include <array>

namespace NKikimr::NYamlConfig {

static NJson::TJsonValue ReadYamlNode(const NFyaml::TNodeRef& node) {
    TStringStream sstr;
    sstr << NFyaml::TJsonEmitter(node);
    NJson::TJsonValue json;
    NJson::ReadJsonTree(sstr.Str(), &json);
    return json;
}

NKikimrConfig::TAppConfig YamlToProto(
    const NFyaml::TNodeRef& node,
    bool allowUnknown,
    bool preTransform,
    TSimpleSharedPtr<NProtobufJson::IUnknownFieldsCollector> unknownFieldsCollector)
{
    NKikimrConfig::TAppConfig yamlProtoConfig;
    NYaml::Parse(ReadYamlNode(node), NYaml::GetJsonToProtoConfig(allowUnknown, std::move(unknownFieldsCollector)), yamlProtoConfig, preTransform, /*phase=*/ nullptr, /*relaxed=*/ true);

    return yamlProtoConfig;
}

void ResolveAndParseYamlConfig(
    const TString& mainYamlConfig,
    const TMap<ui64, TString>& volatileYamlConfigs,
    const TMap<TString, TString>& labels,
    NKikimrConfig::TAppConfig& appConfig,
    std::optional<TString> databaseYamlConfig,
    TString* resolvedYamlConfig,
    TString* resolvedJsonConfig,
    TSimpleSharedPtr<NProtobufJson::IUnknownFieldsCollector> unknownFieldsCollector)
{
    TStringStream resolvedJsonConfigStream;
    bool hasMetadata = false;
    if (mainYamlConfig) {
        auto tree = NFyaml::TDocument::Parse(mainYamlConfig);

        if (tree.Root().Map().Has("metadata")) {
            hasMetadata = true;
        }

        TSet<NYamlConfig::TNamedLabel> namedLabels;
        for (auto& [name, label] : labels) {
            namedLabels.insert(NYamlConfig::TNamedLabel{name, label});
        }

        if (databaseYamlConfig) {
            auto d = NFyaml::TDocument::Parse(*databaseYamlConfig);
            NYamlConfig::ResolveDatabaseConfig(d, namedLabels);
            NYamlConfig::AppendDatabaseConfig(tree, d);
        }

        for (auto& [_, config] : volatileYamlConfigs) {
            auto d = NFyaml::TDocument::Parse(config);
            NYamlConfig::AppendVolatileConfigs(tree, d);
        }

        auto config = NYamlConfig::Resolve(tree, namedLabels);

        if (resolvedYamlConfig) {
            TStringStream resolvedYamlConfigStream;
            resolvedYamlConfigStream << config.second;
            *resolvedYamlConfig = resolvedYamlConfigStream.Str();
        }

        resolvedJsonConfigStream << NFyaml::TJsonEmitter(config.second);

        if (resolvedJsonConfig) {
            *resolvedJsonConfig = resolvedJsonConfigStream.Str();
        }
    } else {
        resolvedJsonConfigStream << "{}";
    }

    NJson::TJsonValue json;
    Y_ABORT_UNLESS(NJson::ReadJsonTree(resolvedJsonConfigStream.Str(), &json), "Got invalid config from Console");

    if (hasMetadata) {
        appConfig.SetYamlConfigEnabled(true);
    }

    NYaml::Parse(json, NYaml::GetJsonToProtoConfig(true, std::move(unknownFieldsCollector)), appConfig, true, /*phase=*/ nullptr, /*relaxed=*/ true);
}

ENameserviceNodesOverride ReplaceUnmanagedKinds(const NKikimrConfig::TAppConfig& from, NKikimrConfig::TAppConfig& to,
        const NKikimrConfig::TAppConfig& bootstrapConfig) {
    if (from.HasNetClassifierDistributableConfig()) {
        to.MutableNetClassifierDistributableConfig()->CopyFrom(from.GetNetClassifierDistributableConfig());
    }
    if (from.NamedConfigsSize()) {
        to.MutableNamedConfigs()->CopyFrom(from.GetNamedConfigs());
    }

    const bool bridgedYaml = to.GetYamlConfigEnabled() && (to.HasBridgeConfig() || bootstrapConfig.HasBridgeConfig());
    const bool keepYamlNodes = bridgedYaml && to.GetNameserviceConfig().NodeSize();
    if (from.HasNameserviceConfig()) {
        auto nameservice = from.GetNameserviceConfig();
        if (keepYamlNodes) {
            // A pre-conversion Console item can list only the original pile and omit its name.
            nameservice.MutableNode()->Swap(to.MutableNameserviceConfig()->MutableNode());
        }
        to.MutableNameserviceConfig()->Swap(&nameservice);
    }
    if (keepYamlNodes) {
        return ENameserviceNodesOverride::Yaml;
    }

    const auto& registeredNodes = bootstrapConfig.GetNameserviceConfig().GetNode();
    if (bridgedYaml && !registeredNodes.empty()) {
        // With no nameservice section, startup takes the whole section from registration.
        if (to.HasNameserviceConfig()) {
            to.MutableNameserviceConfig()->MutableNode()->CopyFrom(registeredNodes);
        }
        return ENameserviceNodesOverride::NodeRegistration;
    }
    return ENameserviceNodesOverride::None;
}

class TLegacyValidators
    : public IConfigValidator
{
public:
    EValidationResult ValidateConfig(
        const NKikimrConfig::TAppConfig& config,
        std::vector<TString>& msg) const override
    {
        auto res = NKikimr::NConfig::ValidateConfig(config, msg);
        switch (res) {
            case NKikimr::NConfig::EValidationResult::Ok:
                return EValidationResult::Ok;
            case NKikimr::NConfig::EValidationResult::Warn:
                return EValidationResult::Warn;
            case NKikimr::NConfig::EValidationResult::Error:
                return EValidationResult::Error;
        }
    }
};

class TDefaultConfigSwissKnife : public IConfigSwissKnife {
public:
    TVector<TVector<TString>> GetValidationDependencies() const override {
        return {{"/nbs_config", "/grpc_config", "/client_certificate_authorization", "/feature_flags"}};
    }

    TDefaultConfigSwissKnife() {
        Validators["LegacyValidators"] = MakeSimpleShared<TLegacyValidators>();
    }

    bool VerifyReplaceRequest(const Ydb::Config::ReplaceConfigRequest&, Ydb::StatusIds::StatusCode&, NYql::TIssues&) const override {
        return true;
    }

    bool VerifyMainConfig(const TString&) const override {
        return true;
    };

    bool VerifyStorageConfig(const TString&) const override {
        return true;
    }
};


std::unique_ptr<IConfigSwissKnife> CreateDefaultConfigSwissKnife() {
    return std::make_unique<TDefaultConfigSwissKnife>();
}

EValidationResult IConfigSwissKnife::ValidateConfig(
    const NKikimrConfig::TAppConfig& config,
    std::vector<TString>& msg) const
{
    for (const auto& [name, validator] : GetValidators()) {
        EValidationResult result = validator->ValidateConfig(config, msg);
        if (result == EValidationResult::Error) {
            return EValidationResult::Error;
        }
    }

    if (msg.size() > 0) {
        return EValidationResult::Warn;
    }

    return EValidationResult::Ok;
}

namespace {

// These transform and validator inputs must be resolved with every section group.
const TVector<TString>& SharedValidationInputs() {
    static const TVector<TString> sections = [] {
        TVector<TString> result = {
            "/nameservice_config", "/domains_config", "/blob_storage_config",
            "/channel_profile_config", "/bootstrap_config", "/self_management_config",
        };
        const auto* fields = NKikimrConfig::TEphemeralInputFields::descriptor();
        for (int i = 0; i < fields->field_count(); ++i) {
            TString name = fields->field(i)->name();
            NProtobufJson::ToSnakeCaseDense(&name);
            result.push_back(TString("/") + name);
        }
        return result;
    }();
    return sections;
}

TVector<TVector<TString>> ValidationGroups(
    NFyaml::TDocument& doc, const TVector<TVector<TString>>& dependencies)
{
    auto present = CollectConfigSections(doc);
    TVector<TVector<TString>> groups;
    TVector<TSet<TString>> connected;
    for (const auto& dependency : dependencies) {
        TSet<TString> group(dependency.begin(), dependency.end());
        if (group.contains("/")) {
            return {{"/"}};
        }
        for (size_t i = 0; i < connected.size();) {
            if (AnyOf(connected[i], [&](const TString& section) { return group.contains(section); })) {
                group.insert(connected[i].begin(), connected[i].end());
                connected.erase(connected.begin() + i);
                i = 0;
            } else {
                ++i;
            }
        }
        connected.push_back(std::move(group));
    }
    for (const auto& group : connected) {
        if (AnyOf(group, [&](const TString& section) { return present.contains(section); })) {
            groups.emplace_back(group.begin(), group.end());
            for (const auto& section : group) {
                present.erase(section);
            }
        }
    }
    for (const auto& section : SharedValidationInputs()) {
        present.erase(section);
    }
    for (const auto& section : present) {
        groups.push_back({section});
    }
    if (groups.empty()) {
        groups.emplace_back();
    }
    for (auto& group : groups) {
        group.insert(group.end(), SharedValidationInputs().begin(), SharedValidationInputs().end());
    }
    return groups;
}

} // namespace

void ValidateConfig(
    NFyaml::TDocument& doc,
    const IConfigSwissKnife* validator,
    TSimpleSharedPtr<NProtobufJson::IUnknownFieldsCollector> unknownFieldsCollector)
{
    std::vector<TString> errors;
    auto validate = [&](NFyaml::TNodeRef config) {
        auto proto = YamlToProto(config, true, true, unknownFieldsCollector);
        if (validator && validator->ValidateConfig(proto, errors) == EValidationResult::Error) {
            ythrow yexception() << (errors.empty() ? TString("Config validation failed") : errors.front());
        }
    };
    const auto dependencies = validator ? validator->GetValidationDependencies() : TVector<TVector<TString>>{};
    for (const auto& group : ValidationGroups(doc, dependencies)) {
        EnumerateDistinctProjections(doc, group, validate);
    }
}

TBootstrapPlacementValidation ValidateBootstrapPlacement(const TString& mainYaml, const TString* storageYaml, bool bypassChecks,
    const TSet<TString>& inactivePiles)
{
    if (!mainYaml) {
        return {};
    }
    try {
        auto readConfig = [](NFyaml::TDocument& doc) {
            doc.Resolve();
            auto root = doc.Root();
            Y_ENSURE(root && root.Type() == NFyaml::ENodeType::Mapping, "expected a YAML mapping");
            auto config = root.Map()["config"];
            Y_ENSURE(config && config.Type() == NFyaml::ENodeType::Mapping, "expected a config mapping");
            return config.Map();
        };
        auto doc = NFyaml::TDocument::Parse(mainYaml);
        auto config = readConfig(doc);
        if (storageYaml) {
            auto storage = NFyaml::TDocument::Parse(*storageYaml);
            for (auto pair : readConfig(storage)) {
                if (!config.Has(pair.Key().Scalar())) {
                    config.Append(pair.Key().Copy(doc).Ref(), pair.Value().Copy(doc).Ref());
                }
            }
        }

        if (!config.Has("bridge_config")) {
            return {};
        }
        auto bridge = ProjectSections(config, {"/bridge_config"});
        NKikimrConfig::TAppConfig bridgeConfig;
        NYaml::Parse(ReadYamlNode(bridge.Root()), NYaml::GetJsonToProtoConfig(true), bridgeConfig, false);
        const auto& piles = bridgeConfig.GetBridgeConfig().GetPiles();
        if (piles.size() < 2) {
            return {};
        }

        const TVector<TString> sections{"/hosts", "/nameservice_config", "/system_tablets", "/bootstrap_config"};
        auto baseConfig = ProjectSections(config, sections);
        const auto base = NYaml::ParseBootstrapPlacementConfig(ReadYamlNode(baseConfig.Root()));
        const auto& nodes = base.GetNameserviceConfig().GetNode();
        Y_ENSURE(!nodes.empty(), "no static nodes are configured");

        auto getPileName = [](const auto& node) -> const TString& {
            const auto& location = node.HasLocation() ? node.GetLocation() : node.GetWalleLocation();
            return location.GetBridgePileName();
        };
        TSet<TString> emptyInactivePiles = inactivePiles;
        THashMap<ui32, size_t> nodeIndexes;
        TVector<TMap<TString, TString>> labels;
        for (const auto& node : nodes) {
            Y_ENSURE(node.GetNodeId() && nodeIndexes.emplace(node.GetNodeId(), labels.size()).second,
                "static nodes need unique node IDs");
            labels.push_back({{"node_id", ToString(node.GetNodeId())}, {"node_kind", "static"}, {"dynamic", "false"}});
            emptyInactivePiles.erase(getPileName(node));
        }

        using TBootstrap = NKikimrConfig::TBootstrap;
        static constexpr std::array systemTypes{
            TBootstrap::FLAT_HIVE, TBootstrap::HIVE, TBootstrap::FLAT_BS_CONTROLLER, TBootstrap::BS_DOMAINCONTROLLER,
            TBootstrap::FLAT_SCHEMESHARD, TBootstrap::SCHEMESHARD, TBootstrap::FLAT_TX_COORDINATOR, TBootstrap::TX_COORDINATOR,
            TBootstrap::TX_MEDIATOR, TBootstrap::TX_ALLOCATOR, TBootstrap::TX_PROXY, TBootstrap::FLAT_TX_PROXY,
            TBootstrap::CMS, TBootstrap::CONSOLE, TBootstrap::NODE_BROKER, TBootstrap::TENANT_SLOT_BROKER, TBootstrap::DBS_CONTROLLER,
        };
        struct TMatches {
            size_t Last = 0;
            size_t Count = 0;

            void Add(size_t projection) {
                if (Last != projection) {
                    Last = projection;
                    ++Count;
                }
            }
        };
        struct TTablet {
            TBootstrap::ETabletType Type;
            THashMap<size_t, TMatches> Eligible;
        };
        TMap<ui64, TTablet> tablets;
        TVector<TMatches> compatible(nodes.size());
        size_t projection = 0;
        auto collect = [&](const TBootstrap& bootstrap) {
            for (const auto& tablet : bootstrap.GetTablet()) {
                if (tablet.GetStandBy() || !tablet.GetInfo().HasTabletID() || !IsIn(systemTypes, tablet.GetType())) {
                    continue;
                }
                auto& entry = tablets.try_emplace(tablet.GetInfo().GetTabletID(), TTablet{tablet.GetType(), {}}).first->second;
                if (projection) {
                    for (ui32 nodeId : tablet.GetNode()) {
                        if (auto index = nodeIndexes.find(nodeId); index != nodeIndexes.end() &&
                                compatible[index->second].Last == projection) {
                            entry.Eligible[index->second].Add(projection);
                        }
                    }
                }
            }
        };
        // A selector can remove a tablet from every applicable variant of a pile.
        collect(base.GetBootstrapConfig());
        EnumerateDistinctProjections(doc, sections, labels, [&](NFyaml::TNodeRef config, const TVector<size_t>& matches) {
            ++projection;
            for (size_t i : matches) {
                compatible[i].Add(projection);
            }
            collect(NYaml::ParseBootstrapPlacementConfig(ReadYamlNode(config)).GetBootstrapConfig());
        });

        TBootstrapPlacementValidation result;
        for (const auto& [id, tablet] : tablets) {
            TSet<TString> eligiblePiles;
            TSet<TString> uncertainPiles;
            size_t eligible = 0;
            for (const auto& [index, matches] : tablet.Eligible) {
                const auto& pile = getPileName(nodes.Get(index));
                if (matches.Count == compatible[index].Count) {
                    eligiblePiles.insert(pile);
                    ++eligible;
                } else {
                    uncertainPiles.insert(pile);
                }
            }
            for (const auto& pile : piles) {
                const auto& name = pile.GetName();
                if (emptyInactivePiles.contains(name) || eligiblePiles.contains(name)) {
                    continue;
                }
                TStringBuilder message;
                message << TBootstrap::ETabletType_Name(tablet.Type) << " tablet " << id;
                if (uncertainPiles.contains(name)) {
                    message << " bootstrap placement in pile '" << name << "' could not be verified because it depends on deployment labels.";
                    result.Warnings.emplace_back(message);
                } else {
                    message << " has no eligible bootstrap node in pile '" << name << "' and " << eligible
                        << " guaranteed eligible node(s) elsewhere. If pile '" << name << "' becomes primary, it cannot bootstrap this tablet."
                        << " Include an eligible node from this pile in the tablet's bootstrap configuration.";
                    if (bypassChecks) {
                        result.Warnings.emplace_back(message);
                    } else {
                        if (result.Error) {
                            result.Error += '\n';
                        }
                        result.Error += message;
                    }
                }
            }
        }
        if (result.Error) {
            result.Error += " Use --force to bypass the bootstrap placement check.";
        }
        return result;
    } catch (const std::exception& ex) {
        return {.Warnings = {TStringBuilder() << "Could not verify system tablet bootstrap placement: " << ex.what()}};
    }
}

} // namespace NKikimr::NYamlConfig
