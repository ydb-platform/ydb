#pragma once

#include <yql/essentials/core/project_settings/yql_project_settings.h>

#include <yql/essentials/sql/settings/flags/flags.h>
#include <yql/essentials/core/pg_settings/guc_settings.h>
#include <yql/essentials/public/langver/yql_langver.h>
#include <yql/essentials/public/sql_meta/statement_kind.h>
#include <yql/essentials/public/udf_meta/udf_meta.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/map.h>
#include <util/generic/maybe.h>
#include <util/generic/set.h>
#include <util/generic/vector.h>

namespace google::protobuf { // NOLINT(readability-identifier-naming)
class Arena;
} // namespace google::protobuf

namespace NYql {
class TIssues;
class IAutoParamBuilderFactory;
} // namespace NYql

namespace NSQLTranslation {

// Provider pragmas have a provider or cluster prefix. SQL pragmas have no prefix,
// except for the case-insensitive "yson." prefix.
bool IsTranslatorLevelPragma(TStringBuf name);

constexpr const size_t SQL_MAX_PARSER_ERRORS = 100;
constexpr const size_t SQL_MAX_PARSE_TREE_DEPTH = 4096;

enum class ESqlMode {
    QUERY = 0,
    LIMITED_VIEW = 1,
    LIBRARY = 2,
    SUBQUERY = 3,
    DISCOVERY = 4,
};

enum class EBindingsMode {
    // raise error
    DISABLED,
    // classic support for bindings
    ENABLED,
    // bindings.my_binding -> current_cluster.my_binding + raise warning
    DROP_WITH_WARNING,
    // bindings.my_binding -> current_cluster.my_binding
    DROP
};

enum class EYqlSelect {
    Disable,
    Auto,
    Force,
};

inline bool IsQueryMode(NSQLTranslation::ESqlMode mode) {
    return mode == NSQLTranslation::ESqlMode::QUERY || mode == NSQLTranslation::ESqlMode::DISCOVERY;
}

using TIncrementMonCounterFunction = std::function<void(const TString&, const TString&)>;

// persisted
enum class EV0Behavior: ui32 {
    Silent = 0,
    Report,
    Disable
};

class ISqlFeaturePolicy: public TThrRefBase {
public:
    ~ISqlFeaturePolicy() override = default;
    virtual bool Allow() const = 0;

    using TPtr = TIntrusivePtr<ISqlFeaturePolicy>;

    static TPtr MakeAlwaysDisallow();

    static TPtr MakeAlwaysAllow();

    static TPtr Make(bool allow);
};

struct TTableBindingSettings {
    TString ClusterType;
    THashMap<TString, TString> Settings;
};

struct TTranslationSettings {
    TTranslationSettings();
    google::protobuf::Arena* Arena = nullptr;

    NYql::TLangVersion LangVer = NYql::MinLangVersion;
    NYql::EBackportCompatibleFeaturesMode BackportMode = NYql::EBackportCompatibleFeaturesMode::None;
    THashMap<TString, TString> ClusterMapping;
    TString PathPrefix;
    // keys (cluster name) should be normalized
    THashMap<TString, TString> ClusterPathPrefixes;
    THashMap<TString, TString> ModuleMapping;
    THashSet<TString> Libraries;
    THashSet<TString> Flags;
    EYqlSelect YqlSelect = EYqlSelect::Disable;

    EBindingsMode BindingsMode;
    THashMap<TString, TTableBindingSettings> Bindings;
    bool SaveWorldDependencies = false;

    // each (name, type) entry in this map is equivalent to
    // DECLARE $name AS type;
    // NOTE: DECLARE statement in SQL text overrides entry in DeclaredNamedExprs
    TMap<TString, TString> DeclaredNamedExprs;

    ESqlMode Mode;
    TString DefaultCluster;
    TIncrementMonCounterFunction IncrementCounter;
    size_t MaxErrors;
    bool EndOfQueryCommit;
    TString File;
    bool EnableGenericUdfs;
    ui16 SyntaxVersion;
    TMaybe<TString> Syntax;
    bool AnsiLexer;
    bool Antlr4Parser; // TODO(YQL-19017): remove.
    bool PgParser;
    bool InferSyntaxVersion;
    EV0Behavior V0Behavior;
    bool V0ForceDisable;
    bool PGDisable;
    bool WarnOnV0;
    bool TestAntlr4; // TODO(YQL-19017): remove.
    TMaybe<size_t> MaxParseTreeDepth;
    ui32 GroupByLimit = 64;
    ui32 GroupByCubeLimit = 5;
    ISqlFeaturePolicy::TPtr V0WarnAsError;
    ISqlFeaturePolicy::TPtr DqDefaultAuto;
    ISqlFeaturePolicy::TPtr BlockDefaultAuto;
    bool AssumeYdbOnClusterWithSlash;
    TString DynamicClusterProvider;
    TString FileAliasPrefix;
    const NYql::TUdfMeta* UdfMeta = nullptr;

    TVector<ui32> PgParameterTypeOids;
    bool AutoParametrizeEnabled = false;
    bool AutoParametrizeValuesStmt = false;

    TGUCSettings::TPtr GUCSettings = std::make_shared<TGUCSettings>();
    bool UnicodeLiterals = false;

    TMaybe<TString> ApplicationName;
    bool PgSortNulls = false;
    NYql::IAutoParamBuilderFactory* AutoParamBuilderFactory = nullptr;
    bool EmitReadsForExists = true;
    bool AlwaysAllowExports = false;
    // Unset allows all kinds; an empty set allows only unclassified statements (queries, pragmas, etc.).
    TMaybe<TSet<NYql::EStatementKind>> AllowedStatementKinds;
    bool IsReplay = false;
    bool AllowTablesFunction = false;

    bool ValidateViewStatement = true;
    // Set during DEFAULT expression translation, including recompilation from schema metadata.
    bool IsDefaultExpression = false;

    TVector<TString> ExtraSystemColumnPrefixes;

    bool StrictConfigValidation = false;
    NYql::TProjectSettings ProjectSettings;
};

struct TParsedSettings {
    bool HasSyntaxV0 = false;
    bool HasSyntaxV1 = false;
    bool HasAnsiLexer = false;
    bool HasPgParser = false;
    TMaybe<TString> Syntax;

    bool ApplyTo(TTranslationSettings& settings, NYql::TIssues& issues) const;
};

bool ParseTranslationSettingsFromComments(const TString& query, TParsedSettings& parsed, NYql::TIssues& issues);

bool ParseTranslationSettings(const TString& query, TTranslationSettings& settings, NYql::TIssues& issues);

void ParseTranslationSettings(const TExtendedSqlFlags& flags, TTranslationSettings& settings);

} // namespace NSQLTranslation
