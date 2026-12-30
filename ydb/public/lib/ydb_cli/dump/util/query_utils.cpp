#include "query_references.h"
#include "query_utils.h"

#include <ydb/public/lib/ydb_cli/common/ydb_path.h>

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/v1/format/sql_format.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/proto_parser.h>

#include <re2/re2.h>

#include <util/folder/pathsplit.h>
#include <util/generic/algorithm.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/strip.h>

#include <format>

namespace NYdb::NDump {

using namespace NQueryReferences;
using namespace NSQLv1Generated;
using namespace NSQLTranslationV1;

namespace {

constexpr TStringBuf DatabaseHeader = R"(-- database: ")";
constexpr TStringBuf BackupRootHeader = R"(-- backup root: ")";

class TAbsolutePathRewriter {
public:
    TAbsolutePathRewriter(const TString& backupDatabase, const TString& restoreDatabase, TStringBuf backupRoot, TStringBuf restoreRoot, NYql::TIssues& issues)
        : BackupDatabase(NConsoleClient::CanonizeYdbPath(backupDatabase))
        , RestoreDatabase(NConsoleClient::CanonizeYdbPath(restoreDatabase))
        , BackupRoot(backupRoot)
        , RestoreRoot(restoreRoot)
        , Issues(issues)
    {
        SetupRootPath(BackupRoot, BackupDatabase, "backup", BackupRootSplit);
        SetupRootPath(RestoreRoot, RestoreDatabase, "restore", RestoreRootSplit);

        if (!InvalidPathsReason) {
            SameBackupRoots = JoinPathWithDatabase(BackupDatabase, BackupRootSplit) == JoinPathWithDatabase(RestoreDatabase, RestoreRootSplit);
        }
    }

    TString RelocateAbsolute(const TString& path) {
        return RelocateAbsolutePath(path).value_or(path);
    }

protected:
    static std::pair<TPathSplitUnix, size_t> AbsolutePathToRelative(const TPathSplitUnix& absolutePath, const TPathSplitUnix& relativeToPath) {
        size_t matchedParts = 0;
        while (matchedParts < absolutePath.size() && matchedParts < relativeToPath.size() && absolutePath[matchedParts] == relativeToPath[matchedParts]) {
            ++matchedParts;
        }

        TPathSplitUnix relativePathSplit;
        for (size_t unmatchedParts = matchedParts + 1; unmatchedParts <= relativeToPath.size(); ++unmatchedParts) {
            relativePathSplit.AppendComponent("..");
        }

        relativePathSplit.AppendMany(absolutePath.begin() + matchedParts, absolutePath.end());
        return {relativePathSplit, relativeToPath.size() - matchedParts};
    }

    std::optional<TString> RelocateAbsolutePath(const TString& path, bool pathCanonized = false) {
        if (InvalidPathsReason) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << ": " << InvalidPathsReason);
            return std::nullopt;
        }

        if (SameBackupRoots) {
            return path;
        }

        const auto& canonizedPath = pathCanonized ? path : NConsoleClient::CanonizeYdbPath(path);
        TStringBuf pathBuf(canonizedPath);
        if (!pathBuf.SkipPrefix(BackupDatabase) || (pathBuf && !pathBuf.StartsWith('/'))) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << " outside backup database " << BackupDatabase.Quote());
            return std::nullopt;
        }

        const TPathSplitUnix pathSplit(pathBuf);
        if (!IsPathCanonized(pathBuf, pathSplit)) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << " that contains dot segments");
            return std::nullopt;
        }

        auto [relativePath, unmatchedParts] = AbsolutePathToRelative(pathSplit, BackupRootSplit);
        if (unmatchedParts > RestoreRootSplit.size()) {
            unmatchedParts -= RestoreRootSplit.size();
            Warn(TStringBuilder() << "Path " << path.Quote() << " resolves outside restore database " << RestoreDatabase.Quote()
                                  << " from restore folder " << JoinPathWithDatabase(RestoreDatabase, RestoreRootSplit).Quote()
                                  << ", skipped " << unmatchedParts << (unmatchedParts == 1 ? " path segment" : " path segments"));
        } else {
            unmatchedParts = 0;
        }

        return JoinPathWithDatabase(RestoreDatabase, TPathSplitUnix(RestoreRootSplit).AppendMany(relativePath.begin() + unmatchedParts, relativePath.end()));
    }

    void Warn(const TString& message) {
        Issues.AddIssue(message);
        Issues.back().Severity = NYql::TSeverityIds::S_WARNING;
    }

    const TString BackupDatabase;
    const TString RestoreDatabase;
    TPathSplitUnix BackupRootSplit;
    TPathSplitUnix RestoreRootSplit;
    bool SameBackupRoots = false;

private:
    static TString JoinPathWithDatabase(const TString& database, const TPathSplitUnix& path) {
        return NConsoleClient::CanonizeYdbPath(NConsoleClient::JoinYdbPath({database, path.Reconstruct()}));
    }

    static bool IsPathCanonized(TStringBuf path, const TPathSplitUnix& pathSplit) {
        if (path != pathSplit.Reconstruct()) {
            return false;
        }
        return pathSplit.empty() || pathSplit.front() != "..";
    }

    void SetupRootPath(TString& path, const TString& database, const TString& name, TPathSplitUnix& destination) {
        if (path && !path.StartsWith('/') && !database) {
            InvalidPathsReason = TStringBuilder() << "cannot resolve relative " << name << " root " << path.Quote() << " without a database";
            return;
        }

        path = NConsoleClient::CanonizeYdbPath(path);

        TStringBuf pathBuf(path);
        if (!pathBuf.SkipPrefix(database) || (pathBuf && !pathBuf.StartsWith('/'))) {
            InvalidPathsReason = TStringBuilder() << name << " root " << path.Quote() << " is outside " << name << " database " << database.Quote();
            return;
        }

        if (path = pathBuf) {
            destination = TPathSplitUnix(path);
            if (!IsPathCanonized(path, destination)) {
                InvalidPathsReason = TStringBuilder() << name << " root " << path.Quote() << " path contains dot only segments";
                return;
            }
        }
    }

    TString BackupRoot;
    TString RestoreRoot;
    TString InvalidPathsReason;
    NYql::TIssues& Issues;
};

struct TRelocatedTable {
    const TTableReference& Table;
    TString RelocatedPath;
};

class TPathRewriter final: public TAbsolutePathRewriter {
public:
    using TAbsolutePathRewriter::TAbsolutePathRewriter;

    void SetPathPrefix(const TString& backupPathPrefix, const TString& restorePathPrefix) {
        BackupPathPrefix = backupPathPrefix ? backupPathPrefix : BackupDatabase;
        RestorePathPrefix = restorePathPrefix ? restorePathPrefix : RestoreDatabase;
        BackupPathPrefixSplit = CanonizePrefix(BackupPathPrefix);
        RestorePathPrefixSplit = CanonizePrefix(RestorePathPrefix);
    }

    TString Relocate(const TString& path) {
        if (path.StartsWith('/')) {
            return RelocateAbsolute(path);
        }

        return RelocateRelativePath(path);
    }

    TString CommonTablePrefix(const TVector<TRelocatedTable>& tables) const {
        TStringBuf relativePrefix;
        for (const auto& [table, relocated] : tables) {
            if (table.Path.StartsWith('/') || table.Path == relocated) {
                continue;
            }

            TStringBuf prefix(relocated);
            const TPathSplitUnix path(table.Path);
            if (!path.empty() && prefix.ChopSuffix(path.Reconstruct()) && prefix.ChopSuffix("/") && prefix) {
                relativePrefix = prefix;
                // A leading ".." leaves the prefix ambiguous until we see a path below it.
                if (path.front() != "..") {
                    break;
                }
            }
        }

        if (!relativePrefix) {
            return {};
        }

        const auto common = TPathSplitUnix(RestorePathPrefixSplit).ParsePart(relativePrefix);
        for (const auto& [table, relocated] : tables) {
            if (!table.Path.StartsWith('/') &&
                TPathSplitUnix(common).ParsePart(table.Path) != TPathSplitUnix(RestorePathPrefixSplit).ParsePart(relocated)) {
                return {};
            }
        }

        return common.Reconstruct();
    }

private:
    static TPathSplitUnix CanonizePrefix(TStringBuf prefix) {
        TPathSplitUnix split(prefix);
        split.IsAbsolute = !prefix.empty();
        return split;
    }

    TString RelocateRelativePath(const TString& path) {
        if (SameBackupRoots && BackupPathPrefixSplit.IsAbsolute == RestorePathPrefixSplit.IsAbsolute &&
            BackupPathPrefixSplit == RestorePathPrefixSplit) {
            return path;
        }

        const TPathSplitUnix pathSplit(path);
        const auto absolutePath = TPathSplitUnix(BackupPathPrefixSplit).AppendMany(pathSplit.begin(), pathSplit.end()).Reconstruct();
        const auto& relocatedPath = RelocateAbsolutePath(absolutePath, /* pathCanonized */ true);
        if (!relocatedPath) {
            return path;
        }

        return AbsolutePathToRelative(TPathSplitUnix(*relocatedPath), RestorePathPrefixSplit).first.Reconstruct();
    }

    TPathSplitUnix BackupPathPrefixSplit;
    TPathSplitUnix RestorePathPrefixSplit;
    TString BackupPathPrefix;
    TString RestorePathPrefix;
};

class TReferenceRelocator {
public:
    TReferenceRelocator(const TString& backupDatabase, TStringBuf backupRoot, const TString& restoreDatabase, TStringBuf restoreRoot,
        TStringBuf objectDescription, NYql::TIssues& issues)
        : Paths(backupDatabase, restoreDatabase, backupRoot, restoreRoot, issues)
        , BackupDatabase(backupDatabase)
        , RestoreDatabase(restoreDatabase)
        , RestoreRoot(restoreRoot)
        , ObjectDescription(objectDescription)
        , Issues(issues)
    {
    }

    TReferenceReplacements Relocate(const TQueryReferences& references) {
        Replacements.Identifiers.reserve(references.Clusters.size() + references.Tables.size());
        RelocatePrefixes(references.Prefixes);

        for (const auto& cluster : references.Clusters) {
            auto path = Paths.RelocateAbsolute(AbsolutePath(cluster.Path, BackupDatabase));
            if (path != cluster.Path) {
                Replacements.Identifiers.push_back({ cluster.TokenIndex, std::move(path) });
            }
        }

        RelocateTables(references);
        return std::move(Replacements);
    }

private:
    struct TPathPrefix {
        TString Backup;
        std::optional<size_t> PragmaIndex;
    };

    static TString AbsolutePath(TStringBuf path, TStringBuf prefix) {
        if (path.StartsWith('/')) {
            return TString(path);
        }

        TPathSplitUnix split(prefix);
        const TPathSplitUnix relative(path);
        split.AppendMany(relative.begin(), relative.end());
        return split.Reconstruct();
    }

    const TPathPrefix& LocalPrefix() const {
        if (ClusterPrefix.Backup) {
            return ClusterPrefix;
        }

        return ProviderPrefix.Backup ? ProviderPrefix : GlobalPrefix;
    }

    void RelocatePrefixes(const TVector<TPrefixPragma>& prefixes) {
        Replacements.Prefixes = prefixes;
        for (size_t i = 0; i < prefixes.size(); ++i) {
            auto& pragma = Replacements.Prefixes[i];
            const TStringBuf base = pragma.RelativeNameToken ? BackupDatabase : TStringBuf("/");
            TPathPrefix prefix;
            prefix.PragmaIndex = i;

            if (pragma.RelativeNameToken || pragma.Path) {
                prefix.Backup = TPathSplitUnix(base).ParsePart(pragma.Path).Reconstruct();
                pragma.Path = prefix.Backup ? Paths.RelocateAbsolute(prefix.Backup) : TString();
            }

            // Every pragma is relocated, but only the last one per scope affects table lookup.
            switch (pragma.Scope) {
                case EPrefixScope::Global:
                    GlobalPrefix = std::move(prefix);
                    break;
                case EPrefixScope::Provider:
                    ProviderPrefix = std::move(prefix);
                    break;
                case EPrefixScope::Cluster:
                    ClusterPrefix = std::move(prefix);
                    break;
            }
        }
    }

    void SetPrefix(const TPathPrefix& prefix, EPrefixScope scope, const TString& path) {
        // A later pragma, even an empty one, overrides a prepended prefix.
        if (prefix.PragmaIndex) {
            Replacements.Prefixes[*prefix.PragmaIndex].Path = path;
        } else {
            Replacements.ImplicitPrefix = TImplicitPrefix{ scope, path };
        }
    }

    bool NeedsImplicitPrefix(const TQueryReferences& references) const {
        if (RestoreRoot == RestoreDatabase || LocalPrefix().Backup) {
            return false;
        }

        if (references.HasComputedTable) {
            return true;
        }

        return (!BackupDatabase || !RestoreDatabase) && AnyOf(references.Tables, [](const auto& table) {
            return !table.Path.StartsWith('/');
        });
    }

    void RelocateTables(const TQueryReferences& references) {
        const bool needsPrefix = NeedsImplicitPrefix(references);
        if (needsPrefix) {
            SetPrefix(GlobalPrefix, EPrefixScope::Global, TString(RestoreRoot));
        }

        if (references.Tables.empty()) {
            return;
        }

        const auto& prefix = LocalPrefix();
        if (prefix.Backup) {
            Paths.SetPathPrefix(prefix.Backup, Replacements.Prefixes[*prefix.PragmaIndex].Path);
        } else {
            // Clearing the global prefix makes YDB look up names from the schema root.
            const TString base = GlobalPrefix.PragmaIndex ? "/" : "";
            Paths.SetPathPrefix(base, needsPrefix ? TString(RestoreRoot) : base);
        }

        TVector<TRelocatedTable> tables;
        tables.reserve(references.Tables.size());
        for (const auto& table : references.Tables) {
            if (!BackupDatabase && !prefix.Backup && !table.Path.StartsWith('/')) {
                Issues.AddIssue(TStringBuilder() << "The backup does not specify the source database for " << ObjectDescription
                                                 << ". Check that relative path " << table.Path.Quote() << " resolves under "
                                                 << TString(RestoreRoot).Quote());
                Issues.back().Severity = NYql::TSeverityIds::S_WARNING;
                continue;
            }

            tables.push_back({ table, Paths.Relocate(table.Path) });
        }

        // A shared prefix preserves the implicit aliases of relative table names.
        TString commonPrefix;
        if (!references.HasComputedTable && !references.HasComputedPrefix && !needsPrefix && RestoreDatabase) {
            commonPrefix = Paths.CommonTablePrefix(tables);
            if (commonPrefix) {
                SetPrefix(ClusterPrefix, EPrefixScope::Cluster, commonPrefix);
            }
        }

        for (const auto& [table, relocated] : tables) {
            const auto& path = commonPrefix && !table.Path.StartsWith('/') ? table.Path : relocated;
            const bool changed = path != table.Path;
            const bool qualify = references.IsVisibleCte(table.VisibleCte, path);
            if (changed || qualify) {
                Replacements.Identifiers.push_back({ table.TokenIndex, changed ? std::optional(path) : std::nullopt, qualify });
            }
        }
    }

    TPathRewriter Paths;
    const TStringBuf BackupDatabase;
    const TStringBuf RestoreDatabase;
    const TStringBuf RestoreRoot;
    const TStringBuf ObjectDescription;
    NYql::TIssues& Issues;
    TPathPrefix GlobalPrefix;
    TPathPrefix ProviderPrefix;
    TPathPrefix ClusterPrefix;
    TReferenceReplacements Replacements;
};

TString GetToken(TStringInput query, TStringBuf pattern) {
    TString line;
    while (query.ReadLine(line)) {
        StripInPlace(line);

        if (line.StartsWith(pattern)) {
            return TString(TStringBuf(line).Skip(pattern.size()).Chop(1 /* last " */));
        }
    }

    return "";
}

}   // namespace

TReferenceReplacements NQueryReferences::RelocateReferences(const TQueryReferences& references, const TString& backupDatabase,
    TStringBuf backupRoot, const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf objectDescription, NYql::TIssues& issues) {
    return TReferenceRelocator(backupDatabase, backupRoot, restoreDatabase, restoreRoot, objectDescription, issues).Relocate(references);
}

std::optional<TReferenceRewriteResult> RewriteQueryReferences(TQueryTokens& query, const NProtoBuf::Message& root, const TString& backupDatabase,
    TStringBuf backupRoot, const TString& restoreDatabase, TStringBuf restoreRoot, TStringBuf objectDescription, NYql::TIssues& issues) {
    const auto references = CollectReferences(query, root, /* collectPaths */ !restoreRoot.empty(), objectDescription, issues);
    if (!references) {
        return std::nullopt;
    }

    TReferenceRewriteResult result;
    result.UsesExternalCluster = references->UsesExternalCluster;

    if (restoreRoot) {
        const auto replacements =
            RelocateReferences(*references, backupDatabase, backupRoot, restoreDatabase, restoreRoot, objectDescription, issues);
        result.ImplicitPrefixPragma = ApplyReplacements(query, replacements);
    }

    return result;
}

TString RewriteAbsolutePath(const TString& path, TStringBuf backupRoot, TStringBuf restoreRoot, const TString& backupDatabase,
    const TString& restoreDatabase, NYql::TIssues* issues) {
    NYql::TIssues ignored;
    return TAbsolutePathRewriter(backupDatabase, restoreDatabase, backupRoot, restoreRoot, issues ? *issues : ignored).RelocateAbsolute(path);
}

TString StripBackupHeaders(TStringBuf query) {
    TStringBuf body = query;
    for (const auto header : { DatabaseHeader, BackupRootHeader }) {
        if (body.StartsWith(header)) {
            body.NextTok('\n');
        }
    }

    // Removing the headers must not turn a comment into a translation directive.
    TString sql(body);
    const auto first = StripStringLeft(body);
    if (body.size() != query.size() && first.StartsWith("--!")) {
        sql.insert(body.size() - first.size() + 2, " ");
    }

    return sql;
}

TString GetBackupRoot(const TString& query) {
    // Older C++ dumps stored absolute backup roots without the leading slash.
    auto root = GetToken(query, BackupRootHeader);
    if (root && !root.StartsWith('/')) {
        root.prepend('/');
    }

    return root;
}

TString GetDatabase(const TString& query) {
    return GetToken(query, DatabaseHeader);
}

TVector<TSecretSetting> GetSecretSettings(const TString& query) {
    static const TVector<TString> SECRET_SETTING_NAMES = [] {
        static const TVector<TString> settings = {
            "TOKEN_SECRET",
            "PASSWORD_SECRET",
            "SERVICE_ACCOUNT_SECRET",
            "AWS_ACCESS_KEY_ID_SECRET",
            "AWS_SECRET_ACCESS_KEY_SECRET",
        };
        TVector<TString> result;
        for (const auto& name : settings) {
            result.push_back(name + "_NAME");
            result.push_back(name + "_PATH");
        }

        return result;
    }();

    TVector<TSecretSetting> result;
    for (const auto& settingName : SECRET_SETTING_NAMES) {
        auto secretSettingValue = GetToken(query, settingName + " = '");
        if (!secretSettingValue) {
            continue;
        }
        if (secretSettingValue.EndsWith("'")) {
            secretSettingValue.resize(secretSettingValue.size() - 1);
        }
        result.push_back(TSecretSetting{
            .Name = settingName,
            .Value = secretSettingValue,
        });
    }

    return result;
}

bool TQueryTokens::Parse(const TString& sql, TRule_sql_query& ast, NYql::TIssues& issues) {
    NSQLTranslation::TTranslationSettings settings;
    if (!NSQLTranslation::ParseTranslationSettings(sql, settings, issues)) {
        return false;
    }

    if (settings.SyntaxVersion == 0) {
        issues.AddIssue("cannot handle YQL syntax version 0");
        return false;
    }

    {
        TParsers parsers;
        parsers.Antlr4 = MakeAntlr4ParserFactory();
        parsers.Antlr4Ansi = MakeAntlr4AnsiParserFactory();

        google::protobuf::Arena arena;
        const auto* parserProto = SqlAST(parsers, sql, "query", issues, NSQLTranslation::SQL_MAX_PARSER_ERRORS, settings.AnsiLexer, &arena);
        if (!parserProto) {
            return false;
        }

        ast = static_cast<const TSQLv1ParserAST&>(*parserProto).GetRule_sql_query();
    }

    TLexers lexers;
    lexers.Antlr4 = MakeAntlr4LexerFactory();
    lexers.Antlr4Ansi = MakeAntlr4AnsiLexerFactory();
    AnsiLexer = settings.AnsiLexer;
    auto lexer = MakeLexer(lexers, AnsiLexer);
    Tokens.clear();
    return NSQLTranslation::Tokenize(*lexer, sql, "", Tokens, issues, NSQLTranslation::SQL_MAX_PARSER_ERRORS);
}

TStringBuf TQueryTokens::LexerDirective() const {
    return AnsiLexer ? "--!ansi_lexer\n" : "";
}

bool Format(const TString& query, TString& formattedQuery, NYql::TIssues& issues) {
    google::protobuf::Arena arena;
    NSQLTranslation::TTranslationSettings settings;
    settings.Arena = &arena;

    NSQLTranslationV1::TLexers lexers;
    lexers.Antlr4 = NSQLTranslationV1::MakeAntlr4LexerFactory();
    lexers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiLexerFactory();
    NSQLTranslationV1::TParsers parsers;
    parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory();
    parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory();

    auto formatter = NSQLFormat::MakeSqlFormatter(lexers, parsers, settings);
    return formatter->Format(query, formattedQuery, issues);
}

bool RewriteCreateQuery(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues) {
    const auto searchPattern = std::vformat(pattern, std::make_format_args("\\S+"));
    if (re2::RE2::Replace(&query, searchPattern, std::vformat(pattern, std::make_format_args(dbPath)))) {
        return true;
    }

    issues.AddIssue(TStringBuilder() << "Pattern: \"" << pattern << "\" was not found: " << query.Quote());
    return false;
}

std::string KeyValueToString(std::string_view key, std::string_view value) {
    // indented to follow the default YQL formatting
    return std::format("  {} = '{}'", key, value);
}

bool IsSchemaSecret(TStringBuf secretName) {
    return secretName.StartsWith('/');
}

void RewriteSecretSettings(
    TVector<TSecretSetting>& secretSettings,
    const TString& database,
    const TString& dbRestoreRoot)
{
    for (auto& secretSetting : secretSettings) {
        if (IsSchemaSecret(secretSetting.Value)) {
            secretSetting.Value = RewriteAbsolutePath(secretSetting.Value, database, dbRestoreRoot);
        }
    }
}

bool RewriteQuerySecrets(
    TString& query,
    TVector<TSecretSetting>& secretSettings,
    NYql::TIssues issues)
{
    for (auto& secretSetting : secretSettings) {
        if (!RewriteCreateQuery(query, secretSetting.Name + " = '{}'", secretSetting.Value, issues)) {
           return false;
        }
    }

    return true;
}

bool RewriteQuerySecretsNoCheck(
    TString& query,
    const TString& dbRestoreRoot,
    NYql::TIssues& issues)
{
    auto secretSettings = GetSecretSettings(query);
    RewriteSecretSettings(secretSettings, GetDatabase(query), dbRestoreRoot);
    if (!RewriteQuerySecrets(query, secretSettings, issues)) {
        return false;
    }

    return true;
}

} // NYdb::NDump
