#include "query_utils.h"

#include <ydb/public/lib/ydb_cli/common/ydb_path.h>

#include <library/cpp/protobuf/util/simple_reflection.h>
#include <re2/re2.h>
#include <util/folder/pathsplit.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/strip.h>
#include <yql/essentials/parser/proto_ast/gen/v1_antlr4/SQLv1Antlr4Lexer.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/v1/format/sql_format.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/proto_parser.h>

#include <format>
#include <optional>

namespace NYdb::NDump {

using namespace NSQLv1Generated;

namespace {

class TAbsolutePathRewriter {
public:
    TAbsolutePathRewriter(
        const TString& backupDatabase, const TString& restoreDatabase, TStringBuf backupRoot, TStringBuf restoreRoot, NYql::TIssues& issues)
        : BackupDatabase(NConsoleClient::CanonizeYdbPath(backupDatabase))
        , RestoreDatabase(NConsoleClient::CanonizeYdbPath(restoreDatabase))
        , BackupRoot(backupRoot)
        , RestoreRoot(restoreRoot)
        , Issues(issues)
    {
        // Older dumps can omit the leading slash of an absolute backup root.
        if (BackupRoot && !BackupRoot.StartsWith('/')) {
            BackupRoot.prepend('/');
        }

        SetupRootPath(BackupRoot, BackupDatabase, "backup", BackupRootSplit);
        SetupRootPath(RestoreRoot, RestoreDatabase, "restore", RestoreRootSplit);
    }

    TString RelocateAbsolute(const TString& path) const {
        return RelocateAbsolutePath(path).value_or(path);
    }

protected:
    static std::pair<TPathSplitUnix, size_t> AbsolutePathToRelative(const TPathSplitUnix& absolutePath, const TPathSplitUnix& relativeToPath) {
        size_t matchedParts = 0;
        while (matchedParts < absolutePath.size() && matchedParts < relativeToPath.size() &&
               absolutePath[matchedParts] == relativeToPath[matchedParts]) {
            ++matchedParts;
        }

        TPathSplitUnix relativePathSplit;
        for (size_t i = matchedParts; i < relativeToPath.size(); ++i) {
            relativePathSplit.AppendComponent("..");
        }

        relativePathSplit.AppendMany(absolutePath.begin() + matchedParts, absolutePath.end());
        return { relativePathSplit, relativeToPath.size() - matchedParts };
    }

    std::optional<TString> RelocateAbsolutePath(const TString& path) const {
        if (InvalidPathsReason) {
            Warn(TStringBuilder() << "Skipping path " << path.Quote() << ": " << InvalidPathsReason);
            return std::nullopt;
        }

        if (BackupRoot == RestoreRoot) {
            return path;
        }

        const auto canonizedPath = NConsoleClient::CanonizeYdbPath(path);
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
            Warn(TStringBuilder() << "Path " << path.Quote() << " resolves outside restore database "
                                  << (RestoreDatabase ? RestoreDatabase.Quote() : "\"/\"") << " from restore folder " << RestoreRoot.Quote()
                                  << ", skipped " << unmatchedParts << (unmatchedParts == 1 ? " path segment" : " path segments"));
        } else {
            unmatchedParts = 0;
        }

        return JoinPathWithDatabase(
            RestoreDatabase, TPathSplitUnix(RestoreRootSplit).AppendMany(relativePath.begin() + unmatchedParts, relativePath.end()));
    }

private:
    void Warn(const TString& message) const {
        Issues.AddIssue(message);
        Issues.back().Severity = NYql::TSeverityIds::S_WARNING;
    }

    static TString JoinPathWithDatabase(const TString& database, const TPathSplitUnix& path) {
        const auto joined = NConsoleClient::CanonizeYdbPath(NConsoleClient::JoinYdbPath({ database, path.Reconstruct() }));
        return joined.empty() ? TString("/") : joined;
    }

    static bool IsPathCanonized(TStringBuf path, const TPathSplitUnix& pathSplit) {
        return path == pathSplit.Reconstruct() && (pathSplit.empty() || pathSplit.front() != "..");
    }

    void SetupRootPath(TString& path, const TString& database, TStringBuf name, TPathSplitUnix& destination) {
        if (path && !path.StartsWith('/') && !database) {
            InvalidPathsReason = TStringBuilder() << "cannot resolve relative " << name << " root " << path.Quote() << " without a database";
            return;
        }

        path = NConsoleClient::CanonizeYdbPath(path);

        TStringBuf pathBuf(path);
        if (!pathBuf.SkipPrefix(database) || (pathBuf && !pathBuf.StartsWith('/'))) {
            InvalidPathsReason = TStringBuilder()
                                 << name << " root " << path.Quote() << " is outside " << name << " database " << database.Quote();
            return;
        }

        if (pathBuf) {
            destination = TPathSplitUnix(pathBuf);
            if (!IsPathCanonized(pathBuf, destination)) {
                InvalidPathsReason = TStringBuilder() << name << " root " << path.Quote() << " contains dot segments";
                return;
            }
        }
    }

    const TString BackupDatabase;
    const TString RestoreDatabase;
    // The path splits hold views into these strings.
    TString BackupRoot;
    TString RestoreRoot;
    TPathSplitUnix BackupRootSplit;
    TPathSplitUnix RestoreRootSplit;
    TString InvalidPathsReason;
    NYql::TIssues& Issues;
};

class TPathRewriter final: public TAbsolutePathRewriter {
public:
    TPathRewriter(const TString& backupDatabase, const TString& restoreDatabase, TStringBuf backupRoot, TStringBuf restoreRoot,
        TStringBuf backupPathPrefix, TStringBuf restorePathPrefix, NYql::TIssues& issues)
        : TAbsolutePathRewriter(backupDatabase, restoreDatabase, backupRoot, restoreRoot, issues)
        , BackupPathPrefix(backupPathPrefix)
        , RestorePathPrefix(restorePathPrefix)
    {
    }

    TString operator()(const TString& token) const {
        TStringBuf path(token);
        if (path.StartsWith('`') && path.EndsWith('`')) {
            path.Skip(1).Chop(1);
            if (path.StartsWith('/')) {
                return TStringBuilder() << '`' << RelocateAbsolute(TString(path)) << '`';
            }
        }

        if (!BackupPathPrefix || !RestorePathPrefix) {
            return token;
        }

        TPathSplitUnix prefix(BackupPathPrefix);
        prefix.IsAbsolute = true;
        const auto absolute = prefix.ParsePart(path).Reconstruct();
        const auto relocated = RelocateAbsolutePath(absolute);
        if (!relocated) {
            return token;
        }

        const auto relative = AbsolutePathToRelative(TPathSplitUnix(*relocated), TPathSplitUnix(RestorePathPrefix)).first.Reconstruct();
        return TStringBuilder() << '`' << relative << '`';
    }

private:
    const TStringBuf BackupPathPrefix;
    const TStringBuf RestorePathPrefix;
};

struct TTokenCollector {
    explicit TTokenCollector(std::function<TString(const TString&)>&& pathRewriter = {})
        : PathRewriter(std::move(pathRewriter))
    {
    }

    void operator()(const NProtoBuf::Message& message) {
        if (const auto* token = dynamic_cast<const TToken*>(&message)) {
            const auto& value = token->GetValue();
            if (token->GetValue() != "<EOF>") {
                if (!Tokens.empty()) {
                    Tokens << ' ';
                }
                Tokens << (IsRefDescendent && PathRewriter ? PathRewriter(value) : value);
            }
        }
    }

    TStringBuilder Tokens;
    bool IsRefDescendent = false;
    std::function<TString(const TString&)> PathRewriter;
};

void VisitAllFields(const NProtoBuf::Message& msg, const std::function<bool(const NProtoBuf::Message&)>& callback) {
    const auto* md = msg.GetDescriptor();
    for (int i = 0; i < md->field_count(); ++i) {
        const auto* fd = md->field(i);
        NProtoBuf::TConstField field(msg, fd);
        if (field.IsMessage()) {
            for (size_t j = 0; j < field.Size(); ++j) {
                const auto& message = *field.Get<NProtoBuf::Message>(j);
                if (callback(message)) {
                    VisitAllFields(message, callback);
                }
            }
        }
    }
}

template <typename TRef>
void VisitAllFields(const NProtoBuf::Message& msg, TTokenCollector& callback) {
    const auto* md = msg.GetDescriptor();
    for (int i = 0; i < md->field_count(); ++i) {
        const auto* fd = md->field(i);
        NProtoBuf::TConstField field(msg, fd);
        if (field.IsMessage()) {
            for (size_t j = 0; j < field.Size(); ++j) {
                const auto& message = *field.Get<NProtoBuf::Message>(j);
                const auto* ref = dynamic_cast<const TRef*>(&message);
                if (ref) {
                    callback.IsRefDescendent = true;
                }

                callback(message);
                VisitAllFields<TRef>(message, callback);

                if (ref) {
                    callback.IsRefDescendent = false;
                }
            }
        }
    }
}

struct TTableRefValidator {
    // returns true if the message is not a table ref and we need to dive deeper to find it
    bool operator()(const NProtoBuf::Message& message) {
        const auto* ref = dynamic_cast<const TRule_table_ref*>(&message);
        if (!ref) {
            return true;
        }

        // implementation note: a better idea might be to create a custom grammar for validation
        if (ref->HasBlock3() && ref->GetBlock3().HasAlt1() && ref->GetBlock3().GetAlt1().HasRule_table_key1()) {
            // Table keys are considered save for view backups.
            return false;
        }

        // The only kind of table references in views that we really cannot restore are evaluated absolute paths:
        // $path = "/old_db" || "/t"; select * from $path;
        // If the view is being restored to a different database (like "/new_db"),
        // then the saved create view statement will need manual patching to succeed.
        TTokenCollector tokenCollector;
        VisitAllFields<TRule_table_ref>(*ref, tokenCollector);
        const TString refString = tokenCollector.Tokens;

        Issues.AddIssue(TStringBuilder() << "Please check that the reference: " << refString.Quote()
            << " contains no evaluated expressions."
        );
        Issues.back().Severity = NYql::TSeverityIds::S_WARNING;

        return false;
    }

    NYql::TIssues& Issues;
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

TString GetBackupRoot(const TString& query) {
    return GetToken(query, R"(-- backup root: ")");
}

TString GetDatabase(const TString& query) {
    return GetToken(query, R"(-- database: ")");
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

bool SqlToProtoAst(const TString& queryStr, TRule_sql_query& queryProto, NYql::TIssues& issues) {
    NSQLTranslation::TTranslationSettings settings;
    if (!NSQLTranslation::ParseTranslationSettings(queryStr, settings, issues)) {
        return false;
    }
    if (settings.SyntaxVersion == 0) {
        issues.AddIssue("cannot handle YQL syntax version 0");
        return false;
    }

    NSQLTranslationV1::TParsers parsers;
    parsers.Antlr4 = NSQLTranslationV1::MakeAntlr4ParserFactory();
    parsers.Antlr4Ansi = NSQLTranslationV1::MakeAntlr4AnsiParserFactory();

    google::protobuf::Arena arena;
    const auto* parserProto = NSQLTranslationV1::SqlAST(
        parsers, queryStr, "query", issues, NSQLTranslation::SQL_MAX_PARSER_ERRORS, settings.AnsiLexer, &arena
    );
    if (!parserProto) {
        return false;
    }

    queryProto = static_cast<const TSQLv1ParserAST&>(*parserProto).GetRule_sql_query();
    return true;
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

bool ValidateTableRefs(const TRule_sql_query& query, NYql::TIssues& issues) {
    TTableRefValidator tableRefValidator(issues);
    VisitAllFields(query, tableRefValidator);
    return tableRefValidator.Issues.Empty();
}

TString RewriteAbsolutePath(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot, const TString& backupDatabase,
    const TString& restoreDatabase, NYql::TIssues* issues) {
    NYql::TIssues ignored;
    return TAbsolutePathRewriter(backupDatabase, restoreDatabase, backupRoot, restoreRoot, issues ? *issues : ignored)
        .RelocateAbsolute(TString(path));
}

template <typename TRef>
bool RewriteRefs(TString& queryStr, const TString& backupDatabase, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix,
    TStringBuf restorePathPrefix, NYql::TIssues& issues, const TString& restoreDatabase = {}) {
    TRule_sql_query queryProto;
    if (!SqlToProtoAst(queryStr, queryProto, issues)) {
        return false;
    }

    const TPathRewriter paths(backupDatabase, restoreDatabase, backupRoot, restoreRoot, backupPathPrefix, restorePathPrefix, issues);
    TTokenCollector tokenCollector(std::cref(paths));
    VisitAllFields<TRef>(queryProto, tokenCollector);
    return Format(tokenCollector.Tokens, queryStr, issues);
}

bool RewriteTableRefs(TString& query, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix,
    NYql::TIssues& issues, const TString& backupDatabase, const TString& restoreDatabase) {
    return RewriteRefs<TRule_an_id_table>(
        query, backupDatabase, backupRoot, restoreRoot, backupPathPrefix, restorePathPrefix, issues, restoreDatabase);
}

bool RewriteObjectRefs(TString& query, TStringBuf restoreRoot, NYql::TIssues& issues) {
    return RewriteRefs<TRule_object_ref>(query, GetDatabase(query), GetBackupRoot(query), restoreRoot, "", "", issues);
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
