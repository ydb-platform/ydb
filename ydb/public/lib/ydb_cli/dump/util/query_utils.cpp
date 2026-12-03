#include "query_utils.h"

#include <yql/essentials/ast/yql_ast_escaping.h>
#include <yql/essentials/parser/proto_ast/gen/v1_antlr4/SQLv1Antlr4Lexer.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/v1/format/sql_format.h>
#include <yql/essentials/sql/v1/proto_parser/proto_parser.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/antlr4_ansi/proto_parser.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <library/cpp/protobuf/util/simple_reflection.h>

#include <util/folder/pathsplit.h>
#include <util/stream/str.h>
#include <util/string/builder.h>
#include <util/string/strip.h>
#include <util/string/subst.h>

#include <re2/re2.h>

#include <format>

namespace NYdb::NDump {

using namespace NSQLv1Generated;


TPathSplitUnix RewriteAbsolutePath(const TPathSplitUnix& pathSplit, TStringBuf backupRoot, TStringBuf restoreRoot) {
    TPathSplitUnix backupRootSplit(backupRoot);

    size_t matchedParts = 0;
    while (matchedParts < pathSplit.size() && matchedParts < backupRootSplit.size()
        && pathSplit[matchedParts] == backupRootSplit[matchedParts]
    ) {
        ++matchedParts;
    }

    TPathSplitUnix restoreRootSplit(restoreRoot);
    for (size_t unmatchedParts = matchedParts + 1; unmatchedParts <= backupRootSplit.size(); ++unmatchedParts) {
        restoreRootSplit.AppendComponent("..");
    }

    return restoreRootSplit.AppendMany(pathSplit.begin() + matchedParts, pathSplit.end());
}

TString RewriteAbsolutePath(TStringBuf path, TStringBuf backupRoot, TStringBuf restoreRoot) {
    if (backupRoot == restoreRoot) {
        return TString(path);
    }

    TPathSplitUnix pathSplit(path);
    return RewriteAbsolutePath(pathSplit, backupRoot, restoreRoot).Reconstruct();
}

namespace {

struct TPathRewriter {
    const TString Database;
    const TStringBuf BackupRoot;
    const TStringBuf RestoreRoot;
    const TStringBuf BackupPathPrefix;
    const TStringBuf RestorePathPrefix;

    static TString BuildDatabaseToken(TStringBuf database) {
        if (database) {
            return TStringBuilder() << "`" << database << "/";
        } else {
            return "";
        }
    }

    static bool IsAbsolutePath(TStringBuf path) {
        return path.StartsWith("`/") && path.EndsWith('`');
    }

    bool IsInDatabase(TStringBuf path) const {
        return path.StartsWith(Database);
    }

    TString RewriteAbsolutePath(TStringBuf path) const {
        if (BackupRoot == RestoreRoot) {
            return TString(path);
        }

        return TStringBuilder() << '`' << NDump::RewriteAbsolutePath(path.Skip(1).Chop(1), BackupRoot, RestoreRoot) << '`';
    }

    TPathSplitUnix BuildAbsolutePath(TStringBuf path) const {
        Y_DEBUG_ABORT_UNLESS(!IsAbsolutePath(path));
        if (path.StartsWith('`')) {
            Y_DEBUG_ABORT_UNLESS(path.EndsWith('`'));
            path.Skip(1).Chop(1);
        }
        TPathSplitUnix prefixSplit(BackupPathPrefix);
        TPathSplitUnix pathSplit(path);
        prefixSplit.AppendMany(pathSplit.begin(), pathSplit.end());
        return prefixSplit;
    }

    TString BuildRelativePath(const TPathSplitUnix& absoluteSplit) const {
        Y_DEBUG_ABORT_UNLESS(absoluteSplit.IsAbsolute);
        TPathSplitUnix relativeSplit;
        TPathSplitUnix prefixSplit(RestorePathPrefix);
        size_t matchedParts = 0;
        while (matchedParts < size(absoluteSplit) && matchedParts < size(prefixSplit) && absoluteSplit[matchedParts] == prefixSplit[matchedParts]) {
            // skip equal path components
            ++matchedParts;
        }
        for (size_t unmatchedParts = matchedParts; unmatchedParts < size(prefixSplit); ++unmatchedParts) {
            relativeSplit.AppendComponent("..");
        }
        relativeSplit.AppendMany(absoluteSplit.begin() + matchedParts, absoluteSplit.end());
        return relativeSplit.Reconstruct();
    }

public:
    explicit TPathRewriter(TStringBuf database, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix)
        : Database(BuildDatabaseToken(database))
        , BackupRoot(backupRoot)
        , RestoreRoot(restoreRoot)
        , BackupPathPrefix(backupPathPrefix)
        , RestorePathPrefix(restorePathPrefix)
    {
    }

    TString operator()(const TString& path) const {
        if (IsAbsolutePath(path)) {
            if (!Database || IsInDatabase(path)) {
                return RewriteAbsolutePath(path);
            }
        } else if (!BackupPathPrefix.empty() && !RestorePathPrefix.empty()) {
            return TStringBuilder() << '`' << BuildRelativePath(NDump::RewriteAbsolutePath(BuildAbsolutePath(path), BackupRoot, RestoreRoot)) << '`';
        }

        return path;
    }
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

} // anonymous

TString GetBackupRoot(const TString& query) {
    return GetToken(query, R"(-- backup root: ")");
}

TString GetDatabase(const TString& query) {
    return GetToken(query, R"(-- database: ")");
}

bool GetQueryStringValue(const TString& query, TStringBuf name, TString& value, NYql::TIssues& issues) {
    value.clear();
    TStringInput input(query);
    const TString prefix = TStringBuilder() << name << " = ";
    TString line;
    while (input.ReadLine(line)) {
        StripInPlace(line);
        if (!line.StartsWith(prefix)) {
            continue;
        }

        const TStringBuf literal = TStringBuf(line).SubStr(prefix.size());
        if (!literal.StartsWith('\'')) {
            issues.AddIssue(TStringBuilder() << "Expected a string literal for " << name);
            return false;
        }
        TStringStream decoded;
        size_t readBytes = 0;
        const auto status = NYql::UnescapeArbitraryAtom(literal.SubStr(1), '\'', &decoded, &readBytes);
        if (status != NYql::EUnescapeResult::OK) {
            issues.AddIssue(TStringBuilder() << "Invalid string literal for " << name << ": " << NYql::UnescapeResultToString(status));
            return false;
        }
        const auto tail = StripString(literal.SubStr(readBytes + 1));
        if (!tail.empty() && tail != ",") {
            issues.AddIssue(TStringBuilder() << "Unexpected text after string literal for " << name);
            return false;
        }
        value = decoded.Str();
        return true;
    }
    return true;
}

TVector<TSecretSetting> GetSecretSettings(const TString& query, NYql::TIssues* issues) {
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
        TString secretSettingValue;
        NYql::TIssues parseIssues;
        if (!GetQueryStringValue(query, settingName, secretSettingValue, parseIssues)) {
            if (issues) {
                issues->AddIssues(parseIssues);
            }
            return {};
        }
        if (!secretSettingValue) {
            continue;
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

template <typename TRef>
TString RewriteRefs(const TRule_sql_query& query, TStringBuf db, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix) {
    TTokenCollector tokenCollector(TPathRewriter(db, backupRoot, restoreRoot, backupPathPrefix, restorePathPrefix));
    VisitAllFields<TRef>(query, tokenCollector);
    return tokenCollector.Tokens;
}

template <typename TRef>
bool RewriteRefs(TString& queryStr, TStringBuf db, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix, NYql::TIssues& issues) {
    TRule_sql_query queryProto;
    if (!SqlToProtoAst(queryStr, queryProto, issues)) {
        return false;
    }

    const auto rewrittenQuery = RewriteRefs<TRef>(queryProto, db, backupRoot, restoreRoot, backupPathPrefix, restorePathPrefix);
    // formatting here is necessary for the view to have pretty text inside it after the creation
    if (!Format(rewrittenQuery, queryStr, issues)) {
        return false;
    }

    return true;
}

bool RewriteTableRefs(TString& query, TStringBuf backupRoot, TStringBuf restoreRoot, TStringBuf backupPathPrefix, TStringBuf restorePathPrefix, NYql::TIssues& issues) {
    return RewriteRefs<TRule_an_id_table>(query, "", backupRoot, restoreRoot, backupPathPrefix, restorePathPrefix, issues);
}

bool RewriteObjectRefs(TString& query, TStringBuf restoreRoot, NYql::TIssues& issues) {
    return RewriteRefs<TRule_object_ref>(query, GetDatabase(query), GetBackupRoot(query), restoreRoot, "", "", issues);
}

bool RewriteCreateQuery(TString& query, std::string_view pattern, const std::string& dbPath, NYql::TIssues& issues) {
    const auto searchPattern = std::vformat(pattern, std::make_format_args("\\S+"));
    auto replacement = std::vformat(pattern, std::make_format_args(dbPath));
    // RE2 replacement strings interpret backslashes independently of SQL literals.
    SubstGlobal(replacement, "\\", "\\\\");
    if (re2::RE2::Replace(&query, searchPattern, replacement)) {
        return true;
    }

    issues.AddIssue(TStringBuilder() << "Pattern: \"" << pattern << "\" was not found: " << query.Quote());
    return false;
}

TString EscapeSqlString(TStringBuf value) {
    TStringStream quoted;
    NYql::EscapeArbitraryAtom(value, '"', &quoted);
    auto escaped = quoted.Str().substr(1, quoted.Str().size() - 2);
    // EscapeArbitraryAtom escapes double quotes; our SQL literals use single quotes.
    SubstGlobal(escaped, "'", "\\'");
    return escaped;
}

std::string KeyValueToString(std::string_view key, std::string_view value) {
    // indented to follow the default YQL formatting
    return std::format("  {} = '{}'", key, EscapeSqlString(value).c_str());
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
    NYql::TIssues& issues)
{
    for (auto& secretSetting : secretSettings) {
        if (!RewriteCreateQuery(query, secretSetting.Name + " = '{}'", EscapeSqlString(secretSetting.Value), issues)) {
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
    auto secretSettings = GetSecretSettings(query, &issues);
    if (!issues.Empty()) {
        return false;
    }
    RewriteSecretSettings(secretSettings, GetDatabase(query), dbRestoreRoot);
    if (!RewriteQuerySecrets(query, secretSettings, issues)) {
        return false;
    }

    return true;
}

} // NYdb::NDump
