#include "table_bindings.h"

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {

namespace {

bool IsNameChar(char c) {
    return IsAsciiAlnum(c) || c == '_' || c == '-';
}

} // namespace

TStringBuf TTableBindings::QueryBody(TStringBuf sql, size_t literalBytes) {
    // The opening quote belongs to both the canonical prefix and the parser's raw token.
    constexpr size_t offset = PragmaPrefix.size() - 1;
    if (!HasPragma(sql) || !literalBytes || literalBytes >= sql.size() - offset) {
        return {};
    }
    return sql.Tail(offset + literalBytes);
}

TMaybe<TTableBindings> TTableBindings::Parse(TStringBuf json, TString& error) {
    if (json.size() > MaxBytes) {
        error = TStringBuilder() << "table bindings exceed " << MaxBytes << " bytes";
        return Nothing();
    }
    NJson::TJsonValue root;
    if (!NJson::ReadJsonTree(json, &root, /*throwOnError=*/false) || !root.IsMap()) {
        error = "table bindings must be a JSON object";
        return Nothing();
    }
    const auto& fields = root.GetMapSafe();
    const auto* version = fields.FindPtr("version");
    if (!version || !version->IsInteger() || version->GetInteger() != Version) {
        error = TStringBuilder() << "table bindings must have \"version\": " << Version;
        return Nothing();
    }
    const auto* tables = fields.FindPtr("tables");
    if (!tables || !tables->IsMap()) {
        error = "table bindings must have a \"tables\" object";
        return Nothing();
    }
    if (fields.size() != 2) {
        error = "table bindings must contain only \"version\" and \"tables\"";
        return Nothing();
    }
    const auto& entries = tables->GetMapSafe();
    if (entries.empty()) {
        error = "table bindings must not be empty";
        return Nothing();
    }
    if (entries.size() > MaxEntries) {
        error = TStringBuilder() << "table bindings exceed " << MaxEntries << " entries";
        return Nothing();
    }
    TTableBindings result;
    for (const auto& [logical, value] : entries) {
        if (!value.IsString() || value.GetString().empty()) {
            error = TStringBuilder() << "binding of " << logical.Quote() << " must be a non-empty string";
            return Nothing();
        }
        TStringBuf name = logical;
        if (!name.SkipPrefix(Prefix) || name.empty() || !AllOf(name, IsNameChar)) {
            error = TStringBuilder() << "logical table name " << logical.Quote() << " must be "
                << Prefix << " followed by letters, digits, underscores or hyphens";
            return Nothing();
        }
        const auto& physical = value.GetString();
        if (!physical.StartsWith('/') || physical.Contains(Prefix) || physical.Contains('`') || physical.Contains('\\')) {
            error = TStringBuilder() << "physical path " << physical.Quote() << " is not an absolute table path";
            return Nothing();
        }
        // A client can bind both sides of a self-join to the same table.
        result.ByLogical.emplace(logical, physical);
    }
    return result;
}

TMaybe<TTableBindings::TLocation> TTableBindings::Locate(TStringBuf path) const {
    for (size_t pos = path.find(Prefix); pos != TStringBuf::npos; pos = path.find(Prefix, pos + 1)) {
        // A path component: `/Root/foo-__ydb_bind/0` names a table of its own.
        if (pos != 0 && path[pos - 1] != '/') {
            continue;
        }
        const auto name = path.Tail(pos + Prefix.size()).Before('/');
        const size_t end = pos + Prefix.size() + name.size();
        if (const auto* physical = ByLogical.FindPtr(path.SubStr(pos, end - pos))) {
            return TLocation{pos, end, physical};
        }
    }
    return Nothing();
}

TString TTableBindings::Resolve(TStringBuf path) const {
    const auto location = Locate(path);
    if (!location) {
        return TString(path);
    }
    // The binding is absolute: it replaces the prefix the translator added to the logical name.
    return TString::Join(*location->Physical, path.Tail(location->End));
}

TMaybe<TString> TTableBindings::ResolveColumn(TStringBuf column) const {
    TStringBuf qualifier, field;
    if (column.TryRSplit('.', qualifier, field)) {
        if (const auto location = Locate(qualifier)) {
            return TString::Join(*location->Physical, qualifier.Tail(location->End), ".", field);
        }
    }
    return Nothing();
}

TString TTableBindings::ToJson() const {
    NJsonWriter::TBuf out(NJsonWriter::HEM_RELAXED); // paths keep their slashes
    out.BeginObject().WriteKey("version").WriteLongLong(Version).WriteKey("tables").BeginObject();
    for (const auto& [logical, physical] : ByLogical) {
        out.WriteKey(logical).WriteString(physical);
    }
    out.EndObject().EndObject();
    return out.Str();
}

} // namespace NKikimr::NKqp
