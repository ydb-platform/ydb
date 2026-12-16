#include "table_bindings.h"

#include <ydb/core/base/path.h>

#include <library/cpp/json/json_reader.h>
#include <library/cpp/json/writer/json.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {

namespace {

bool IsNameChar(char c) {
    return IsAsciiAlnum(c) || c == '_';
}

// In free text a logical name starts after a character that cannot belong to a name: `a__ydb_bind/0`
// does not count. A longer name (`__ydb_bind/01`) fails the lookup of its whole spelling.
bool AtComponentStart(TStringBuf text, size_t pos) {
    return pos == 0 || text[pos - 1] == '/' || !IsNameChar(text[pos - 1]);
}

bool SkipKeyword(TStringBuf& text, TStringBuf keyword) {
    if (text.size() < keyword.size() || !AsciiEqualsIgnoreCase(text.Head(keyword.size()), keyword)) {
        return false;
    }
    text.Skip(keyword.size());
    return true;
}

void SkipSpaces(TStringBuf& text) {
    while (!text.empty() && (text.front() == ' ' || text.front() == '\t' || text.front() == '\r')) {
        text.Skip(1);
    }
}

TString EscapeSlashes(TStringBuf text) {
    TString result;
    for (const char c : text) {
        if (c == '/') {
            result += '\\';
        }
        result += c;
    }
    return result;
}

} // namespace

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
    const NJson::TJsonValue* version = nullptr;
    const NJson::TJsonValue* tables = nullptr;
    for (const auto& [field, value] : root.GetMapSafe()) {
        if (field == "version") {
            version = &value;
        } else if (field == "tables") {
            tables = &value;
        } else {
            error = TStringBuilder() << "unknown table bindings field " << field.Quote();
            return Nothing();
        }
    }
    if (!version || !version->IsInteger() || version->GetInteger() != Version) {
        error = TStringBuilder() << "table bindings must have \"version\": " << Version;
        return Nothing();
    }
    if (!tables || !tables->IsMap()) {
        error = "table bindings must have a \"tables\" object";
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
                << Prefix << " followed by letters, digits and underscores";
            return Nothing();
        }
        const auto& physical = value.GetString();
        if (!physical.StartsWith('/') || physical.Contains(Prefix) || physical.Contains('`') || physical.Contains('\\')) {
            error = TStringBuilder() << "physical path " << physical.Quote() << " is not an absolute table path";
            return Nothing();
        }
        if (!result.ByPhysical.emplace(CanonizePath(physical), logical).second) {
            error = TStringBuilder() << "physical path " << physical.Quote() << " is bound twice";
            return Nothing();
        }
        result.ByLogical.emplace(logical, physical);
    }
    return result;
}

bool TTableBindings::FirstLineDeclaresBindings(TStringBuf text) {
    TStringBuf line = text.Before('\n');
    SkipSpaces(line);
    if (!SkipKeyword(line, "PRAGMA")) {
        return false;
    }
    SkipSpaces(line);
    if (!SkipKeyword(line, "ydb.") && !SkipKeyword(line, "kikimr.")) {
        return false;
    }
    return SkipKeyword(line, PragmaName) && (line.empty() || !IsNameChar(line.front()));
}

TStringBuf TTableBindings::StripFirstLine(TStringBuf text) {
    const size_t eol = text.find('\n');
    return eol == TStringBuf::npos ? TStringBuf() : text.Tail(eol + 1);
}

TMaybe<TTableBindings::TLocation> TTableBindings::Locate(TStringBuf path) const {
    for (size_t pos = path.find(Prefix); pos != TStringBuf::npos; pos = path.find(Prefix, pos + 1)) {
        // A path component: `/Root/foo-__ydb_bind/0` names a table of its own.
        if (pos != 0 && path[pos - 1] != '/') {
            continue;
        }
        size_t end = pos + Prefix.size();
        while (end < path.size() && IsNameChar(path[end])) {
            ++end;
        }
        if (end < path.size() && path[end] != '/') {
            continue;
        }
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

TString TTableBindings::Render(TStringBuf text) const {
    TString result;
    size_t done = 0;
    for (size_t pos = text.find(Stem); pos != TStringBuf::npos; pos = text.find(Stem, pos + 1)) {
        if (pos < done || !AtComponentStart(text, pos)) {
            continue;
        }
        size_t end = pos + Stem.size();
        bool escaped = false;
        if (text.SubStr(end).StartsWith("/")) {
            end += 1;
        } else if (text.SubStr(end).StartsWith("\\/")) {
            end += 2;
            escaped = true;
        } else {
            continue;
        }
        const size_t nameBegin = end;
        while (end < text.size() && IsNameChar(text[end])) {
            ++end;
        }
        const auto* physical = ByLogical.FindPtr(TString::Join(Prefix, text.SubStr(nameBegin, end - nameBegin)));
        if (!physical) {
            continue;
        }
        // Drop the directory the text put in front of the logical name: the binding is absolute.
        size_t begin = pos;
        while (begin > done && text[begin - 1] != '"' && text[begin - 1] != '`' && text[begin - 1] != '\''
            && !IsAsciiSpace(text[begin - 1])) {
            --begin;
        }
        result.append(text.data() + done, begin - done);
        result += escaped ? EscapeSlashes(*physical) : *physical;
        done = end;
    }
    if (done == 0) {
        return TString(text);
    }
    result.append(text.data() + done, text.size() - done);
    return result;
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
