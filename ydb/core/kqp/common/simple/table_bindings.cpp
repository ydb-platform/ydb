#include "table_bindings.h"

#include <ydb/core/base/path.h>

#include <library/cpp/json/json_reader.h>

#include <util/generic/algorithm.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

namespace NKikimr::NKqp {

namespace {

bool IsNameChar(char c) {
    return IsAsciiAlnum(c) || c == '_' || c == '-';
}

} // namespace

TTableBindings::TPtr TTableBindings::Parse(TStringBuf json, TString& error, const TLimits& limits) {
    const auto fail = [&error](TStringBuf message) -> TPtr {
        error = TStringBuilder() << "table bindings " << message;
        return {};
    };
    if (json.size() > limits.GetMaxBytes()) {
        return fail(TStringBuilder() << "exceed " << limits.GetMaxBytes() << " bytes of JSON text");
    }
    NJson::TJsonValue root;
    if (!NJson::ReadJsonTree(json, &root, /*throwOnError=*/false) || !root.IsMap()) {
        return fail("must be a JSON object");
    }
    const auto& fields = root.GetMapSafe();
    const auto* version = fields.FindPtr("version");
    if (!version || !version->IsInteger() || version->GetInteger() != CurrentVersion) {
        return fail(TStringBuilder() << "must have \"version\": " << CurrentVersion);
    }
    const auto* tables = fields.FindPtr("tables");
    if (!tables || !tables->IsMap()) {
        return fail("must have a \"tables\" object");
    }
    if (fields.size() != 2) {
        return fail("must contain only \"version\" and \"tables\"");
    }
    const auto& entries = tables->GetMapSafe();
    if (entries.empty()) {
        return fail("must not be empty");
    }
    if (entries.size() > limits.GetMaxEntries()) {
        return fail(TStringBuilder() << "exceed the entry limit of " << limits.GetMaxEntries());
    }
    auto result = std::make_shared<TTableBindings>();
    for (const auto& [logical, value] : entries) {
        if (!value.IsString() || value.GetString().empty()) {
            return fail(TStringBuilder() << "require a non-empty string for " << logical.Quote());
        }
        TStringBuf name = logical;
        if (!name.SkipPrefix(Prefix) || name.empty() || !AllOf(name, IsNameChar)) {
            return fail(TStringBuilder() << "require logical name " << logical.Quote() << " to be "
                << Prefix << " followed by letters, digits, underscores or hyphens");
        }
        const auto& physical = value.GetString();
        if (!physical.StartsWith('/') || physical.Contains(Prefix)) {
            return fail(TStringBuilder() << "require an absolute table path, got " << physical.Quote());
        }
        // Transaction schema checks use the physical path as the table key.
        result->ByLogical.emplace(logical, CanonizePath(physical));
    }
    return result;
}

TMaybe<TString> TTableBindings::IndexSlot(TStringBuf slot, TStringBuf tablePath, TStringBuf indexPath) {
    if (!indexPath.SkipPrefix(tablePath) || !indexPath.StartsWith('/')) {
        return Nothing();
    }
    return TString::Join(slot, indexPath);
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

} // namespace NKikimr::NKqp
