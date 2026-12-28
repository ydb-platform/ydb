#pragma once

#include <ydb/core/base/path.h>

#include <library/cpp/json/json_value.h>

#include <util/folder/path.h>

namespace NKikimr::NKqp {

// An internal Table value in a plan template. Copies in Tables and lookup operators
// keep the same formatting rule. Binding replaces each value with a string.
inline NJson::TJsonValue DeferredTableLabel(const TString& path, const TString& database) {
    NJson::TJsonValue label;
    label["TableParameter"] = path;
    label["RelativeTo"] = database;
    return label;
}

inline void SimplifyTableLabel(NJson::TJsonValue& label, const TString& path) {
    if (label.IsMap() && label.Has("TableParameter")) {
        label.EraseValue("RelativeTo");
    } else {
        label = TFsPath(path).GetName();
    }
}

template<class TResolve>
bool BindTableLabel(NJson::TJsonValue& label, const TResolve& resolve) {
    if (!label.IsMap() || !label.Has("TableParameter")) {
        return false;
    }
    const auto& fields = label.GetMapSafe();
    auto path = resolve(fields.at("TableParameter").GetStringSafe());
    if (const auto* database = fields.FindPtr("RelativeTo")) {
        std::pair<TString, TString> parts;
        TString error;
        label = TrySplitPathByDb(path, database->GetStringSafe(), parts, error) ? std::move(parts.second) : std::move(path);
    } else {
        label = TFsPath(path).GetName();
    }
    return true;
}

} // namespace NKikimr::NKqp
