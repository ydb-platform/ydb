#include "yql_project_settings.h"

#include <yql/essentials/core/user_data/file_name.h>

#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>
#include <util/string/strip.h>

#include <utility>

namespace NYql {

void TProjectSettings::ValidateFiles() const {
    THashSet<TString> names;
    for (const auto& file : Files) {
        Y_ENSURE(!StripString(TStringBuf(file.Name)).empty(), "Project file name must not be blank");
        auto fullName = NUserData::MakeFullName(file.Name);
        Y_ENSURE(fullName.StartsWith(NUserData::HomePath), "Only " << NUserData::HomePath << " prefix is allowed for project files: " << file.Name);
        Y_ENSURE(names.insert(std::move(fullName)).second, "Duplicate project file name: " << file.Name);
    }
}

void TProjectSettings::AddPragma(TString name, TVector<TString> values) {
    Pragmas.push_back(TPragma{.Name = std::move(name), .Value = std::move(values)});
}

void TProjectSettings::AddPragma(TString name, TString value) {
    AddPragma(std::move(name), TVector<TString>{std::move(value)});
}

const TProjectSettings::TPragma* TProjectSettings::FindPragma(TStringBuf name) const {
    for (const auto& pragma : Pragmas) {
        if (pragma.Name == name) {
            return &pragma;
        }
    }
    return nullptr;
}

} // namespace NYql
