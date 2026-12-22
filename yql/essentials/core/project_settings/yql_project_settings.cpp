#include "yql_project_settings.h"

#include <yql/essentials/core/user_data/file_name.h>
#include <yql/essentials/public/issue/yql_issue.h>

#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>
#include <util/string/ascii.h>
#include <util/string/strip.h>

#include <utility>

namespace NYql {

void TProjectSettings::ValidateParameters() const {
    if (!Parameters.IsMap()) {
        throw TErrorException(0) << "Project parameters must be a map";
    }
    for (const auto& [name, value] : Parameters.AsMap()) {
        if (StripString(TStringBuf(name)).empty()) {
            throw TErrorException(0) << "Project parameter name must not be blank";
        }
        if (!name.StartsWith('$')) {
            throw TErrorException(0) << "Project parameter name must start with $: " << name;
        }
        if (name == "$") {
            throw TErrorException(0) << "Project parameter name must include a name after $";
        }
        if (name == "$_") {
            throw TErrorException(0) << "Project parameter name must not be anonymous: " << name;
        }
        if (!IsAsciiAlpha(name[1])) {
            throw TErrorException(0) << "project parameter name must start with an ASCII letter after $: " << name;
        }
        for (char c : TStringBuf(name).SubStr(2)) {
            if (!IsAsciiAlnum(c) && c != '_') {
                throw TErrorException(0) << "project parameter name must contain only ASCII alphanumeric characters or underscore";
            }
        }
        if (!value.IsMap()) {
            throw TErrorException(0) << "expected map for project parameter " << name;
        }
        if (!value.HasKey("Data")) {
            throw TErrorException(0) << "expected Data key for parameter " << name;
        }
        if (!value.HasKey("Type")) {
            throw TErrorException(0) << "missing Type for project parameter " << name;
        }
        if (!value["Type"].IsList()) {
            throw TErrorException(0) << "Type must be a YSON type list for project parameter " << name;
        }
        if (value.Size() != 2) {
            throw TErrorException(0) << "unexpected fields besides Data and Type for project parameter " << name;
        }
    }
}

void TProjectSettings::AddParameterDefaults(NYT::TNode& values) const {
    for (const auto& [name, parameter] : Parameters.AsMap()) {
        if (!values.HasKey(name)) {
            values[name]["Data"] = parameter["Data"];
        }
    }
}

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
