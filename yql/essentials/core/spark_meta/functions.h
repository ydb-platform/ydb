#pragma once

#include <util/generic/string.h>
#include <util/generic/strbuf.h>
#include <util/generic/vector.h>
#include <util/system/types.h>

#include <functional>

namespace NYql::NSpark {

struct TFunction {
    TString BindingName;
    ui32 MinArgs = 0;
    ui32 MaxArgs = 0;
    bool IsAggregate = false;
    // Public parameter names in positional order. Overloads and variadic
    // argument expansion are handled by the translator, not this metadata.
    TVector<TString> ArgNames;
    TString GetBindingName(ui32 argumentCount) const;
};

struct TAggregateFunction {
    ui32 Arity = 1;
    TVector<TStringBuf> YqlNames;
    TStringBuf PreprocessorBinding;
    TStringBuf PostprocessorBinding;
    bool HasNullTreatment = false;
};

const TAggregateFunction& GetAggregateFunction(TStringBuf name);
const TFunction* FindFunction(const TString& name);
const TFunction* FindYqlFunction(const TString& name);
void EnumerateFunctions(const std::function<void(const TString& name, const TFunction& function)>& callback);

} // namespace NYql::NSpark
