#pragma once

#include <yql/essentials/public/udf/udf_string_ref.h>

namespace NYql::NUdf {

class ISecureParamsProvider {
public:
    virtual ~ISecureParamsProvider() = default;
    virtual bool GetSecureParam(NUdf::TStringRef key, NUdf::TStringRef& value) const = 0;
};

} // namespace NYql::NUdf
