#pragma once

#include <yql/essentials/core/yql_type_annotation.h>
#include <yql/essentials/public/udf/udf_secure_params_provider.h>

#include <memory>

namespace NYql {

std::unique_ptr<NUdf::ISecureParamsProvider> MakeLazyUdfSecureParamsProvider(const TTypeAnnotationContext& types);

} // namespace NYql
