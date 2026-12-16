#pragma once

#include "otel_proto_utf8.h"

#include <ydb/library/actors/struct_log/native_types_support.h>

#include <chrono>
#include <cmath>
#include <limits>

namespace NActors::NStructuredLog {

template <typename T>
struct TOtelAnyValueBuilder {
    static TOtelAnyValue Build(const T& value) {
        TOtelAnyValue result;
        if constexpr (std::is_same_v<T, bool>) {
            result.set_bool_value(value);
        } else if constexpr (std::is_same_v<T, ui64>) {
            if (value > static_cast<ui64>(std::numeric_limits<i64>::max())) {
                SetOtelAnyValueString(result, TNativeTypeSupport<ui64>::ToString(value));
            } else {
                result.set_int_value(static_cast<i64>(value));
            }
        } else if constexpr (std::is_integral_v<T>) {
            result.set_int_value(value);
        } else if constexpr (std::is_floating_point_v<T>) {
            const double doubleValue = static_cast<double>(value);
            if (std::isfinite(value) && !std::isfinite(doubleValue)) {
                SetOtelAnyValueString(result, TNativeTypeSupport<T>::ToString(value));
            } else {
                result.set_double_value(doubleValue);
            }
        } else {
            SetOtelAnyValueString(result, TNativeTypeSupport<T>::ToString(value));
        }
        return result;
    }
};

}  // namespace NActors::NStructuredLog
