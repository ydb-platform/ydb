#pragma once

#include <ydb/library/actors/struct_log/native_types_support.h>

#include <opentelemetry/proto/common/v1/common.pb.h>

#include <util/charset/utf8.h>

#include <chrono>

namespace NActors::NStructuredLog {

using TOtelAnyValue = opentelemetry::proto::common::v1::AnyValue;

template <typename T>
struct TOtelAnyValueBuilder {
    static TOtelAnyValue Build(const T& value) {
        TOtelAnyValue result;
        if constexpr (std::is_same_v<T, bool>) {
            result.set_bool_value(value);
        } else if constexpr (std::is_same_v<T, ui64>) {
            if (value > static_cast<ui64>(std::numeric_limits<i64>::max())) {
                result.set_string_value(TNativeTypeSupport<ui64>::ToString(value));
            } else {
                result.set_int_value(static_cast<i64>(value));
            }
        } else if constexpr (std::is_integral_v<T>) {
            result.set_int_value(value);
        } else if constexpr (std::is_floating_point_v<T>) {
            result.set_double_value(static_cast<double>(value));
        } else {
            const TString text = TNativeTypeSupport<T>::ToString(value);
            if (IsUtf(text)) {
                result.set_string_value(text);
            } else {
                result.set_bytes_value(text.data(), text.size());
            }
        }
        return result;
    }
};

}  // namespace NActors::NStructuredLog
