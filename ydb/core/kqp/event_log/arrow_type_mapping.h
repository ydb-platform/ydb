#pragma once

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/builder_primitive.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>

#include <util/charset/utf8.h>
#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/system/types.h>

namespace NKikimr::NKqp::NEventLog {

struct TAppendValueResult {
    enum class TKind {
        Ok,
        ErrorNoChanges,
        ErrorSomethingAdded,
        ErrorNotUtf8String,
    };
    const TKind Kind;

    TAppendValueResult() : Kind(TKind::ErrorNoChanges) {
    }

    TAppendValueResult(TKind kind) : Kind(kind) {
    }

    TAppendValueResult(const TAppendValueResult& other) : Kind(other.Kind) {
    }

    operator bool() const {
        return Kind == TKind::Ok;
    }

    template <typename TBuilder, typename TValue>
    static TAppendValueResult AppendValue(TBuilder& builder, const TValue& value) {
        const auto count = builder.length();
        const auto status = builder.Append(value);
        if (status.ok()) {
            return TAppendValueResult(TKind::Ok);
        }
        if (count != builder.length()) {
            return TAppendValueResult(TKind::ErrorSomethingAdded);
        }
        return TAppendValueResult(TKind::ErrorNoChanges);
    }

    template <typename TBuilder>
    static TAppendValueResult AppendNull(TBuilder& builder) {
        const auto count = builder.length();
        const auto status = builder.AppendNull();
        if (status.ok()) {
            return TAppendValueResult(TKind::Ok);
        }
        if (count != builder.length()) {
            return TAppendValueResult(TKind::ErrorSomethingAdded);
        }
        return TAppendValueResult(TKind::ErrorNoChanges);
    }
};

template <typename T> struct TArrowTypeMapper {};

template <typename TCpp, typename TArrow>
struct TNumericMapper {
    using TArrowBuilderType = typename arrow::TypeTraits<TArrow>::BuilderType;
    using TArrowArrayType = typename arrow::TypeTraits<TArrow>::ArrayType;
    static std::shared_ptr<arrow::DataType> GetArrowDataType() {
        return arrow::TypeTraits<TArrow>::type_singleton();
    }
    static std::shared_ptr<TArrowBuilderType> CreateBuilder() {
        return std::make_shared<TArrowBuilderType>();
    }
    static TAppendValueResult AppendValue(TArrowBuilderType& builder, TCpp value) {
        return TAppendValueResult::AppendValue(builder, static_cast<typename TArrow::c_type>(value));
    }
    static TAppendValueResult AppendNull(TArrowBuilderType& builder) {
        return TAppendValueResult::AppendNull(builder);
    }
};

template <> struct TArrowTypeMapper<bool> : TNumericMapper<bool, arrow::UInt8Type> {
    static constexpr const char* TypeName = "Bool";
};

template <> struct TArrowTypeMapper<i8> : TNumericMapper<i8, arrow::Int8Type> {
    static constexpr const char* TypeName = "Int8";
};
template <> struct TArrowTypeMapper<ui8> : TNumericMapper<ui8, arrow::UInt8Type> {
    static constexpr const char* TypeName = "Uint8";
};
template <> struct TArrowTypeMapper<i16> : TNumericMapper<i16, arrow::Int16Type> {
    static constexpr const char* TypeName = "Int16";
};
template <> struct TArrowTypeMapper<ui16> : TNumericMapper<ui16, arrow::UInt16Type> {
    static constexpr const char* TypeName = "Uint16";
};
template <> struct TArrowTypeMapper<i32> : TNumericMapper<i32, arrow::Int32Type> {
    static constexpr const char* TypeName = "Int32";
};
template <> struct TArrowTypeMapper<ui32> : TNumericMapper<ui32, arrow::UInt32Type> {
    static constexpr const char* TypeName = "Uint32";
};
template <> struct TArrowTypeMapper<i64> : TNumericMapper<i64, arrow::Int64Type> {
    static constexpr const char* TypeName = "Int64";
};
template <> struct TArrowTypeMapper<ui64> : TNumericMapper<ui64, arrow::UInt64Type> {
    static constexpr const char* TypeName = "Uint64";
};
template <> struct TArrowTypeMapper<float> : TNumericMapper<float, arrow::FloatType> {
    static constexpr const char* TypeName = "Float";
};
template <> struct TArrowTypeMapper<double> : TNumericMapper<double, arrow::DoubleType> {
    static constexpr const char* TypeName = "Double";
};

// Support type Utf8
template <> struct TArrowTypeMapper<TString> {
    using TArrowBuilderType = arrow::StringBuilder;
    using TArrowArrayType = arrow::StringArray;
    static constexpr const char* TypeName = "Utf8";

    static std::shared_ptr<arrow::DataType> GetArrowDataType() {
        return arrow::utf8();
    }

    static std::shared_ptr<TArrowBuilderType> CreateBuilder() {
        return std::make_shared<TArrowBuilderType>();
    }

    static TAppendValueResult AppendValue(arrow::StringBuilder& builder, const TString& value) {
        if (!IsUtf(value)) {
            return TAppendValueResult(TAppendValueResult::TKind::ErrorNotUtf8String);
        }
        const auto count = builder.length();
        const auto status = builder.Append(value.data(), static_cast<int32_t>(value.size()));
        if (status.ok()) {
            return TAppendValueResult(TAppendValueResult::TKind::Ok);
        }
        if (count != builder.length()) {
            return TAppendValueResult(TAppendValueResult::TKind::ErrorSomethingAdded);
        }
        return TAppendValueResult(TAppendValueResult::TKind::ErrorNoChanges);
    }

    static TAppendValueResult AppendNull(arrow::StringBuilder& builder) {
        return TAppendValueResult::AppendNull(builder);
    }
};

// Support type Timestamp
template <> struct TArrowTypeMapper<TInstant> {
    using TArrowBuilderType = arrow::TimestampBuilder;
    using TArrowArrayType = arrow::TimestampArray;
    static constexpr const char* TypeName = "Timestamp";

    static std::shared_ptr<arrow::DataType> GetArrowDataType() {
        return arrow::timestamp(arrow::TimeUnit::MICRO);
    }

    static std::shared_ptr<TArrowBuilderType> CreateBuilder() {
        return std::make_shared<TArrowBuilderType>(GetArrowDataType(), arrow::default_memory_pool());
    }

    static TAppendValueResult AppendValue(arrow::TimestampBuilder& builder, TInstant value) {
        return TAppendValueResult::AppendValue(builder, static_cast<int64_t>(value.MicroSeconds()));
    }

    static TAppendValueResult AppendNull(arrow::TimestampBuilder& builder) {
        return TAppendValueResult::AppendNull(builder);
    }
};

}
