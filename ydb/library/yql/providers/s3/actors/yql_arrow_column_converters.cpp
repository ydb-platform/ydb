#include "yql_arrow_column_converters.h"

#include <arrow/api.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/array_binary.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/array/concatenate.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/cast.h>
#include <contrib/libs/apache/arrow/cpp/src/parquet/exception.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>
#include <yql/essentials/public/udf/arrow/block_builder.h>
#include <yql/essentials/public/udf/arrow/block_item.h>
#include <yql/essentials/public/udf/arrow/block_reader.h>
#include <yql/essentials/public/udf/udf_data_type.h>
#include <yql/essentials/utils/yql_panic.h>

#ifdef THROW
#undef THROW
#endif

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunused-parameter"

#undef NO_SANITIZE_THREAD

#include <ydb/library/yql/udfs/common/clickhouse/client/src/Functions/FunctionsConversion.h>

#pragma clang diagnostic pop

namespace {

#define THROW_ARROW_NOT_OK(status)                                                        \
    do {                                                                                  \
        if (::arrow::Status _s = (status); !_s.ok()) throw yexception() << _s.ToString(); \
    } while (false)

using namespace NYql;
using namespace NKikimr::NMiniKQL;

ui64 GetMultiplierForTimestamp(NDB::FormatSettings::TimestampFormat format) {
    switch (format) {
        case NDB::FormatSettings::TimestampFormat::UnixTimeMilliseconds:
            return 1000;
        case NDB::FormatSettings::TimestampFormat::UnixTimeSeconds:
            return 1000000;
        case NDB::FormatSettings::TimestampFormat::UnixTimeMicroSeconds:
        case NDB::FormatSettings::TimestampFormat::ISO:
        case NDB::FormatSettings::TimestampFormat::POSIX:
        case NDB::FormatSettings::TimestampFormat::Unspecified:
            return 1;
    }
}

ui64 GetMultiplierForTimestamp(arrow::DateUnit unit) {
    switch (unit) {
        case arrow::DateUnit::MILLI:
            return 1000;
        case arrow::DateUnit::DAY:
            return 1000000 * 24 * 3600UL;
    }
}

ui32 GetMultiplierForDatetime(arrow::DateUnit unit) {
    switch (unit) {
        case arrow::DateUnit::MILLI:
            throw parquet::ParquetException(TStringBuilder() << "millisecond accuracy does not fit into the datetime");
        case arrow::DateUnit::DAY:
            return 24 * 3600UL;
    }
}

ui64 GetMultiplierForTimestamp(arrow::TimeUnit::type unit) {
    switch (unit) {
        case arrow::TimeUnit::SECOND:
            return 1000000;
        case arrow::TimeUnit::MILLI:
            return 1000;
        case arrow::TimeUnit::MICRO:
            return 1;
        case arrow::TimeUnit::NANO:
            throw parquet::ParquetException(TStringBuilder() << "nanosecond accuracy does not fit into the timestamp");
    }
}

ui32 GetMultiplierForDatetime(arrow::TimeUnit::type unit) {
    switch (unit) {
        case arrow::TimeUnit::SECOND:
            return 1;
        case arrow::TimeUnit::MILLI:
            return 1000;
        case arrow::TimeUnit::MICRO:
            return 1000000;
        case arrow::TimeUnit::NANO:
            throw parquet::ParquetException(TStringBuilder() << "nanosecond accuracy does not fit into the datetime");
    }
}

// DateTime Converters
template <bool isOptional, typename TArrowType>
std::shared_ptr<arrow::Array> ArrowTypeAsYqlDatetime(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, ui32 multiplier) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui32, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TFixedSizeBlockReader<TArrowType, isOptional> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        const NUdf::TBlockItem item = reader.GetItem(*value->data(), i);
        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for datetime could not be represented in non-optional type");
        }

        const TArrowType baseValue = item.As<TArrowType>();
        if (baseValue < 0 || baseValue > static_cast<int64_t>(::NYql::NUdf::MAX_DATETIME)) {
            throw parquet::ParquetException(
                TStringBuilder() << "datetime in parquet is out of range [0, " << ::NYql::NUdf::MAX_DATETIME << "]: " << baseValue);
        }

        const ui64 v = baseValue * static_cast<ui64>(multiplier);
        if (v > ::NYql::NUdf::MAX_DATETIME) {
            throw parquet::ParquetException(
                TStringBuilder() << "datetime in parquet is out of range [0, " << ::NYql::NUdf::MAX_DATETIME << "] after transformation: " << v);
        }
        builder.Add(NUdf::TBlockItem(static_cast<ui32>(v)));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional>
std::shared_ptr<arrow::Array> ArrowTimestampAsYqlDatetime(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, ui32 multiplier) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui32, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TFixedSizeBlockReader<i64, isOptional> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        const NUdf::TBlockItem item = reader.GetItem(*value->data(), i);
        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for datetime could not be represented in non-optional type");
        }

        const i64 baseValue = item.As<i64>();
        if (baseValue < 0 || baseValue > static_cast<int64_t>(::NYql::NUdf::MAX_DATETIME) * multiplier) {
            throw parquet::ParquetException(TStringBuilder() << "datetime in parquet is out of range [0, " << ::NYql::NUdf::MAX_DATETIME
                                                             << "](seconds): " << baseValue << "(seconds)");
        }

        if (baseValue % multiplier) {
            throw parquet::ParquetException(
                TStringBuilder() << "datetime in parquet should have integer amount of seconds, have: " << baseValue * 1.0 / multiplier);
        }
        const ui32 v = baseValue / multiplier;
        builder.Add(NUdf::TBlockItem(v));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional>
std::shared_ptr<arrow::Array> ArrowTimestampAsYqlDatetime64(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, ui32 multiplier) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<i64, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TFixedSizeBlockReader<i64, isOptional> reader;
    const i64 minDatetime64 = static_cast<int64_t>(::NYql::NUdf::MIN_DATETIME64);
    const i64 maxDatetime64 = static_cast<int64_t>(::NYql::NUdf::MAX_DATETIME64);
    for (i64 i = 0; i < value->length(); ++i) {
        const NUdf::TBlockItem item = reader.GetItem(*value->data(), i);
        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for datetime could not be represented in non-optional type");
        }

        const i64 baseValue = item.As<i64>();
        if (baseValue < minDatetime64 * multiplier || baseValue > maxDatetime64 * multiplier) {
            throw parquet::ParquetException(TStringBuilder() << "datetime in parquet is out of range [" << minDatetime64 << ", " << maxDatetime64
                                                             << "](seconds): " << baseValue / multiplier << "(seconds)");
        }

        if (baseValue % multiplier) {
            throw parquet::ParquetException(
                TStringBuilder() << "datetime in parquet should have integer amount of seconds, have: " << baseValue * 1.0 / multiplier);
        }
        const i64 v = baseValue / static_cast<i64>(multiplier);
        builder.Add(NUdf::TBlockItem(v));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional>
std::shared_ptr<arrow::Array> ArrowStringAsYqlDateTime(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, const NDB::FormatSettings& formatSettings) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui32, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TStringBlockReader<arrow::BinaryType, isOptional, NKikimr::NUdf::EDataSlot::String> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        NUdf::TBlockItem item = reader.GetItem(*value->data(), i);

        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for date could not be represented in non-optional type");
        }

        auto ref = item.AsStringRef();
        NDB::ReadBufferFromMemory rb{ ref.Data(), ref.Size() };
        uint32_t result = 0;
        parseImpl<NDB::DataTypeDateTime>(result, rb, nullptr, formatSettings);
        builder.Add(NUdf::TBlockItem(static_cast<ui32>(result)));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional, typename TArrowType>
std::shared_ptr<arrow::Array> ArrowTypeAsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, ui64 multiplier) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui64, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TFixedSizeBlockReader<TArrowType, isOptional> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        const NUdf::TBlockItem item = reader.GetItem(*value->data(), i);
        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for timestamp could not be represented in non-optional type");
        }

        const TArrowType baseValue = item.As<TArrowType>();
        if (baseValue < 0 || baseValue > static_cast<i64>(::NYql::NUdf::MAX_TIMESTAMP)) {
            throw parquet::ParquetException(
                TStringBuilder() << "timestamp in parquet is out of range [0, " << ::NYql::NUdf::MAX_TIMESTAMP << "]: " << baseValue);
        }

        if (static_cast<ui64>(baseValue) > ::NYql::NUdf::MAX_TIMESTAMP / multiplier) {
            throw parquet::ParquetException(TStringBuilder() << "timestamp in parquet is out of range [0, " << ::NYql::NUdf::MAX_TIMESTAMP
                                                             << "] after transformation: " << baseValue);
        }

        const ui64 v = baseValue * multiplier;
        builder.Add(NUdf::TBlockItem(static_cast<ui64>(v)));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional, typename TArrowType>
std::shared_ptr<arrow::Array> ArrowTypeAsYqlString(const std::shared_ptr<arrow::DataType>& targetType,
    const std::shared_ptr<arrow::Array>& value, ui64 multiplier, const TString& format = {}) {
    ::NYql::NUdf::TStringArrayBuilder<arrow::BinaryType, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TFixedSizeBlockReader<TArrowType, isOptional> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        const NUdf::TBlockItem item = reader.GetItem(*value->data(), i);
        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for timestamp could not be represented in non-optional type");
        }

        const TArrowType baseValue = item.As<TArrowType>();
        if (baseValue < 0 || baseValue > static_cast<i64>(::NYql::NUdf::MAX_TIMESTAMP)) {
            throw parquet::ParquetException(
                TStringBuilder() << "timestamp in parquet is out of range [0, " << ::NYql::NUdf::MAX_TIMESTAMP << "]: " << baseValue);
        }

        if (static_cast<ui64>(baseValue) > ::NYql::NUdf::MAX_TIMESTAMP / multiplier) {
            throw parquet::ParquetException(TStringBuilder() << "timestamp in parquet is out of range [0, " << ::NYql::NUdf::MAX_TIMESTAMP
                                                             << "] after transformation: " << baseValue);
        }

        const ui64 v = baseValue * multiplier;
        TString result = format ? TInstant::FromValue(v).FormatGmTime(format.c_str()) : TInstant::FromValue(v).ToString();
        builder.Add(NUdf::TBlockItem(NUdf::TStringRef(result.c_str(), result.size())));
    }
    auto datum = builder.Build(true);
    if (datum.is_array()) {
        return datum.make_array();
    }
    auto result = arrow::Concatenate(datum.chunks(), arrow::system_memory_pool());
    THROW_ARROW_NOT_OK(result.status());
    return std::move(result).ValueOrDie();
}

template <bool isOptional>
std::shared_ptr<arrow::Array> ArrowStringAsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, const NDB::FormatSettings& formatSettings) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui64, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TStringBlockReader<arrow::BinaryType, isOptional, NKikimr::NUdf::EDataSlot::String> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        NUdf::TBlockItem item = reader.GetItem(*value->data(), i);

        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for date could not be represented in non-optional type");
        }

        auto ref = item.AsStringRef();
        NDB::ReadBufferFromMemory rb{ ref.Data(), ref.Size() };
        NDB::DateTime64 result = 0;
        readTextTimestamp64(result, 0, rb, DateLUT::instance(), formatSettings);
        builder.Add(NUdf::TBlockItem(static_cast<ui64>(result)));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional, typename TArrowType>
std::shared_ptr<arrow::Array> ArrowTypeAsYqlDate(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui16, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TFixedSizeBlockReader<TArrowType, isOptional> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        const NUdf::TBlockItem item = reader.GetItem(*value->data(), i);
        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for date could not be represented in non-optional type");
        }

        const TArrowType v = item.As<TArrowType>();
        if (v < 0 || v > ::NYql::NUdf::MAX_DATE) {
            throw parquet::ParquetException(TStringBuilder() << "date in parquet is out of range [0, " << ::NYql::NUdf::MAX_DATE << "]: " << v);
        }
        builder.Add(NUdf::TBlockItem(static_cast<ui16>(v)));
    }
    return builder.Build(true).make_array();
}

template <bool isOptional>
std::shared_ptr<arrow::Array> ArrowStringAsYqlDate(
    const std::shared_ptr<arrow::DataType>& targetType, const std::shared_ptr<arrow::Array>& value, const NDB::FormatSettings& formatSettings) {
    ::NYql::NUdf::TFixedSizeArrayBuilder<ui32, isOptional> builder(
        NKikimr::NMiniKQL::TTypeInfoHelper(), targetType, *arrow::system_memory_pool(), value->length());
    ::NYql::NUdf::TStringBlockReader<arrow::BinaryType, isOptional, NKikimr::NUdf::EDataSlot::String> reader;
    for (i64 i = 0; i < value->length(); ++i) {
        NUdf::TBlockItem item = reader.GetItem(*value->data(), i);

        if constexpr (isOptional) {
            if (!item) {
                builder.Add(item);
                continue;
            }
        } else if (!item) {
            throw parquet::ParquetException(TStringBuilder() << "null value for date could not be represented in non-optional type");
        }

        auto ref = item.AsStringRef();
        NDB::ReadBufferFromMemory rb{ ref.Data(), ref.Size() };
        uint16_t result = 0;
        parseImpl<NDB::DataTypeDate>(result, rb, nullptr, formatSettings);
        builder.Add(NUdf::TBlockItem(static_cast<ui16>(result)));
    }
    return builder.Build(true).make_array();
}

TColumnConverter ArrowUInt32AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, ui32>(targetType, value, 1) : ArrowTypeAsYqlDatetime<false, ui32>(targetType, value, 1);
    };
}

TColumnConverter ArrowInt64AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, i64>(targetType, value, 1) : ArrowTypeAsYqlDatetime<false, i64>(targetType, value, 1);
    };
}

TColumnConverter ArrowUInt16AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, ui16>(targetType, value, 24 * 3600)
                          : ArrowTypeAsYqlDatetime<false, ui16>(targetType, value, 24 * 3600);
    };
}

TColumnConverter ArrowUInt64AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, ui64>(targetType, value, 1) : ArrowTypeAsYqlDatetime<false, ui64>(targetType, value, 1);
    };
}

TColumnConverter ArrowDate64AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit dateUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForDatetime(dateUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, i64>(targetType, value, multiplier)
                          : ArrowTypeAsYqlDatetime<false, i64>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowTimestampAsYqlDatetime(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::TimeUnit::type timeUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForDatetime(timeUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTimestampAsYqlDatetime<true>(targetType, value, multiplier)
                          : ArrowTimestampAsYqlDatetime<false>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowTimestampAsYqlDatetime64(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::TimeUnit::type timeUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForDatetime(timeUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTimestampAsYqlDatetime64<true>(targetType, value, multiplier)
                          : ArrowTimestampAsYqlDatetime64<false>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowStringAsYqlDateTime(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, const NDB::FormatSettings& formatSettings) {
    return [targetType, isOptional, formatSettings](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowStringAsYqlDateTime<true>(targetType, value, formatSettings)
                          : ArrowStringAsYqlDateTime<false>(targetType, value, formatSettings);
    };
}

TColumnConverter ArrowInt32AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, i32>(targetType, value, 1) : ArrowTypeAsYqlDatetime<false, i32>(targetType, value, 1);
    };
}

TColumnConverter ArrowDate32AsYqlDatetime(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit dateUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForDatetime(dateUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDatetime<true, i32>(targetType, value, multiplier)
                          : ArrowTypeAsYqlDatetime<false, i32>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowStringAsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, const NDB::FormatSettings& formatSettings) {
    return [targetType, isOptional, formatSettings](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowStringAsYqlTimestamp<true>(targetType, value, formatSettings)
                          : ArrowStringAsYqlTimestamp<false>(targetType, value, formatSettings);
    };
}

TColumnConverter ArrowDate64AsYqlTimestamp(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit dateUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForDatetime(dateUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, i64>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, i64>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowDate32AsYqlTimestamp(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit dateUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(dateUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, i32>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, i32>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowInt32AsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, NDB::FormatSettings::TimestampFormat timestampFormat) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(timestampFormat)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, i32>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, i32>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowInt64AsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, NDB::FormatSettings::TimestampFormat timestampFormat) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(timestampFormat)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, i64>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, i64>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowUInt64AsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, NDB::FormatSettings::TimestampFormat timestampFormat) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(timestampFormat)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, ui64>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, ui64>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowUInt32AsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, NDB::FormatSettings::TimestampFormat timestampFormat) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(timestampFormat)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, ui32>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, ui32>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowUInt16AsYqlTimestamp(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional, multiplier = 24 * 3600 * 1000000ULL](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, ui16>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, ui16>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowTimestampAsYqlTimestamp(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::TimeUnit::type timeUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(timeUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlTimestamp<true, i64>(targetType, value, multiplier)
                          : ArrowTypeAsYqlTimestamp<false, i64>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowTimestampAsYqlString(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::TimeUnit::type timeUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(timeUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlString<true, i64>(targetType, value, multiplier)
                          : ArrowTypeAsYqlString<false, i64>(targetType, value, multiplier);
    };
}

TColumnConverter ArrowDate64AsYqlString(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit dateUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForDatetime(dateUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlString<true, i64>(targetType, value, multiplier, "%Y-%m-%d")
                          : ArrowTypeAsYqlString<false, i64>(targetType, value, multiplier, "%Y-%m-%d");
    };
}

TColumnConverter ArrowDate32AsYqlString(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit dateUnit) {
    return [targetType, isOptional, multiplier = GetMultiplierForTimestamp(dateUnit)](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlString<true, i32>(targetType, value, multiplier, "%Y-%m-%d")
                          : ArrowTypeAsYqlString<false, i32>(targetType, value, multiplier, "%Y-%m-%d");
    };
}

TColumnConverter ArrowUInt16AsYqlDate(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDate<true, ui16>(targetType, value) : ArrowTypeAsYqlDate<false, ui16>(targetType, value);
    };
}

TColumnConverter ArrowInt32AsYqlDate(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDate<true, i32>(targetType, value) : ArrowTypeAsYqlDate<false, i32>(targetType, value);
    };
}

TColumnConverter ArrowUInt32AsYqlDate(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDate<true, ui32>(targetType, value) : ArrowTypeAsYqlDate<false, ui32>(targetType, value);
    };
}

TColumnConverter ArrowInt64AsYqlDate(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDate<true, i64>(targetType, value) : ArrowTypeAsYqlDate<false, i64>(targetType, value);
    };
}

TColumnConverter ArrowUInt64AsYqlDate(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional) {
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDate<true, ui64>(targetType, value) : ArrowTypeAsYqlDate<false, ui64>(targetType, value);
    };
}

TColumnConverter ArrowDate32AsYqlDate(const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, arrow::DateUnit unit) {
    if (unit == arrow::DateUnit::MILLI) {
        throw parquet::ParquetException(TStringBuilder() << "millisecond accuracy does not fit into the date");
    }
    return [targetType, isOptional](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowTypeAsYqlDate<true, i32>(targetType, value) : ArrowTypeAsYqlDate<false, i32>(targetType, value);
    };
}

TColumnConverter ArrowStringAsYqlDate(
    const std::shared_ptr<arrow::DataType>& targetType, bool isOptional, const NDB::FormatSettings& formatSettings) {
    return [targetType, isOptional, formatSettings](const std::shared_ptr<arrow::Array>& value) {
        return isOptional ? ArrowStringAsYqlDate<true>(targetType, value, formatSettings)
                          : ArrowStringAsYqlDate<false>(targetType, value, formatSettings);
    };
}

TColumnConverter ArrowDecimalAsYqlDecimal(const std::string& columnName, i32 srcPrecision, i32 srcScale, ui8 dstPrecision, ui8 dstScale) {
    if (srcScale == dstScale && srcPrecision <= dstPrecision) {
        // Every valid source value fits, and the unscaled representation is unchanged.
        return [](const std::shared_ptr<arrow::Array>& value) -> std::shared_ptr<arrow::Array> {
            const auto decimals = std::static_pointer_cast<arrow::Decimal128Array>(value);
            return std::make_shared<arrow::FixedSizeBinaryArray>(arrow::fixed_size_binary(16), decimals->length(), decimals->values(),
                decimals->null_bitmap(), decimals->null_count(), decimals->offset());
        };
    }

    const TString context = TStringBuilder() << "Cannot convert Decimal(" << srcPrecision << ", " << srcScale << ") to Decimal("
                                             << static_cast<ui32>(dstPrecision) << ", " << static_cast<ui32>(dstScale)
                                             << ") for field: " << columnName << ": ";
    const i64 scaleIncrease = static_cast<i64>(dstScale) - srcScale;
    const i64 unscaledPrecision = dstPrecision - scaleIncrease;
    return [context, srcScale, dstPrecision, dstScale, scaleIncrease, unscaledPrecision](const std::shared_ptr<arrow::Array>& value) {
        const auto decimals = std::static_pointer_cast<arrow::Decimal128Array>(value);
        arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(16), arrow::system_memory_pool());
        THROW_ARROW_NOT_OK(builder.Reserve(decimals->length()));
        for (i64 i = 0; i < decimals->length(); ++i) {
            if (decimals->IsNull(i)) {
                THROW_ARROW_NOT_OK(builder.AppendNull());
                continue;
            }
            const arrow::Decimal128 original(decimals->GetValue(i));
            arrow::Decimal128 converted;
            // Zero is exact at any scale; skip Rescale and its multiplier table.
            if (original != 0) {
                // Check before multiplying: Arrow's 128-bit Rescale overflow check can
                // miss wraparound. Any accepted product fits the target precision.
                if (scaleIncrease > 0 && (unscaledPrecision <= 0 || !original.FitsInPrecision(unscaledPrecision))) {
                    throw parquet::ParquetException(context + "value exceeds target precision");
                }
                // Parquet scales are in [0, 38], but other Arrow producers can exceed
                // that range. A larger reduction loses every nonzero Decimal128 value
                // and would index Arrow's scale multiplier table out of bounds.
                if (scaleIncrease < -38) {
                    throw parquet::ParquetException(context + "rescaling would lose data");
                }
                const auto rescaled = original.Rescale(srcScale, dstScale);
                if (!rescaled.ok()) {
                    throw parquet::ParquetException(context + "rescaling would lose data");
                }
                converted = *rescaled;
                if (!converted.FitsInPrecision(dstPrecision)) {
                    throw parquet::ParquetException(context + "value exceeds target precision");
                }
            }
            const auto bytes = converted.ToBytes();
            THROW_ARROW_NOT_OK(builder.Append(bytes.data()));
        }
        std::shared_ptr<arrow::Array> result;
        THROW_ARROW_NOT_OK(builder.Finish(&result));
        return result;
    };
}

TColumnConverter BuildCustomConverter(const std::string& columnName, const std::shared_ptr<arrow::DataType>& originalType,
    const std::shared_ptr<arrow::DataType>& targetType, TType* yqlType, const NDB::FormatSettings& formatSettings) {
    // TODO: support more than 1 optional level
    bool isOptional = false;
    auto unpackedYqlType = UnpackOptional(yqlType, isOptional);
    if (!unpackedYqlType->IsData()) {
        return {};
    }

    auto slot = AS_TYPE(TDataType, unpackedYqlType)->GetDataSlot();
    if (!slot) {
        return {};
    }
    auto slotItem = *slot;
    switch (originalType->id()) {
        case arrow::Type::UINT16: {
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowUInt16AsYqlDate(targetType, isOptional);
                case NUdf::EDataSlot::Datetime:
                    return ArrowUInt16AsYqlDatetime(targetType, isOptional);
                case NUdf::EDataSlot::Timestamp:
                    return ArrowUInt16AsYqlTimestamp(targetType, isOptional);
                default:
                    return {};
            }
        }
        case arrow::Type::INT32: {
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowInt32AsYqlDate(targetType, isOptional);
                case NUdf::EDataSlot::Datetime:
                    return ArrowInt32AsYqlDatetime(targetType, isOptional);
                case NUdf::EDataSlot::Timestamp:
                    return ArrowInt32AsYqlTimestamp(targetType, isOptional, formatSettings.timestamp_format_name);
                default:
                    return {};
            }
        }
        case arrow::Type::UINT32: {
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowUInt32AsYqlDate(targetType, isOptional);
                case NUdf::EDataSlot::Datetime:
                    return ArrowUInt32AsYqlDatetime(targetType, isOptional);
                case NUdf::EDataSlot::Timestamp:
                    return ArrowUInt32AsYqlTimestamp(targetType, isOptional, formatSettings.timestamp_format_name);
                default:
                    return {};
            }
        }
        case arrow::Type::INT64: {
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowInt64AsYqlDate(targetType, isOptional);
                case NUdf::EDataSlot::Datetime:
                    return ArrowInt64AsYqlDatetime(targetType, isOptional);
                case NUdf::EDataSlot::Timestamp:
                    return ArrowInt64AsYqlTimestamp(targetType, isOptional, formatSettings.timestamp_format_name);
                default:
                    return {};
            }
        }
        case arrow::Type::UINT64: {
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowUInt64AsYqlDate(targetType, isOptional);
                case NUdf::EDataSlot::Datetime:
                    return ArrowUInt64AsYqlDatetime(targetType, isOptional);
                case NUdf::EDataSlot::Timestamp:
                    return ArrowUInt64AsYqlTimestamp(targetType, isOptional, formatSettings.timestamp_format_name);
                default:
                    return {};
            }
        }
        case arrow::Type::DATE32: {
            auto& dateType = static_cast<arrow::Date32Type&>(*originalType);
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowDate32AsYqlDate(targetType, isOptional, dateType.unit());
                case NUdf::EDataSlot::Datetime:
                    return ArrowDate32AsYqlDatetime(targetType, isOptional, dateType.unit());
                case NUdf::EDataSlot::Timestamp:
                    return ArrowDate32AsYqlTimestamp(targetType, isOptional, dateType.unit());
                case NUdf::EDataSlot::String:
                case NUdf::EDataSlot::Utf8:
                    return ArrowDate32AsYqlString(targetType, isOptional, dateType.unit());
                default:
                    return {};
            }
            return {};
        }
        case arrow::Type::DATE64: {
            auto& dateType = static_cast<arrow::Date64Type&>(*originalType);
            switch (slotItem) {
                case NUdf::EDataSlot::Datetime:
                    return ArrowDate64AsYqlDatetime(targetType, isOptional, dateType.unit());
                case NUdf::EDataSlot::Timestamp:
                    return ArrowDate64AsYqlTimestamp(targetType, isOptional, dateType.unit());
                case NUdf::EDataSlot::String:
                case NUdf::EDataSlot::Utf8:
                    return ArrowDate64AsYqlString(targetType, isOptional, dateType.unit());
                default:
                    return {};
            }
        }
        case arrow::Type::TIMESTAMP: {
            auto& timestampType = static_cast<arrow::TimestampType&>(*originalType);
            switch (slotItem) {
                case NUdf::EDataSlot::Datetime:
                    return ArrowTimestampAsYqlDatetime(targetType, isOptional, timestampType.unit());
                case NUdf::EDataSlot::Datetime64:
                    return ArrowTimestampAsYqlDatetime64(targetType, isOptional, timestampType.unit());
                case NUdf::EDataSlot::Timestamp:
                    return ArrowTimestampAsYqlTimestamp(targetType, isOptional, timestampType.unit());
                case NUdf::EDataSlot::String:
                case NUdf::EDataSlot::Utf8:
                    return ArrowTimestampAsYqlString(targetType, isOptional, timestampType.unit());
                default:
                    return {};
            }
        }
        case arrow::Type::STRING:
        case arrow::Type::BINARY: {
            switch (slotItem) {
                case NUdf::EDataSlot::Date:
                    return ArrowStringAsYqlDate(targetType, isOptional, formatSettings);
                case NUdf::EDataSlot::Datetime:
                    return ArrowStringAsYqlDateTime(targetType, isOptional, formatSettings);
                case NUdf::EDataSlot::Timestamp:
                    return ArrowStringAsYqlTimestamp(targetType, isOptional, formatSettings);
                default:
                    return {};
            }
        }
        case arrow::Type::DECIMAL128: {
            switch (slotItem) {
                case NUdf::EDataSlot::Decimal: {
                    if (targetType->id() == arrow::Type::FIXED_SIZE_BINARY &&
                        (static_cast<arrow::FixedSizeBinaryType&>(*targetType)).byte_width() == 16) {
                        const auto& decimalType = static_cast<const arrow::Decimal128Type&>(*originalType);
                        const auto [precision, scale] = static_cast<TDataDecimalType*>(unpackedYqlType)->GetParams();
                        return ArrowDecimalAsYqlDecimal(columnName, decimalType.precision(), decimalType.scale(), precision, scale);
                    }
                    return {};
                }
                default:
                    return {};
            }
        }
        case arrow::Type::DECIMAL256: {
            if (slotItem == NUdf::EDataSlot::Decimal) {
                const auto& decimalType = static_cast<const arrow::Decimal256Type&>(*originalType);
                const auto [precision, scale] = static_cast<TDataDecimalType*>(unpackedYqlType)->GetParams();
                throw parquet::ParquetException(TStringBuilder() << "Unsupported Decimal256(" << decimalType.precision() << ", "
                                                                 << decimalType.scale() << ") for field: " << columnName << ", declared Decimal("
                                                                 << static_cast<ui32>(precision) << ", " << static_cast<ui32>(scale) << ")");
            }
            return {};
        }
        default:
            return {};
    }
}

TColumnConverter ArrowComputeConvertor(
    const std::string& columnName, const std::shared_ptr<arrow::DataType>& sourceType, const std::shared_ptr<arrow::DataType>& targetType) {
    YQL_ENSURE(arrow::compute::CanCast(*sourceType, *targetType),
        "Cannot cast column " << columnName << ", from source type " << sourceType->ToString() << " to target type " << targetType->ToString());
    return [targetType](const std::shared_ptr<arrow::Array>& value) {
        auto res = arrow::compute::Cast(*value, targetType);
        THROW_ARROW_NOT_OK(res.status());
        return std::move(res).ValueOrDie();
    };
}

TColumnConverter YqlBlockTzDateToArrow(const std::string& columnName, const std::shared_ptr<arrow::DataType>& sourceType) {
    YQL_ENSURE(sourceType->id() == arrow::Type::STRUCT, "Yql Tz block shoud have struct type");
    YQL_ENSURE(sourceType->num_fields() == 2, "Yql Tz block shoud have two fields");
    return [columnName, sourceType](const std::shared_ptr<arrow::Array>& value) {
        YQL_ENSURE(value->type()->Equals(sourceType), "Unexpected block type: " << value->type()->ToString() << ", expected type: "
                                                                                << sourceType->ToString() << " in column: " << columnName);
        const auto structValue = std::static_pointer_cast<arrow::StructArray>(value);
        const auto dateField = structValue->field(0)->data()->Copy();
        dateField->null_count = structValue->null_count();
        dateField->buffers[0] = structValue->null_bitmap();
        return arrow::MakeArray(dateField);
    };
}

template <bool isOptional>
TColumnConverter DecimalToArrowBaseConverter(const std::shared_ptr<arrow::DataType>& targetType) {
    return [targetType](const std::shared_ptr<arrow::Array>& value) {
        arrow::Decimal128Builder builder(targetType, arrow::default_memory_pool());
        ::NYql::NUdf::TFixedSizeBlockReader<NYql::NDecimal::TInt128, isOptional> reader;

        for (i64 i = 0; i < value->length(); ++i) {
            NUdf::TBlockItem item = reader.GetItem(*value->data(), i);

            if (!item) {
                THROW_ARROW_NOT_OK(builder.AppendNull());
                continue;
            }

            NYql::NDecimal::TInt128 val = item.GetInt128();
            arrow::Decimal128 newValue((uint8_t*)(&val));
            THROW_ARROW_NOT_OK(builder.Append(newValue));
        }

        std::shared_ptr<arrow::Array> array;
        THROW_ARROW_NOT_OK(builder.Finish(&array));
        return array;
    };
}

TColumnConverter DecimalToArrowConverter(bool isOptional, const std::shared_ptr<arrow::DataType>& targetType) {
    if (isOptional) {
        return DecimalToArrowBaseConverter<true>(targetType);
    } else {
        return DecimalToArrowBaseConverter<false>(targetType);
    }
}

}   // namespace

namespace NYql::NDq {

TColumnConverter BuildColumnConverter(const std::string& columnName, const std::shared_ptr<arrow::DataType>& originalType,
    const std::shared_ptr<arrow::DataType>& targetType, TType* yqlType, const NDB::FormatSettings& formatSettings) {
    if (yqlType->IsPg()) {
        auto pgType = AS_TYPE(TPgType, yqlType);
        auto conv = BuildPgColumnConverter(originalType, pgType);
        if (!conv) {
            throw parquet::ParquetException(TStringBuilder() << "Arrow type: " << originalType->ToString() << " of field: " << columnName
                                                             << " isn't compatible to PG type: " << NPg::LookupType(pgType->GetTypeId()).Name);
        }

        return conv;
    }

    if (auto customConverter = BuildCustomConverter(columnName, originalType, targetType, yqlType, formatSettings); customConverter) {
        return customConverter;
    }

    if (targetType->Equals(originalType)) {
        return {};
    }

    if (!arrow::compute::CanCast(*originalType, *targetType)) {
        throw parquet::ParquetException(TStringBuilder() << "Mismatch type for field: " << columnName << ", expected: " << targetType->ToString()
                                                         << ", got: " << originalType->ToString());
    }

    return ArrowComputeConvertor(columnName, originalType, targetType);
}

TColumnConverter BuildOutputColumnConverter(const std::string& columnName, NKikimr::NMiniKQL::TType* columnType) {
    std::shared_ptr<arrow::DataType> yqlArrowType, s3OutputType;
    YQL_ENSURE(ConvertArrowType(columnType, yqlArrowType), "Got unsupported yql block type: " << *columnType << " in column " << columnName);
    YQL_ENSURE(S3ConvertArrowOutputType(columnType, s3OutputType),
        "Got unsupported s3 output block type: " << *columnType << " in column " << columnName);

    bool isOptional = columnType->IsOptional();

    if (isOptional) {
        columnType = AS_TYPE(TOptionalType, columnType)->GetItemType();
    }
    YQL_ENSURE(columnType->IsData(), "Allowed only data types for S3 output, but got: " << *columnType << " in column " << columnName);
    const auto slot = AS_TYPE(TDataType, columnType)->GetDataSlot();
    YQL_ENSURE(slot, "Got invalid data type " << *columnType << " in column " << columnName);

    switch (*slot) {
        case NUdf::EDataSlot::Bool:
        case NUdf::EDataSlot::Int8:
        case NUdf::EDataSlot::Uint8:
        case NUdf::EDataSlot::Int16:
        case NUdf::EDataSlot::Uint16:
        case NUdf::EDataSlot::Int32:
        case NUdf::EDataSlot::Uint32:
        case NUdf::EDataSlot::Int64:
        case NUdf::EDataSlot::Uint64:
        case NUdf::EDataSlot::Float:
        case NUdf::EDataSlot::Double:
        case NUdf::EDataSlot::String:
        case NUdf::EDataSlot::Date:
        case NUdf::EDataSlot::Datetime:
        case NUdf::EDataSlot::Timestamp:
        case NUdf::EDataSlot::Interval:
        case NUdf::EDataSlot::Interval64:
        case NUdf::EDataSlot::Uuid:
        case NUdf::EDataSlot::DyNumber:
            return {};
        case NUdf::EDataSlot::Date32:
        case NUdf::EDataSlot::Datetime64:
        case NUdf::EDataSlot::Timestamp64:
        case NUdf::EDataSlot::Utf8:
        case NUdf::EDataSlot::Json:
            return ArrowComputeConvertor(columnName, yqlArrowType, s3OutputType);
        case NUdf::EDataSlot::TzDate:
        case NUdf::EDataSlot::TzDatetime:
        case NUdf::EDataSlot::TzTimestamp:
            return YqlBlockTzDateToArrow(columnName, yqlArrowType);
        case NUdf::EDataSlot::Decimal:
            return DecimalToArrowConverter(isOptional, s3OutputType);
        default:
            YQL_ENSURE(false, "Got unsupported s3 output block type: " << *columnType << " in column " << columnName);
    }

    return {};
}

void BuildColumnConverters(std::shared_ptr<arrow::Schema> outputSchema, std::shared_ptr<arrow::Schema> dataSchema,
    std::vector<int>& columnIndices, std::vector<TColumnConverter>& columnConverters, TMissingColumns& missingColumns,
    std::unordered_map<TStringBuf, NKikimr::NMiniKQL::TType*, THash<TStringBuf>> rowTypes, const NDB::FormatSettings& settings) {
    for (int i = 0; i < dataSchema->num_fields(); ++i) {
        switch (dataSchema->field(i)->type()->id()) {
            case arrow::Type::LIST:
                throw parquet::ParquetException(
                    TStringBuilder() << "File contains LIST field " << dataSchema->field(i)->name() << " and can't be parsed");
            case arrow::Type::STRUCT:
                throw parquet::ParquetException(
                    TStringBuilder() << "File contains STRUCT field " << dataSchema->field(i)->name() << " and can't be parsed");
            default:;
        }
    }

    missingColumns.Schema = outputSchema;
    columnConverters.reserve(outputSchema->num_fields());
    for (int i = 0; i < outputSchema->num_fields(); ++i) {
        const auto& targetField = outputSchema->field(i);
        auto rowSpecColumnIt = rowTypes.find(targetField->name());
        YQL_ENSURE(rowSpecColumnIt != rowTypes.end(), "Column " << targetField->name() << " not found in row spec");
        auto srcFieldIndex = dataSchema->GetFieldIndex(targetField->name());
        if (srcFieldIndex == -1) {
            if (!rowSpecColumnIt->second->IsOptional()) {
                throw parquet::ParquetException(
                    TStringBuilder() << "Missing field: " << targetField->name()
                                     << " (only optional fields may be absent in file), found fields in arrow file: " << dataSchema->ToString());
            }
            missingColumns.Columns.emplace_back(static_cast<size_t>(i), targetField);
            continue;
        }
        auto targetType = targetField->type();
        auto originalType = dataSchema->field(srcFieldIndex)->type();
        if (originalType->layout().has_dictionary) {
            throw parquet::ParquetException(TStringBuilder() << "Unsupported dictionary encoding is used for field: " << targetField->name()
                                                             << ", type: " << originalType->ToString());
        }
        columnIndices.push_back(srcFieldIndex);
        columnConverters.emplace_back(BuildColumnConverter(targetField->name(), originalType, targetType, rowSpecColumnIt->second, settings));
    }
}

std::shared_ptr<arrow::RecordBatch> ConvertArrowColumns(
    std::shared_ptr<arrow::RecordBatch> batch, std::vector<TColumnConverter>& columnConverters, const TMissingColumns& missingColumns) {
    auto columns = batch->columns();
    for (size_t i = 0; i < columnConverters.size(); ++i) {
        auto converter = columnConverters[i];
        if (converter) {
            columns[i] = converter(columns[i]);
        }
    }

    if (missingColumns.Columns.empty()) {
        return arrow::RecordBatch::Make(batch->schema(), batch->num_rows(), columns);
    }

    const size_t numColumns = missingColumns.Schema->num_fields();
    YQL_ENSURE(columns.size() + missingColumns.Columns.size() == numColumns,
        "Batch has " << columns.size() << " columns and " << missingColumns.Columns.size() << " missing columns, expected " << numColumns
                     << " columns in total");

    std::vector<std::shared_ptr<arrow::Array>> result;
    result.reserve(numColumns);
    auto column = columns.begin();
    auto missingColumn = missingColumns.Columns.begin();
    for (size_t i = 0; i < numColumns; ++i) {
        if (missingColumn != missingColumns.Columns.end() && missingColumn->OutputIndex == i) {
            auto nullColumn = arrow::MakeArrayOfNull(missingColumn->Field->type(), batch->num_rows());
            THROW_ARROW_NOT_OK(nullColumn.status());
            result.emplace_back(std::move(nullColumn).ValueOrDie());
            ++missingColumn;
        } else {
            result.emplace_back(std::move(*column++));
        }
    }
    return arrow::RecordBatch::Make(missingColumns.Schema, batch->num_rows(), std::move(result));
}

// Type conversion same as in ClickHouseClient.SerializeFormat udf
bool S3ConvertArrowOutputType(NUdf::EDataSlot slot, std::shared_ptr<arrow::DataType>& type, TType* itemType) {
    switch (slot) {
        case NUdf::EDataSlot::Int8:
            type = arrow::int8();
            return true;
        case NUdf::EDataSlot::Bool:
        case NUdf::EDataSlot::Uint8:
            type = arrow::uint8();
            return true;
        case NUdf::EDataSlot::Int16:
            type = arrow::int16();
            return true;
        case NUdf::EDataSlot::Date:
        case NUdf::EDataSlot::TzDate:
        case NUdf::EDataSlot::Uint16:
            type = arrow::uint16();
            return true;
        case NUdf::EDataSlot::Int32:
            type = arrow::int32();
            return true;
        case NUdf::EDataSlot::Date32:
            type = arrow::date32();
            return true;
        case NUdf::EDataSlot::Datetime:
        case NUdf::EDataSlot::TzDatetime:
        case NUdf::EDataSlot::Uint32:
            type = arrow::uint32();
            return true;
        case NUdf::EDataSlot::Datetime64:
            type = arrow::timestamp(arrow::TimeUnit::SECOND, "UTC");
            return true;
        case NUdf::EDataSlot::Int64:
        case NUdf::EDataSlot::Interval:
        case NUdf::EDataSlot::Interval64:
            type = arrow::int64();
            return true;
        case NUdf::EDataSlot::Uint64:
            type = arrow::uint64();
            return true;
        case NUdf::EDataSlot::Float:
            type = arrow::float32();
            return true;
        case NUdf::EDataSlot::Double:
            type = arrow::float64();
            return true;
        case NUdf::EDataSlot::String:
        case NUdf::EDataSlot::Utf8:
        case NUdf::EDataSlot::Json:
        case NUdf::EDataSlot::DyNumber:
            type = arrow::binary();
            return true;
        case NUdf::EDataSlot::Uuid:
            type = arrow::fixed_size_binary(16);
            return true;
        case NUdf::EDataSlot::Decimal: {
            if (itemType) {
                auto [precision, scale] = static_cast<TDataDecimalType*>(itemType)->GetParams();
                type = arrow::decimal128(precision, scale);
            } else {
                type = arrow::decimal128(22, 9);
            }
            return true;
        }
        case NUdf::EDataSlot::Timestamp:
        case NUdf::EDataSlot::Timestamp64:
        case NUdf::EDataSlot::TzTimestamp:
            type = arrow::timestamp(arrow::TimeUnit::MICRO, "UTC");
            return true;
        default:
            break;
    }
    return false;
}

bool S3ConvertArrowOutputType(TType* itemType, std::shared_ptr<arrow::DataType>& type) {
    if (itemType->IsOptional()) {
        itemType = AS_TYPE(TOptionalType, itemType)->GetItemType();
    }
    if (!itemType->IsData()) {
        return false;
    }

    const auto slot = AS_TYPE(TDataType, itemType)->GetDataSlot();
    if (!slot) {
        return false;
    }

    return S3ConvertArrowOutputType(*slot, type, itemType);
}

void BuildOutputColumnConverters(const NKikimr::NMiniKQL::TStructType* outputStructType, std::vector<TColumnConverter>& columnConverters) {
    columnConverters.reserve(outputStructType->GetMembersCount());
    for (ui32 i = 0; i < outputStructType->GetMembersCount(); ++i) {
        auto* const type = outputStructType->GetMemberType(i);
        const std::string name(outputStructType->GetMemberName(i));
        columnConverters.emplace_back(BuildOutputColumnConverter(name, type));
    }
}

}   // namespace NYql::NDq
