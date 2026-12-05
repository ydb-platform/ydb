#pragma once

#include "arrow_type_mapping.h"

#include <ydb/library/actors/struct_log/key_name.h>
#include <ydb/library/actors/struct_log/log_sink.h>
#include <ydb/library/actors/struct_log/native_value_extractor.h>
#include <ydb/library/actors/struct_log/string_value_extractor.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/type.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/util/key_value_metadata.h>

#include <util/datetime/base.h>
#include <util/generic/string.h>
#include <util/string/cast.h>
#include <util/system/types.h>

#include <string>
#include <vector>

namespace NKikimr::NKqp::NEventLog {

using namespace NActors::NStructuredLog;

class TEventLogColumn {
public:
    struct TDatabaseSettings {
        bool IsPK {false};
        bool IsNotNull {false};
        bool IsDictionary {false};

        TDatabaseSettings& SetPK(bool isPK) {
            IsPK = isPK;
            return *this;
        }

        TDatabaseSettings& SetNotNull(bool isNotNull) {
            IsNotNull = isNotNull;
            return *this;
        }

        TDatabaseSettings& SetDictionary(bool isDictionary) {
            IsDictionary = isDictionary;
            return *this;
        }

        static TDatabaseSettings PK() {
            return TDatabaseSettings {.IsPK = true, .IsNotNull = true};
        }

        static TDatabaseSettings NotNull() {
            return TDatabaseSettings {.IsNotNull = true};
        }

        static TDatabaseSettings Dictionary() {
            return TDatabaseSettings {.IsDictionary = true};
        }
    };

    TEventLogColumn() = default;
    TEventLogColumn(TString name, TString type)
        : TEventLogColumn(std::move(name), std::move(type), TDatabaseSettings()) {}
    TEventLogColumn(TString name, TString type, TDatabaseSettings settings)
        : Name(std::move(name))
        , Type(std::move(type))
        , Settings(std::move(settings)) {}
    virtual ~TEventLogColumn() = default;

    const TString Name;
    const TString Type;
    const TDatabaseSettings Settings;

    virtual std::shared_ptr<arrow::DataType> GetArrowDataType() const = 0;

    std::shared_ptr<arrow::Field> MakeArrowField() const {
        auto arrowSchemaField = std::make_shared<arrow::KeyValueMetadata>(
            std::vector<std::string>{"ydb.type"},
            std::vector<std::string>{std::string(Type)});
        return arrow::field(std::string(Name), GetArrowDataType(), !Settings.IsNotNull, arrowSchemaField);
    }

    virtual void Reset() = 0;

    virtual int64_t GetBuilderValueCount() const = 0;

    enum class TWriteResultKind {
        Success,
        DummyValueInsteadOfNull,
        DummyValueInsteadOfCastError,
        NullInsteadOfCastError,
        IncompleteWrite,
        ArrowError,
        NotUtf8String,
        UnknownError
    };
    struct TWriteResult {
        TWriteResultKind Kind{TWriteResultKind::Success};
        TString Value;

        TWriteResult() = default;
        TWriteResult(TWriteResultKind kind): Kind(kind) {}
        TWriteResult(TWriteResultKind kind, const TString& value): Kind(kind), Value(value) {}
    };
    virtual TWriteResult Write(const NActors::NStructuredLog::TLogMessage&) = 0;
    virtual bool WriteDummyValue() = 0;
    virtual std::shared_ptr<arrow::Array> MakeArray() = 0;

    virtual const std::vector<TKeyName>* GetStructuredKeyName() const {
        return nullptr;
    }
};

template <typename T>
class TTypedDBLogColumn : public TEventLogColumn {
public:
    using TValueType = T;
    using TArrowBuilderType = TArrowTypeMapper<TValueType>::TArrowBuilderType;
    using TArrowArrayType = TArrowTypeMapper<TValueType>::TArrowArrayType;
    static constexpr const char* TypeName = TArrowTypeMapper<TValueType>::TypeName;

    std::shared_ptr<TArrowBuilderType> Builder;

    TTypedDBLogColumn(TString name, TDatabaseSettings settings)
        : TEventLogColumn(std::move(name), TypeName, std::move(settings)),
        Builder(TArrowTypeMapper<TValueType>::CreateBuilder()) {}

    std::shared_ptr<arrow::DataType> GetArrowDataType() const override {
        return TArrowTypeMapper<TValueType>::GetArrowDataType();
    }

    void Reset() override {
        Builder->Reset();
    }

    int64_t GetBuilderValueCount() const override {
        return Builder->length();
    }

    static TWriteResult FromAppendResult(const TAppendValueResult& result) {
        switch (result.Kind) {
            case TAppendValueResult::TKind::Ok:
                return TWriteResultKind::Success;
            case TAppendValueResult::TKind::ErrorSomethingAdded:
                return TWriteResultKind::IncompleteWrite;
            case TAppendValueResult::TKind::ErrorNoChanges:
                return TWriteResultKind::ArrowError;
            case TAppendValueResult::TKind::ErrorNotUtf8String:
                return TWriteResultKind::NotUtf8String;
        }
        return TWriteResultKind::UnknownError;
    }

    TAppendValueResult AppendValue(const TValueType& value) {
        return TArrowTypeMapper<TValueType>::AppendValue(*Builder, value);
    }

    TAppendValueResult AppendNull() {
        return TArrowTypeMapper<TValueType>::AppendNull(*Builder);
    }

    bool WriteDummyValue() override {
        const auto result = Settings.IsNotNull ? AppendValue(T{}) : AppendNull();
        return result.Kind == TAppendValueResult::TKind::Ok;
    }

    std::shared_ptr<arrow::Array> MakeArray() override {
        std::shared_ptr<arrow::Array> result;
        auto status = Builder->Finish(&result);
        if (!status.ok()) {
            return nullptr;
        }
        return result;
    }
};

// Write message unique id to column
class TDBLogMessageIdColumn : public TTypedDBLogColumn<ui64> {
public:
    using TBase = TTypedDBLogColumn<ui64>;

    ui64 CurrentValue;

    TDBLogMessageIdColumn(ui64 currentValue = TInstant::Now().MicroSeconds()) : TBase("id", TDatabaseSettings::PK()), CurrentValue(currentValue)  {}

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& ) override {
        return FromAppendResult(AppendValue(CurrentValue++));
    }
};

// Write message time to column
class TDBLogMessageTimeColumn : public TTypedDBLogColumn<TInstant> {
public:
    using TBase = TTypedDBLogColumn<TInstant>;

    TDBLogMessageTimeColumn() : TBase("timestamp", TDatabaseSettings::PK())  {
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        return FromAppendResult(AppendValue(message.Time));
    }
};

// Write message priority to column
class TDBLogMessagePrioColumn : public TTypedDBLogColumn<ui16> {
public:
    using TBase = TTypedDBLogColumn<ui16>;

    TDBLogMessagePrioColumn() : TBase("priority", TDatabaseSettings().SetNotNull(true)) {
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        return FromAppendResult(AppendValue(static_cast<ui16>(message.Priority)));
    }
};

// Write message priority to column
class TDBLogMessageNodeIdColumn : public TTypedDBLogColumn<ui32> {
public:
    using TBase = TTypedDBLogColumn<ui32>;

    TDBLogMessageNodeIdColumn() : TBase("node_id", TDatabaseSettings::PK().SetNotNull(true)) {
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        return FromAppendResult(AppendValue(message.NodeId));
    }
};

// Write message text to column
class TDBLogMessageTextColumn : public TTypedDBLogColumn<TString> {
public:
    using TBase = TTypedDBLogColumn<TString>;

    TDBLogMessageTextColumn() : TBase("message", TDatabaseSettings().SetNotNull(true).SetDictionary(true)) {
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        return FromAppendResult(AppendValue(message.TextMessage));
    }
};

// Write message location to column
class TDBLogMessageLocationColumn : public TTypedDBLogColumn<TString> {
public:
    using TBase = TTypedDBLogColumn<TString>;

    TDBLogMessageLocationColumn() : TBase("location", TDatabaseSettings().SetNotNull(true).SetDictionary(true)) {
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        TString location;
        if (message.FileName) {
            location = TString(message.FileName) + ':' + ToString(message.LineNumber);
        }
        return FromAppendResult(AppendValue(location));
    }
};

// Write message writer error to column
class TDBLogMessageErrorColumn : public TTypedDBLogColumn<TString> {
public:
    using TBase = TTypedDBLogColumn<TString>;

    TDBLogMessageErrorColumn() : TBase("write_error", TDatabaseSettings().SetDictionary(true)) {
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& ) override {
        return TWriteResultKind::UnknownError;
    }

    TWriteResult Write(const TString& error) {
        if (error.empty()) {
            return FromAppendResult(AppendNull());
        }
        return FromAppendResult(AppendValue(error));
    }
};

// Write message structured value to column as string
class TDBLogMessageStringValueColumn : public TTypedDBLogColumn<TString> {
public:
    using TBase = TTypedDBLogColumn<TString>;

    std::vector<TKeyName> KeyName;
    TStringValueExtractor Extractor;

    TDBLogMessageStringValueColumn(const TString& columnName, const std::vector<TKeyName>& keyName, const TBase::TDatabaseSettings& settings = {}) :
        TBase(columnName, settings),
        KeyName(keyName) {
    }

    TDBLogMessageStringValueColumn(const TString& columnName, const TBase::TDatabaseSettings& settings = {}) :
        TBase(columnName, settings),
        KeyName({columnName}) {
    }

    const std::vector<TKeyName>* GetStructuredKeyName() const override {
        return &KeyName;
    }

    TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        auto value = Extractor.ExtractValue(message.StructuredMessage, KeyName);
        if (value.has_value()) {
            return FromAppendResult(AppendValue(value.value()));
        }
        if (TEventLogColumn::Settings.IsNotNull) {
            const auto appendResult = AppendValue("");
            if (appendResult.Kind == TAppendValueResult::TKind::Ok) {
                return TWriteResultKind::DummyValueInsteadOfNull;
            }
            return FromAppendResult(appendResult);
        }
        return FromAppendResult(AppendNull());
    }
};

// Write message structured value to column as typed value
template <typename T>
class TDBLogMessageTypedValueColumn : public TTypedDBLogColumn<T> {
public:
    using TBase = TTypedDBLogColumn<T>;

    std::vector<TKeyName> KeyName;

    using TExtractor = TNativeValueExtractor<T>;
    TExtractor extractor;

    TDBLogMessageTypedValueColumn(const TString& columnName, const std::vector<TKeyName>& keyName, const TBase::TDatabaseSettings& settings = {}) :
        TBase(columnName, settings),
        KeyName(keyName) {
    }

    TDBLogMessageTypedValueColumn(const TString& columnName, const TBase::TDatabaseSettings& settings = {}) :
       TBase(columnName, settings),
        KeyName({columnName}) {
    }

    const std::vector<TKeyName>* GetStructuredKeyName() const override {
        return &KeyName;
    }

    TBase::TWriteResult Write(const NActors::NStructuredLog::TLogMessage& message) override {
        using TThisWriteResult = TBase::TWriteResult;
        using TThisWriteResultKind = TBase::TWriteResultKind;

        auto value = extractor.ExtractValue(message.StructuredMessage, KeyName);
        switch (value.first) {
            case TExtractor::TResultKind::Ok:
                return TBase::FromAppendResult(TBase::AppendValue(value.second.value()));
            case TExtractor::TResultKind::NoCast:
                if (TEventLogColumn::Settings.IsNotNull) {
                    TStringValueExtractor stringExtractor;
                    auto strValue = stringExtractor.ExtractValue(message.StructuredMessage, KeyName).value_or("");
                    const auto appendResult = TBase::AppendValue(T{});
                    if (appendResult.Kind == TAppendValueResult::TKind::Ok) {
                        return TThisWriteResult(TThisWriteResultKind::DummyValueInsteadOfCastError, strValue);
                    }
                    return TBase::FromAppendResult(appendResult);
                } else {
                    TStringValueExtractor stringExtractor;
                    auto strValue = stringExtractor.ExtractValue(message.StructuredMessage, KeyName).value_or("");
                    const auto appendResult = TBase::AppendNull();
                    if (appendResult.Kind == TAppendValueResult::TKind::Ok) {
                        return TThisWriteResult(TThisWriteResultKind::NullInsteadOfCastError, strValue);
                    }
                    return TBase::FromAppendResult(appendResult);
                }
            case TExtractor::TResultKind::NoValue:
                if (TEventLogColumn::Settings.IsNotNull) {
                    TStringValueExtractor stringExtractor;
                    auto strValue = stringExtractor.ExtractValue(message.StructuredMessage, KeyName).value_or("");
                    const auto appendResult = TBase::AppendValue(T{});
                    if (appendResult.Kind == TAppendValueResult::TKind::Ok) {
                        return TThisWriteResult(TThisWriteResultKind::DummyValueInsteadOfNull, strValue);
                    }
                    return TBase::FromAppendResult(appendResult);
                } else {
                    return TBase::FromAppendResult(TBase::AppendNull());
                }
        }
        return TThisWriteResultKind::UnknownError;
    }
};

using TDBLogColumnBool = TDBLogMessageTypedValueColumn<bool>;
using TDBLogColumnInt8 = TDBLogMessageTypedValueColumn<i8>;
using TDBLogColumnUint8 = TDBLogMessageTypedValueColumn<ui8>;
using TDBLogColumnInt16 = TDBLogMessageTypedValueColumn<i16>;
using TDBLogColumnUint16 = TDBLogMessageTypedValueColumn<ui16>;
using TDBLogColumnInt32 = TDBLogMessageTypedValueColumn<i32>;
using TDBLogColumnUint32 = TDBLogMessageTypedValueColumn<ui32>;
using TDBLogColumnInt64 = TDBLogMessageTypedValueColumn<i64>;
using TDBLogColumnUint64 = TDBLogMessageTypedValueColumn<ui64>;
using TDBLogColumnFloat = TDBLogMessageTypedValueColumn<float>;
using TDBLogColumnDouble = TDBLogMessageTypedValueColumn<double>;
using TDBLogColumnUtf8 = TDBLogMessageTypedValueColumn<TString>;
using TDBLogColumnTimestamp = TDBLogMessageTypedValueColumn<TInstant>;

}
